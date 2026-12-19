use super::*;
use crate::wecom_response_frame;
use cuemesh_manifest::Channel;
use tokio::sync::{mpsc::UnboundedSender, Semaphore};

// Never block the socket's reader/heartbeat on a host lookup. Keep the sender
// from this connection and req_id from this frame together throughout.
static IN_FLIGHT: Semaphore = Semaphore::const_new(32);

pub(crate) async fn handle_wecom(
    state: &AppState,
    channel: &Channel,
    sender: &UnboundedSender<Value>,
    frame: &Value,
) -> bool {
    match channel.route.get("super_agent") {
        None | Some(Value::Bool(false)) => return false,
        Some(Value::Bool(true)) => {}
        _ => return true,
    }
    if channel.channel_type != "wecom" || frame["cmd"] != "aibot_msg_callback" {
        return true;
    }
    let Ok(permit) = IN_FLIGHT.try_acquire() else {
        return true;
    };
    let state = state.clone();
    let sender = sender.clone();
    let channel = channel.id.clone();
    let frame = frame.clone();
    tokio::spawn(async move {
        let _permit = permit;
        let _ = process(&state, &channel, &sender, &frame).await;
    });
    true
}

fn field<'a>(v: &'a Value, key: &str) -> Result<&'a str, ServerError> {
    v[key].as_str().filter(|s| valid(s)).ok_or_else(bad)
}

async fn process(
    state: &AppState,
    channel: &str,
    sender: &UnboundedSender<Value>,
    frame: &Value,
) -> Result<(), ServerError> {
    let req = field(&frame["headers"], "req_id")?;
    let body = &frame["body"];
    if body["msgtype"] != "text" {
        return Err(bad());
    }
    let speaker = field(&body["from"], "userid")?;
    let (surface, room) = match body["chattype"].as_str() {
        Some("group") => (Surface::WecomGroup, field(body, "chatid")?),
        Some("single") => {
            if body.get("chatid").is_some() && body["chatid"] != speaker {
                return Err(bad());
            }
            (Surface::WecomDirect, speaker)
        }
        _ => return Err(bad()),
    };
    let thread = if body.get("thread_id").is_some() {
        field(body, "thread_id")?
    } else {
        "root"
    };
    let b = policy::load(state)
        .await?
        .into_iter()
        .find(|b| {
            b.channel.as_deref() == Some(channel)
                && b.surface == surface
                && b.room.as_deref() == Some(room)
                && b.speaker == speaker
                && b.thread == thread
                && b.account == state.account_id
        })
        .ok_or(ServerError::Forbidden)?;
    let mut text = body["text"]["content"].as_str().ok_or_else(bad)?.trim();
    if let Some(mention) = &b.mention {
        text = text
            .strip_prefix(mention)
            .filter(|rest| rest.starts_with(char::is_whitespace))
            .ok_or(ServerError::Forbidden)?
            .trim();
    }
    let action = match text {
        "/status" | "DCC 状态" | "查询 DCC 状态" | "查看 DCC 状态" | "查询我的 DCC 软件状态" => {
            Action::Status {}
        }
        "/recall" if b.memory => Action::Recall {
            query: String::new(),
            shared: false,
        },
        _ if b.memory && text.starts_with("/remember ") => Action::Remember {
            text: text[10..].to_owned(),
            shared: false,
        },
        _ if b.memory && text.starts_with("/forget ") => Action::Forget {
            source: text[8..].to_owned(),
            shared: false,
        },
        _ => return Err(bad()),
    };
    let turn = Turn {
        event_id: field(body, "msgid")?.to_owned(),
        action,
    };
    let id = run_id(&b, &turn.event_id);
    let result = dispatch(state, &b, turn).await;
    let (sid, run, content) = match result {
        Ok(reply) => {
            let result = &reply["result"];
            let text = if let Some(host) = result["host"].as_str() {
                format!("{host} 在线，可用。")
            } else if let Some(source) = result["source"].as_str() {
                format!("已记录。编号 {source}")
            } else if let Some(hits) = result["hits"].as_array() {
                if hits.is_empty() {
                    "暂无记录。".into()
                } else {
                    hits.iter()
                        .map(|hit| {
                            format!(
                                "{} {}",
                                hit["source"].as_str().unwrap_or_default(),
                                hit["text"]
                                    .as_str()
                                    .unwrap_or_default()
                                    .replace(['@', '<', '>'], " ")
                            )
                        })
                        .collect::<Vec<_>>()
                        .join("\n")
                }
            } else {
                "已忘记。".into()
            };
            (
                field(&reply, "session_id")?.to_owned(),
                field(&reply, "run_id")?.to_owned(),
                text,
            )
        }
        Err(ServerError::Conflict(reason)) if reason == "no unique live host" => (
            session(state, &b).await?,
            id,
            "未找到唯一且有效的授权实例。".to_owned(),
        ),
        Err(ServerError::Unavailable(_)) => {
            (session(state, &b).await?, id, "服务暂不可用。".to_owned())
        }
        Err(error) => return Err(error),
    };
    if !b.current(state).await {
        return Err(ServerError::Forbidden);
    }
    let response = wecom_response_frame(
        req,
        &run,
        &content.chars().take(600).collect::<String>(),
        true,
    );
    let mut attempt = b.attempt(state, &sid, &run, "wecom.reply", channel)?;
    attempt.output_bytes(response.to_string().len());
    let sent = sender.send(response).is_ok();
    attempt.finish(sent).await;
    let kind = if sent {
        "super_agent.reply_queued"
    } else {
        "super_agent.reply_failed"
    };
    state
        .store
        .append_event(&event(&sid, kind, json!({"run_id":run})))
        .await?;
    Ok(())
}
