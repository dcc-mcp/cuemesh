//! Poll the upstream only when downstream asks for another event. The response
//! body owns both the socket and Attempt, including before its first poll.

use super::{normalize, transport_error, Api, Attempt, Route, Tokens};
use axum::{
    body::{Body, Bytes},
    http::{header, StatusCode},
    response::{IntoResponse, Response},
};
use futures_util::stream;
use serde_json::{json, Value};
use std::convert::Infallible;

const MAX_EVENT: usize = 4 * 1024 * 1024;

pub(super) fn forward(
    api: Api,
    route: Route,
    upstream: reqwest::Response,
    attempt: Attempt,
) -> Response {
    let status = upstream.status();
    let relay = Relay {
        api,
        route,
        upstream,
        attempt,
        tokens: Tokens::default(),
        pending: Bytes::new(),
        decoder: Decoder::default(),
    };
    let events = stream::unfold(Some(relay), |state| async move {
        let mut relay = state?;
        let event = relay.next_event().await;
        let (frame, next) = match event {
            Ok((frame, false)) => (frame, Some(relay)),
            // SDKs can close immediately on the terminal event, without ever
            // polling EOF. Commit before yielding it so Drop cannot mislabel it.
            Ok((frame, true)) => {
                relay.attempt.finish(true).await;
                (frame, None)
            }
            Err(status) => {
                relay.attempt.finish(false).await;
                (error_frame(relay.api, status), None)
            }
        };
        Some((Ok::<_, Infallible>(frame), next))
    });
    (
        status,
        [
            (header::CONTENT_TYPE, "text/event-stream"),
            (header::CACHE_CONTROL, "no-store, no-transform"),
        ],
        Body::from_stream(events),
    )
        .into_response()
}

fn error_frame(api: Api, status: StatusCode) -> String {
    let error = api.error(status);
    match api {
        Api::Chat => format!("data: {error}\n\n"),
        Api::Messages => format!("event: error\ndata: {error}\n\n"),
        Api::Responses => {
            let error = json!({"type":"error","code":"server_error","message":error["error"]["message"],"param":null});
            format!("event: error\ndata: {error}\n\n")
        }
    }
}

struct Relay {
    api: Api,
    route: Route,
    upstream: reqwest::Response,
    attempt: Attempt,
    tokens: Tokens,
    pending: Bytes,
    decoder: Decoder,
}

impl Relay {
    async fn next_event(&mut self) -> Result<(String, bool), StatusCode> {
        loop {
            if let Some(raw) = self.decoder.take(&mut self.pending)? {
                return self.translate(raw);
            }
            self.pending = self
                .upstream
                .chunk()
                .await
                .map_err(transport_error)?
                .ok_or(StatusCode::BAD_GATEWAY)?;
            self.attempt.output_bytes(self.pending.len());
        }
    }

    fn translate(&mut self, raw: Vec<u8>) -> Result<(String, bool), StatusCode> {
        let invalid = StatusCode::BAD_GATEWAY;
        let text = std::str::from_utf8(&raw).map_err(|_| invalid)?;
        let mut event = "";
        let mut data = String::new();
        for line in text.trim_start_matches('\u{feff}').lines() {
            if let Some(name) = line.strip_prefix("event:") {
                event = name.trim();
            } else if let Some(part) = line.strip_prefix("data:") {
                if !data.is_empty() {
                    data.push('\n');
                }
                data.push_str(part.strip_prefix(' ').unwrap_or(part));
            }
        }
        let failed = matches!(event, "error" | "response.failed" | "response.cancelled");
        if data.is_empty() && !failed {
            return Ok((": keepalive\n\n".into(), false));
        }
        if !failed && data.trim() == "[DONE]" && self.api == Api::Chat {
            return Ok(("data: [DONE]\n\n".into(), true));
        }
        let mut value: Value = serde_json::from_str(&data).map_err(|_| invalid)?;
        self.tokens.observe(&value, &mut self.attempt);
        if failed {
            return Err(invalid);
        }
        normalize(&mut value, &self.route)?;
        let kind = value["type"].as_str().unwrap_or(event);
        let terminal = match self.api {
            Api::Chat => false,
            Api::Responses => matches!(kind, "response.completed" | "response.incomplete"),
            Api::Messages => kind == "message_stop",
        };
        let frame = if event.is_empty() {
            format!("data: {value}\n\n")
        } else {
            // Don't echo arbitrary metadata or permit event-name injection.
            if event.len() > 128
                || !event
                    .bytes()
                    .all(|b| b.is_ascii_alphanumeric() || b"._-".contains(&b))
                || (!self.route.secret.is_empty() && event.contains(&self.route.secret))
            {
                return Err(invalid);
            }
            format!("event: {event}\ndata: {value}\n\n")
        };
        Ok((frame, terminal))
    }
}

// Single pass even for one-byte network chunks. Normalize CR, LF and CRLF
// before decoding UTF-8 so an arbitrary TCP split cannot corrupt JSON deltas.
#[derive(Default)]
struct Decoder {
    frame: Vec<u8>,
    skip_lf: bool,
}

impl Decoder {
    fn take(&mut self, pending: &mut Bytes) -> Result<Option<Vec<u8>>, StatusCode> {
        for (index, &byte) in pending.iter().enumerate() {
            if std::mem::take(&mut self.skip_lf) && byte == b'\n' {
                continue;
            }
            self.skip_lf = byte == b'\r';
            let byte = if self.skip_lf { b'\n' } else { byte };
            if byte == b'\n' && self.frame.last() == Some(&b'\n') {
                let _ = pending.split_to(index + 1);
                return Ok(Some(std::mem::take(&mut self.frame)));
            }
            if self.frame.len() >= MAX_EVENT {
                return Err(StatusCode::BAD_GATEWAY);
            }
            self.frame.push(byte);
        }
        *pending = Bytes::new();
        Ok(None)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn arbitrary_byte_boundaries_and_line_endings() {
        let mut decoder = Decoder::default();
        let mut frames = vec![];
        for &byte in "event: ping\r\ndata: 你\r\n\r\ndata: 1\r\rdata: 2\n\n".as_bytes() {
            if let Some(frame) = decoder.take(&mut Bytes::copy_from_slice(&[byte])).unwrap() {
                frames.push(String::from_utf8(frame).unwrap());
            }
        }
        assert_eq!(
            frames,
            ["event: ping\ndata: 你\n", "data: 1\n", "data: 2\n"]
        );
    }

    #[test]
    fn unterminated_event_is_bounded() {
        let mut decoder = Decoder::default();
        assert!(decoder
            .take(&mut Bytes::from(vec![b'x'; MAX_EVENT]))
            .unwrap()
            .is_none());
        assert_eq!(
            decoder.take(&mut Bytes::from_static(b"x")),
            Err(StatusCode::BAD_GATEWAY)
        );
    }
}
