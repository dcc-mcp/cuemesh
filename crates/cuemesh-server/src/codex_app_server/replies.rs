//! Some providers return a complete agent message without streaming text.
//! Deduplicate by the native item inside an already verified thread and turn.
use serde_json::Value;
use std::collections::HashMap;

#[derive(PartialEq)]
enum Delivery {
    Streaming,
    Completed,
}

#[derive(Default)]
pub(super) struct Replies {
    items: HashMap<String, Delivery>,
    ambiguous: bool,
}

fn identifier(raw: &Value) -> Option<&str> {
    raw.as_str().filter(|id| {
        !id.is_empty() && id.len() <= 256 && *id == id.trim() && !id.chars().any(char::is_control)
    })
}

impl Replies {
    pub(super) fn delta<'a>(&mut self, event: &'a Value) -> Option<&'a str> {
        let text = event["delta"].as_str().filter(|s| !s.is_empty())?;
        if let Some(id) = identifier(&event["itemId"]) {
            match self.items.get(id) {
                Some(Delivery::Completed) => return None,
                Some(Delivery::Streaming) => (),
                None if self.items.len() < 4096 => {
                    self.items.insert(id.into(), Delivery::Streaming);
                }
                None => self.ambiguous = true,
            }
        } else {
            // Preserve older streams but do not guess which completion to replay.
            self.ambiguous = true;
        }
        Some(text)
    }

    pub(super) fn complete<'a>(&mut self, item: &'a Value) -> Option<&'a str> {
        if self.ambiguous
            || item["type"] != "agentMessage"
            || !(item["phase"].is_null()
                || item["phase"] == "final_answer"
                || item["phase"] == "finalAnswer")
        {
            return None;
        }
        let id = identifier(&item["id"])?;
        let text = item["text"]
            .as_str()
            .filter(|text| !text.trim().is_empty())?;
        if self.items.len() >= 4096 && !self.items.contains_key(id) {
            self.ambiguous = true;
            return None;
        }
        self.items
            .insert(id.into(), Delivery::Completed)
            .is_none()
            .then_some(text)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn a_completed_message_after_approval_is_shown_once() {
        let mut replies = Replies::default();
        let item = json!({"type":"agentMessage","id":"answer","text":"done","phase":null});
        assert_eq!(replies.complete(&item), Some("done"));
        assert_eq!(replies.complete(&item), None);
        assert_eq!(
            replies.delta(&json!({"itemId":"answer","delta":"late"})),
            None
        );
        assert_eq!(
            replies.delta(&json!({"itemId":"next","delta":"a"})),
            Some("a")
        );
        assert_eq!(
            replies.delta(&json!({"itemId":"next","delta":"b"})),
            Some("b")
        );
        assert_eq!(
            replies.complete(&json!({"type":"agentMessage","id":"next","text":"ab"})),
            None
        );
        assert_eq!(
            replies.complete(
                &json!({"type":"agentMessage","id":"last","text":"ok","phase":"final_answer"})
            ),
            Some("ok")
        );
    }

    #[test]
    fn no_replay_for_ambiguous_or_non_public_items() {
        let mut replies = Replies::default();
        for item in [
            json!({"type":"commandExecution","id":"a","text":"private"}),
            json!({"type":"agentMessage","id":"b","text":"progress","phase":"commentary"}),
            json!({"type":"agentMessage","id":"c","text":"private","phase":"other"}),
            json!({"type":"agentMessage","text":"unidentified"}),
        ] {
            assert_eq!(replies.complete(&item), None);
        }
        assert_eq!(replies.delta(&json!({"delta":"legacy"})), Some("legacy"));
        assert_eq!(
            replies.complete(&json!({"type":"agentMessage","id":"legacy","text":"legacy"})),
            None
        );
    }
}
