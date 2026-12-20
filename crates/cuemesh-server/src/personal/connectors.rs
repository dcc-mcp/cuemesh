//! A late registration must not resurrect a connector on a draining service.
use super::{wechat::LiveWechatEntry, wecom::LiveWecomEntry};
use std::collections::HashMap;
use std::sync::Mutex;

#[derive(Default)]
pub(crate) struct Connectors {
    pub(super) wechat: Registry<LiveWechatEntry>,
    pub(super) wecom: Registry<LiveWecomEntry>,
}

impl Connectors {
    pub(crate) fn shutdown(&self) {
        self.wechat.close(|entry| entry.stop());
        self.wecom.close(|entry| entry.stop());
    }
}

/// None is a permanent shutdown fence for this service only. The same
/// lock covers starting and registering the worker, replacing it and closing.
pub(super) struct Registry<T>(Mutex<Option<HashMap<String, T>>>);

impl<T> Default for Registry<T> {
    fn default() -> Self {
        Self(Mutex::new(Some(HashMap::new())))
    }
}

impl<T> Registry<T> {
    pub(super) fn with<R>(&self, change: impl FnOnce(&mut HashMap<String, T>) -> R) -> Option<R> {
        self.0.lock().ok()?.as_mut().map(change)
    }

    fn close(&self, stop: impl Fn(T)) {
        let mut registry = self.0.lock().unwrap_or_else(|e| e.into_inner());
        if let Some(entries) = registry.take() {
            for entry in entries.into_values() {
                stop(entry);
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Arc;

    #[test]
    fn draining_service_rejects_late_registration_without_affecting_another_service() {
        let first = Arc::new(Registry::<u32>::default());
        let draining_request = first.clone();
        let second = Registry::<u32>::default();
        first.with(|rows| rows.insert("same".into(), 1));
        second.with(|rows| rows.insert("same".into(), 2));
        let stopped = std::cell::Cell::new(0);
        first.close(|id| stopped.set(id));
        first.close(|_| panic!("duplicate stop"));
        assert_eq!(stopped.get(), 1);
        assert!(draining_request
            .with(|_| panic!("late registration"))
            .is_none());
        assert_eq!(second.with(|rows| rows.remove("same")), Some(Some(2)));
    }
}
