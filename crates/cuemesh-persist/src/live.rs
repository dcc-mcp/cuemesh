//! Process-local, reference-counted live topics. Durable cursors remain authoritative.
use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::sync::broadcast;

pub struct Topics<T> {
    inner: Arc<Mutex<HashMap<String, Entry<T>>>>,
}

struct Entry<T> {
    sender: broadcast::Sender<T>,
    viewers: usize,
}

impl<T> Clone for Topics<T> {
    fn clone(&self) -> Self {
        Self {
            inner: self.inner.clone(),
        }
    }
}

impl<T> Default for Topics<T> {
    fn default() -> Self {
        Self {
            inner: Arc::new(Mutex::new(HashMap::new())),
        }
    }
}

impl<T: Clone> Topics<T> {
    pub fn subscribe(&self, topic: String) -> Subscription<T> {
        let mut topics = self.inner.lock().expect("live topics lock");
        let entry = topics.entry(topic.clone()).or_insert_with(|| Entry {
            sender: broadcast::channel(128).0,
            viewers: 0,
        });
        entry.viewers += 1;
        Subscription {
            receiver: entry.sender.subscribe(),
            topics: self.clone(),
            topic,
        }
    }

    pub fn publish(&self, topic: &str, payload: T) {
        let topics = self.inner.lock().expect("live topics lock");
        if let Some(entry) = topics.get(topic) {
            let _ = entry.sender.send(payload);
        }
    }

    pub fn viewers(&self) -> usize {
        self.inner
            .lock()
            .expect("live topics lock")
            .values()
            .map(|entry| entry.viewers)
            .sum()
    }

    /// Keep idle connections cheap under load without delaying write notifications.
    pub fn keepalive(&self) -> Duration {
        Duration::from_secs(match self.viewers() {
            0..=63 => 15,
            64..=255 => 30,
            _ => 60,
        })
    }
}

pub struct Subscription<T> {
    receiver: broadcast::Receiver<T>,
    topics: Topics<T>,
    topic: String,
}

impl<T: Clone> Subscription<T> {
    pub async fn recv(&mut self) -> Result<T, broadcast::error::RecvError> {
        self.receiver.recv().await
    }

    /// Merge queued invalidations before reading the authoritative durable cursor.
    pub fn drain(&mut self) {
        loop {
            match self.receiver.try_recv() {
                Ok(_) | Err(broadcast::error::TryRecvError::Lagged(_)) => {}
                Err(_) => return,
            }
        }
    }
}

impl<T> Drop for Subscription<T> {
    fn drop(&mut self) {
        let mut topics = self.topics.inner.lock().expect("live topics lock");
        if let Some(entry) = topics.get_mut(&self.topic) {
            entry.viewers -= 1;
            if entry.viewers == 0 {
                topics.remove(&self.topic);
            }
        }
    }
}

pub fn event_topic(session: &str, run: Option<&str>) -> String {
    // JSON avoids collisions between arbitrary session/run identifiers.
    serde_json::to_string(&(session, run)).expect("string topic")
}

#[cfg(test)]
mod tests;
