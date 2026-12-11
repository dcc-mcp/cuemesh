//! Reproducible in-process benchmark of concurrent settings reads.
//!
//! Usage: cargo run --release --example concurrency_bench -- <path-to-db>
//!
//! Opens a file-backed store, seeds N agent profiles, then measures how long
//! M concurrent readers take to read them all. This isolates store-level lock
//! contention from HTTP/client/GIL overhead.

use cuemesh_persist::{SqliteStore, Store};
use std::path::PathBuf;
use std::time::Instant;

const AGENTS: usize = 32;
const READERS: usize = 20;
const READS_PER_TASK: usize = 40;
const ROUNDS: usize = 6;
const WARMUP_ROUNDS: usize = 2;

#[tokio::main(flavor = "multi_thread", worker_threads = 8)]
async fn main() {
    let path = std::env::args()
        .nth(1)
        .map(PathBuf::from)
        .unwrap_or_else(|| PathBuf::from("concurrency_bench.db"));

    let store = SqliteStore::open(&path).expect("open store");
    store.migrate().await.expect("migrate");

    let keys: Vec<String> = (0..AGENTS).map(|i| format!("agent:a{i}")).collect();
    for (i, key) in keys.iter().enumerate() {
        store
            .merge_settings(key, 0, serde_json::json!({"name": format!("agent-{i}")}))
            .await
            .expect("seed");
    }

    async fn round(store: &SqliteStore, keys: &[String]) -> f64 {
        let start = Instant::now();
        let mut tasks = Vec::new();
        for _ in 0..READERS {
            let store = store.clone();
            let keys = keys.to_vec();
            tasks.push(tokio::spawn(async move {
                for i in 0..READS_PER_TASK {
                    let key = &keys[i % keys.len()];
                    let (_, value) = store.settings(key).await.expect("read");
                    debug_assert!(value.get("name").is_some());
                }
            }));
        }
        for task in tasks {
            task.await.expect("join");
        }
        start.elapsed().as_secs_f64() * 1000.0
    }

    // warmup
    for _ in 0..WARMUP_ROUNDS {
        round(&store, &keys).await;
    }

    let mut samples = Vec::new();
    for _ in 0..ROUNDS {
        samples.push(round(&store, &keys).await);
    }
    samples.sort_by(|a, b| a.partial_cmp(b).unwrap());
    let median = samples[samples.len() / 2];
    println!(
        "readers={READERS} reads_each={READS_PER_TASK} total={} median_ms={median:.2} samples_ms={:?}",
        READERS * READS_PER_TASK,
        samples.iter().map(|s| format!("{s:.1}")).collect::<Vec<_>>()
    );
}
