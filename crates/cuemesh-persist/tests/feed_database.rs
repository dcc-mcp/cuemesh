//! Real PostgreSQL coverage. `pwsh -File tests/e2e/feed-postgres.ps1 -Benchmark`
//! provisions an isolated cluster, runs the shared backend contract and these
//! tests, then removes the cluster. No default test connects to a database.
use cuemesh_persist::{NewFeedEntry, NewMemory, PersistError, PostgresStore, Store};
use std::time::{Duration, Instant};

async fn store() -> PostgresStore {
    let dsn =
        std::env::var("CUEMESH_TEST_POSTGRES_DSN").expect("use the disposable database runner");
    PostgresStore::open_with_pool_size(&dsn, 1).await.unwrap()
}

fn note(i: usize) -> NewMemory {
    NewMemory {
        source: "fixture".into(),
        event_key: format!("note-{i}"),
        content: format!("Note {i}: {}", "m".repeat(192)),
        priority: (i % 5) as i32,
    }
}

fn event(agent_id: &str, i: usize) -> NewFeedEntry {
    NewFeedEntry {
        agent_id: Some(agent_id.into()),
        source: "fixture".into(),
        event_key: format!("event-{i}"),
        kind: "note".into(),
        style: None,
        title: format!("Sample {i}"),
        body: "f".repeat(256),
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires a fresh disposable PostgreSQL database"]
async fn postgres_concurrent_replay_and_retirement() {
    let (a, b) = tokio::join!(store(), store());
    a.migrate().await.unwrap();
    let agent = "feed-race";
    let other = "feed-race-other";
    let (left, right) = tokio::join!(
        a.append_feed(event(agent, 0)),
        b.append_feed(event(agent, 0))
    );
    let entry = left.unwrap();
    assert_eq!(entry, right.unwrap());
    assert_eq!(
        a.list_feed(Some(agent), None, 10).await.unwrap().items,
        [entry]
    );

    let (left, right) = tokio::join!(a.add_memory(agent, note(0)), b.add_memory(agent, note(0)));
    let original = left.unwrap();
    assert_eq!(original, right.unwrap());
    assert_eq!(a.memory_revision(agent).await.unwrap(), 1);
    let separate = b.add_memory(other, note(0)).await.unwrap();
    let (left, right) = tokio::join!(
        a.remove_memory(agent, original.id),
        b.remove_memory(agent, original.id)
    );
    assert_ne!(
        left.unwrap(),
        right.unwrap(),
        "only one delete changed state"
    );
    assert!(matches!(
        a.add_memory(agent, note(0)).await,
        Err(PersistError::Conflict(_))
    ));
    let after = b.hot_memories(agent, 8).await.unwrap();
    assert_eq!(after.revision, 2);
    assert!(after.items.is_empty());
    assert_eq!(a.hot_memories(other, 8).await.unwrap().items, [separate]);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires a fresh disposable PostgreSQL database"]
async fn postgres_concurrent_snapshot_matches_revision() {
    let (reader, writer) = tokio::join!(store(), store());
    writer.migrate().await.unwrap();
    let agent = "feed-snapshot";
    // Exactly one note per revision. A page must not mix a revision from one
    // PostgreSQL snapshot with note rows seen after the concurrent write.
    let (_, ()) = tokio::join!(
        async {
            for i in 0..24 {
                writer.add_memory(agent, note(i)).await.unwrap();
            }
        },
        async {
            for _ in 0..48 {
                let page = reader.hot_memories(agent, 32).await.unwrap();
                assert_eq!(page.items.len() as i64, page.revision);
            }
        }
    );
    assert_eq!(
        reader.hot_memories(agent, 32).await.unwrap().items.len(),
        24
    );
}

fn report(label: &str, samples: &mut [Duration]) {
    samples.sort_unstable();
    let percentile =
        |p: usize| samples[(samples.len() * p).div_ceil(100) - 1].as_secs_f64() * 1000.0;
    println!(
        "{label}: n={} p50={:.3} ms p95={:.3} ms",
        samples.len(),
        percentile(50),
        percentile(95)
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "synthetic PostgreSQL benchmark; opt in with -Benchmark"]
async fn postgres_feed_read_benchmark() {
    const AGENTS: usize = 64;
    const PER_AGENT: usize = 32;
    const SAMPLES: usize = 256;
    let (writer, reader) = tokio::join!(store(), store());
    writer.migrate().await.unwrap();
    let agents: Vec<_> = (0..AGENTS).map(|i| format!("feed-bench-{i}")).collect();
    for i in 0..PER_AGENT {
        for agent in &agents {
            writer.append_feed(event(agent, i)).await.unwrap();
            writer.add_memory(agent, note(i)).await.unwrap();
        }
    }
    println!("Synthetic fixture: {AGENTS} agents x {PER_AGENT} feed entries + {PER_AGENT} notes/agent; 256-byte feed bodies, ~200-byte notes; one reader, no concurrent writes. Durations are Store round trips, including decoding, not HTTP or model latency.");
    let mut reload = Vec::with_capacity(SAMPLES);
    let mut verify = Vec::with_capacity(SAMPLES);
    let mut history = Vec::with_capacity(SAMPLES);
    // First rotation warms the pool, database and filesystem caches. 'Reload'
    // denotes an application-cache miss, not a cold disk or connection. Verify
    // is only the DB operation needed to validate a cached revision.
    for i in 0..(AGENTS + SAMPLES) {
        let agent = &agents[i % AGENTS];
        for j in 0..3 {
            // Rotate operation order so one query does not always warm the next.
            let op = (i + j) % 3;
            let start = Instant::now();
            let queue = match op {
                0 => {
                    let page = reader.hot_memories(agent, 8).await.unwrap();
                    let elapsed = start.elapsed();
                    assert_eq!((page.items.len(), page.revision), (8, PER_AGENT as i64));
                    (&mut reload, elapsed)
                }
                1 => {
                    let revision = reader.memory_revision(agent).await.unwrap();
                    let elapsed = start.elapsed();
                    assert_eq!(revision, PER_AGENT as i64);
                    (&mut verify, elapsed)
                }
                _ => {
                    let page = reader.list_feed(Some(agent), None, 20).await.unwrap();
                    let elapsed = start.elapsed();
                    assert_eq!(page.items.len(), 20);
                    (&mut history, elapsed)
                }
            };
            if i >= AGENTS {
                queue.0.push(queue.1);
            }
        }
    }
    report("notes reload (top 8 plus revision)", &mut reload);
    report("notes verification (revision only)", &mut verify);
    report("scoped feed page (20 entries)", &mut history);
}
