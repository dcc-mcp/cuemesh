//! Reproducible HTTP loopback benchmark for concurrent read endpoints.
//!
//! Usage: cargo run --release -p cuemesh-cli --example http_concurrency_bench -- <base-url> [concurrency] [rounds]
//!
//! Uses a single pooled reqwest client (no per-request process spawn) and Tokio
//! tasks, so the numbers reflect server behaviour rather than client overhead.
//! Reports serial median, concurrent batch wall time, and per-request median /
//! p90 / max, and verifies that every response body is identical.

use std::time::Instant;

#[tokio::main(flavor = "multi_thread", worker_threads = 8)]
async fn main() {
    let base = std::env::args()
        .nth(1)
        .expect("usage: http_concurrency_bench <base-url> [concurrency] [rounds]");
    let concurrency: usize = std::env::args()
        .nth(2)
        .and_then(|v| v.parse().ok())
        .unwrap_or(20);
    let rounds: usize = std::env::args()
        .nth(3)
        .and_then(|v| v.parse().ok())
        .unwrap_or(8);

    let url = format!("{}/api/v1/agents", base.trim_end_matches('/'));
    let client = reqwest::Client::builder()
        .pool_max_idle_per_host(concurrency + 4)
        .build()
        .expect("build client");

    async fn fetch(client: &reqwest::Client, url: &str) -> (f64, String) {
        let start = Instant::now();
        let response = client.get(url).send().await.expect("request");
        let status = response.status();
        let body = response.text().await.expect("body");
        assert!(status.is_success(), "unexpected status {status}");
        (start.elapsed().as_secs_f64() * 1000.0, body)
    }

    // warmup
    for _ in 0..5 {
        fetch(&client, &url).await;
    }

    let mut serial = Vec::new();
    for _ in 0..30 {
        serial.push(fetch(&client, &url).await.0);
    }

    let mut batch = Vec::new();
    let mut per_request = Vec::new();
    let mut reference: Option<String> = None;
    for _ in 0..rounds {
        let start = Instant::now();
        let mut tasks = Vec::new();
        for _ in 0..concurrency {
            let client = client.clone();
            let url = url.clone();
            tasks.push(tokio::spawn(async move { fetch(&client, &url).await }));
        }
        let mut bodies = Vec::new();
        for task in tasks {
            let (latency, body) = task.await.expect("join");
            per_request.push(latency);
            bodies.push(body);
        }
        batch.push(start.elapsed().as_secs_f64() * 1000.0);
        // Every concurrent response in a round must be identical.
        assert!(
            bodies.iter().all(|b| b == &bodies[0]),
            "inconsistent response bodies"
        );
        let canonical = bodies.swap_remove(0);
        match &reference {
            None => reference = Some(canonical),
            Some(expected) => assert_eq!(&canonical, expected, "body changed across rounds"),
        }
    }

    let sorted = |v: &mut Vec<f64>| {
        v.sort_by(|a, b| a.partial_cmp(b).unwrap());
    };
    let median = |v: &[f64]| v[v.len() / 2];
    sorted(&mut serial);
    sorted(&mut batch);
    sorted(&mut per_request);
    let p90 = per_request[(per_request.len() as f64 * 0.9) as usize];

    println!(
        "concurrency={concurrency} rounds={rounds} successes={}",
        per_request.len()
    );
    println!("serial    median_ms={:.2}", median(&serial));
    println!("batch     median_ms={:.2}", median(&batch));
    println!(
        "request   median_ms={:.2} p90_ms={:.2} max_ms={:.2}",
        median(&per_request),
        p90,
        per_request[per_request.len() - 1]
    );
    println!("body_bytes={}", reference.unwrap().len());
}
