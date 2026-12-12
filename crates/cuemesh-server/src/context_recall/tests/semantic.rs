use super::*;
use cuemesh_persist::NewMemory;

pub(super) async fn retain(state: &AppState, agent: &str, key: &str, text: &str) -> i64 {
    state
        .store
        .add_memory(
            agent,
            NewMemory {
                source: "manual".into(),
                event_key: key.into(),
                priority: 0,
                content: text.into(),
            },
        )
        .await
        .unwrap()
        .id
}

#[tokio::test]
async fn memory_references_require_an_exact_agent_and_disappear_when_forgotten() {
    let state = state().await;
    let id = retain(&state, "maya", "style", "Use warm lighting and rim lights").await;
    retain(&state, "ue", "style", "Other lighting settings").await;
    let app = router(state.clone());
    let path = "/api/v1/contexts/search?q=lighting&scope=memory&clientId=maya&retrieval=auto";
    let result = ok(&app, path).await;
    assert_eq!(result["count"], 1);
    assert_eq!(result["retrieval"]["used"], "text");
    assert_eq!(
        result["items"][0]["reference"],
        json!({"clientId":"maya","contextId":"memory","recordId":id.to_string(),"kind":"memory"})
    );
    let exact = format!("/api/v1/contexts/maya/memory/records/{id}?kind=memory");
    assert_eq!(
        ok(&app, &exact).await["content"],
        "Use warm lighting and rim lights"
    );
    get(
        &app,
        &exact.replace("maya", "ue"),
        Some(TOKEN),
        StatusCode::NOT_FOUND,
    )
    .await;
    get(
        &app,
        &format!("{exact}&seq=0"),
        Some(TOKEN),
        StatusCode::BAD_REQUEST,
    )
    .await;
    get(
        &app,
        "/api/v1/contexts/search?q=lighting&scope=memory",
        Some(TOKEN),
        StatusCode::BAD_REQUEST,
    )
    .await;
    get(
        &app,
        &format!("{path}&contextId=s1"),
        Some(TOKEN),
        StatusCode::BAD_REQUEST,
    )
    .await;
    get(
        &app,
        "/api/v1/contexts/search?q=lighting&retrieval=remote",
        Some(TOKEN),
        StatusCode::BAD_REQUEST,
    )
    .await;
    assert!(state.store.remove_memory("maya", id).await.unwrap());
    get(&app, &exact, Some(TOKEN), StatusCode::NOT_FOUND).await;
    assert_eq!(ok(&app, path).await["count"], 0);
    assert_eq!(ok(&app, &path.replace("maya", "ue")).await["count"], 1);
}

#[tokio::test]
async fn unavailable_semantics_preserves_text_results_with_explicit_fallback() {
    let state = state().await;
    session(&state, "s1", "maya").await;
    message(&state, "s1", "m1", "user", "lighting API_KEY=very_private").await;
    let app = router(state);
    let result = ok(
        &app,
        "/api/v1/contexts/search?q=lighting&retrieval=semantic&clientId=maya",
    )
    .await;
    assert_eq!(result["retrieval"]["used"], "text");
    assert_eq!(result["retrieval"]["semanticFallback"], true);
    assert_eq!(result["items"][0]["reference"]["recordId"], "m1");
    assert!(!result.to_string().contains("very_private"));
}

#[tokio::test]
#[ignore = "requires CUEMESH_RECALL_HOME with the verified offline CPU runtime"]
async fn actual_e5_http_search_preserves_authority_and_reuses_memory_index() {
    crate::local_recall::LIVE_MODEL
        .scope((), live_semantic_recall())
        .await;
}

async fn live_semantic_recall() {
    use std::time::Instant;
    let state = state().await;
    session(&state, "s1", "maya").await;
    session(&state, "s2", "maya").await;
    session(&state, "s3", "ue").await;
    message(
        &state,
        "s1",
        "m1",
        "assistant",
        "Relink missing texture files in the shader material editor.",
    )
    .await;
    message(
        &state,
        "s2",
        "m2",
        "user",
        "Create a new skeleton with a wrist joint.",
    )
    .await;
    message(
        &state,
        "s3",
        "m3",
        "user",
        "How can I repair a missing texture path?",
    )
    .await;
    let memory_id = retain(
        &state,
        "maya",
        "a",
        "Relink missing texture files in the shader material editor.",
    )
    .await;
    retain(
        &state,
        "maya",
        "b",
        "Move character joints to change the skeleton.",
    )
    .await;
    let app = router(state.clone());
    let path="/api/v1/contexts/search?q=repair%20broken%20textures&clientId=maya&retrieval=semantic&limit=2";
    let start = Instant::now();
    let page = ok(&app, path).await;
    let cold = start.elapsed();
    assert_eq!(page["retrieval"]["used"], "semantic", "{page}");
    assert_eq!(page["retrieval"]["vectorsScored"], 2);
    assert_eq!(page["items"][0]["reference"]["recordId"], "m1");
    assert_eq!(page["items"][0]["seq"], 0);
    assert!(!page.to_string().contains("m3"));
    let detail = ok(&app, "/api/v1/contexts/maya/s1/records/m1?kind=message").await;
    assert!(detail["content"].as_str().unwrap().starts_with("Relink"));
    let mut samples = Vec::new();
    for _ in 0..15 {
        let now = Instant::now();
        let again = ok(&app, path).await;
        samples.push(now.elapsed());
        assert_eq!(again["retrieval"]["pending"], 0);
        assert_eq!(
            again["items"][0]["reference"],
            page["items"][0]["reference"]
        );
    }
    samples.sort();
    println!(
        "E5 in-process HTTP, two visible passages: cold {cold:?}, warm p50 {:?}, p95 {:?}",
        samples[7], samples[14]
    );
    let memory_path = format!("{path}&scope=memory");
    let memories = ok(&app, &memory_path).await;
    assert_eq!(
        memories["items"][0]["reference"]["recordId"],
        memory_id.to_string()
    );
    assert_eq!(memories["items"][0]["reference"]["kind"], "memory");
    assert_eq!(memories["retrieval"]["vectorsScored"], 2);
    state.store.remove_memory("maya", memory_id).await.unwrap();
    let remaining = ok(&app, &memory_path).await;
    assert_eq!(remaining["retrieval"]["vectorsScored"], 1);
    assert_ne!(
        remaining["items"][0]["reference"]["recordId"],
        memory_id.to_string()
    );
}
