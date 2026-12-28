//! Exercise the exact owner gate used by library item reads and registration.
//! Item indexing and publication are tested in the library module.
use super::*;

async fn library_gate(
    accounts::ScopedState(state): accounts::ScopedState,
    principal: Extension<Principal>,
    headers: HeaderMap,
) -> Result<StatusCode, ServerError> {
    context_recall::Recall::http(&state, Some(principal.clone()), &headers)?;
    owner(&state, principal, &headers)?;
    assert_eq!(headers.get_all(header::AUTHORIZATION).iter().count(), 1);
    assert!(headers[header::AUTHORIZATION].is_sensitive());
    assert!(!headers.contains_key("x-cuemesh-token"));
    Ok(StatusCode::NO_CONTENT)
}

#[tokio::test]
async fn library_requests_reach_the_real_scoped_owner_gate_with_one_private_credential() {
    let mut state = context_recall::tests::state()
        .await
        .with_owner_pid(Some(std::process::id()));
    state.token = None;
    let (public, mut handle) = state.with_desktop_management(&[]).unwrap();
    let (private, credential) = private_state(&public).unwrap();
    let routes = |state: AppState| {
        Router::new()
            .route(
                "/api/v1/library/items",
                get(library_gate).post(library_gate),
            )
            .route("/api/v1/library/items/{id}", get(library_gate))
            .layer(middleware::from_fn_with_state(state.clone(), authenticate))
            .with_state(state)
    };
    handle.service = routes(private);
    handle.credential = credential;
    let public = routes(public);
    let requests = || {
        [
            Request::get("/api/v1/library/items?kind=image&limit=10&q=frame%201")
                .body(Body::empty())
                .unwrap(),
            Request::get(format!("/api/v1/library/items/o_{}", "a".repeat(64)))
                .body(Body::empty())
                .unwrap(),
            Request::post("/api/v1/library/items")
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from("{}"))
                .unwrap(),
        ]
    };
    for req in requests() {
        assert_eq!(
            public.clone().oneshot(req).await.unwrap().status(),
            StatusCode::FORBIDDEN
        );
    }
    for req in requests() {
        assert_eq!(
            handle.request(req).await.unwrap().status(),
            StatusCode::NO_CONTENT
        );
    }
    handle.revoke();
    for req in requests() {
        assert!(matches!(
            handle.request(req).await,
            Err(ServerError::Forbidden)
        ));
    }
}
