use super::*;

#[tokio::test]
async fn rejects_unsigned_tampered_unmapped_and_invalid_claims() {
    let f = Fixture::new().await;
    let valid = claims(&f.issuer);
    let now = Utc::now().timestamp();
    for (field, invalid) in [
        ("iss", json!("https://wrong.invalid")),
        ("aud", json!("another-service")),
        ("aud", json!(["other"])),
        ("aud", json!(["cuemesh", 7])),
        ("sub", json!("unmapped")),
        ("sub", json!("")),
        ("exp", json!(now - 1)),
        ("exp", json!(now)),
        ("exp", json!("123")),
        ("nbf", json!(now + 900)),
        ("nbf", Value::Null),
        ("iat", json!(now + 600)),
        ("iat", json!(-1)),
    ] {
        let mut data = valid.clone();
        data[field] = invalid;
        let rejected = read(&f.app, ME, &f.key.issue(&data), StatusCode::UNAUTHORIZED).await;
        assert!(!rejected.to_string().contains("id-7"));
    }
    for field in ["iss", "sub", "aud", "exp"] {
        let mut data = valid.clone();
        data.as_object_mut().unwrap().remove(field);
        read(&f.app, ME, &f.key.issue(&data), StatusCode::UNAUTHORIZED).await;
    }
    for header in [
        json!({"alg":"HS256","kid":"one"}),
        json!({"alg":"RS256","kid":"one"}),
        json!({"alg":"ES256"}),
        json!({"alg":"ES256","kid":""}),
        json!({"alg":"ES256","kid":"one","crit":["unrecognized"],"unrecognized":true}),
    ] {
        read(
            &f.app,
            ME,
            &f.key.sign(&header, &valid),
            StatusCode::UNAUTHORIZED,
        )
        .await;
    }
    let unsigned = format!(
        "{}.{}.",
        B64.encode(r#"{"alg":"none","kid":"one"}"#),
        B64.encode(valid.to_string())
    );
    for bad in [
        unsigned,
        Key::new("one").issue(&valid),
        "bad.format".into(),
        "broken".into(),
    ] {
        read(&f.app, ME, &bad, StatusCode::UNAUTHORIZED).await;
    }
    // An untrusted JWK URL in a signed header never replaces the pinned URL.
    let header = json!({"alg":"ES256","kid":"one","jku":"http://127.0.0.1:1/unused"});
    let mut minimal = valid;
    minimal.as_object_mut().unwrap().remove("iat");
    minimal.as_object_mut().unwrap().remove("nbf");
    minimal["aud"] = json!("cuemesh");
    read(&f.app, ME, &f.key.sign(&header, &minimal), StatusCode::OK).await;
    assert_eq!(f.issuer.requests(), 1);
}

#[tokio::test]
async fn trusted_gateway_uses_separate_keys_and_a_short_lifetime() {
    let f = Fixture::new().await;
    let signing = Key::new("one");
    let gateway = Issuer::start(&signing).await;
    let mut config = policy(&f.issuer);
    let mut front = policy(&gateway);
    front["providers"][0]["kind"] = json!("external_gateway");
    front["providers"][0]["id"] = json!("login");
    front["providers"][0]["audience"] = json!("internal");
    front["mappings"][0]["provider"] = json!("login");
    front["mappings"][0]["external_subject"] = json!("another-id");
    config["providers"]
        .as_array_mut()
        .unwrap()
        .push(front["providers"][0].clone());
    config["mappings"]
        .as_array_mut()
        .unwrap()
        .push(front["mappings"][0].clone());
    f.configure(&config);
    let now = Utc::now().timestamp();
    let mut data = claims(&gateway);
    data["aud"] = json!("internal");
    data["sub"] = json!("another-id");
    data["iat"] = json!(now - 10);
    data["exp"] = json!(now + 290);
    let jwt = signing.issue(&data);
    let me = read(&f.app, ME, &jwt, StatusCode::OK).await;
    assert_eq!(me["auth_method"], "external_gateway");
    let oidc = read(&f.app, ME, &f.jwt(), StatusCode::OK).await;
    assert_eq!(me["subject_id"], oidc["subject_id"]);
    call(
        &f.app,
        bearer(Request::post(MEMORY), &jwt),
        Some(json!({"op":"write","source":"session","text":"persisted fixture"})),
        StatusCode::OK,
    )
    .await;
    let result = call(
        &f.app,
        bearer(Request::post(MEMORY), &f.jwt()),
        Some(json!({"op":"search","query":"persisted"})),
        StatusCode::OK,
    )
    .await;
    assert_eq!(result["hits"][0]["text"], "persisted fixture");
    read(&f.app, ME, &f.key.issue(&data), StatusCode::UNAUTHORIZED).await;
    for (field, invalid) in [
        ("sub", json!("id-7")),
        ("exp", json!(now + 291)),
        ("aud", json!("cuemesh")),
        ("iat", json!(now + 1_000)),
    ] {
        let mut bad = data.clone();
        bad[field] = invalid;
        read(&f.app, ME, &signing.issue(&bad), StatusCode::UNAUTHORIZED).await;
    }
    data.as_object_mut().unwrap().remove("iat");
    read(&f.app, ME, &signing.issue(&data), StatusCode::UNAUTHORIZED).await;
}

#[tokio::test]
async fn rsa_provider_checks_key_family_and_algorithm_policy() {
    use rsa::{pkcs1::EncodeRsaPrivateKey, traits::PublicKeyParts, PrivateKey};
    let f = Fixture::new().await;
    let private = tokio::task::spawn_blocking(PrivateKey::generate)
        .await
        .unwrap();
    let jwk = json!({
        "kid":"rsa","kty":"RSA", "n":B64.encode(private.n().to_be_bytes_trimmed_vartime()),
        "e":B64.encode(private.e().to_be_bytes_trimmed_vartime())
    });
    f.issuer
        .publish(StatusCode::OK, json!({"keys":[jwk, f.key.jwk()]}));
    let mut header = jsonwebtoken::Header::new(jsonwebtoken::Algorithm::RS256);
    header.kid = Some("rsa".into());
    let key = jsonwebtoken::EncodingKey::from_rsa_der(private.to_pkcs1_der().unwrap().as_bytes());
    let valid = jsonwebtoken::encode(&header, &claims(&f.issuer), &key).unwrap();
    read(&f.app, ME, &valid, StatusCode::UNAUTHORIZED).await;
    assert_eq!(f.issuer.requests(), 0);
    let mut config = policy(&f.issuer);
    config["providers"][0]["algorithms"] = json!(["RS256"]);
    f.configure(&config);
    read(&f.app, ME, &valid, StatusCode::OK).await;
    read(&f.app, ME, &f.jwt(), StatusCode::UNAUTHORIZED).await;
    header.kid = Some("one".into());
    let wrong_key = jsonwebtoken::encode(&header, &claims(&f.issuer), &key).unwrap();
    read(&f.app, ME, &wrong_key, StatusCode::UNAUTHORIZED).await;
}

#[tokio::test]
async fn invalid_or_ambiguous_trust_configuration_fails_closed() {
    let f = Fixture::new().await;
    for (field, value) in [
        ("/providers/0/jwks_url", json!("http://issuer.example/keys")),
        (
            "/providers/0/jwks_url",
            json!("https://user:password@issuer.example/keys"),
        ),
        ("/providers/0/jwks_ttl_seconds", json!(0)),
        ("/providers/0/jwks_ttl_seconds", json!(3601)),
        ("/providers/0/algorithms", json!(["HS256"])),
        ("/providers/0/algorithms", json!([])),
        ("/providers/0/kind", json!("loopback")),
        ("/providers/0/claim_roles/0/role", json!("admin")),
        ("/providers/0/claim_roles/0/role", json!("owner")),
        ("/mappings/0/roles", json!(["owner"])),
        ("/mappings/0/roles", json!(["Approver"])),
        ("/mappings/0/provider", json!("missing")),
        ("/mappings/0/issuer", json!("different")),
        ("/mappings/0/account_id", json!("default")),
        ("/mappings/0/account_id", json!("")),
        ("/mappings/0/tenant_id", json!("")),
        ("/mappings/0/workspace_id", json!("")),
    ] {
        let mut config = policy(&f.issuer);
        *config.pointer_mut(field).unwrap() = value;
        assert!(
            Policy::parse(config.to_string().as_bytes()).is_err(),
            "{field}"
        );
    }
    for key in ["providers", "mappings"] {
        let mut config = policy(&f.issuer);
        let duplicate = config[key][0].clone();
        config[key].as_array_mut().unwrap().push(duplicate);
        assert!(Policy::parse(config.to_string().as_bytes()).is_err());
    }
    let mut config = policy(&f.issuer);
    config["mappings"][0]["typo"] = json!(true);
    f.configure(&config);
    assert!(f.state.clone().with_identity_file(f.file.clone()).is_err());
    read(&f.app, ME, &f.jwt(), StatusCode::SERVICE_UNAVAILABLE).await;
    assert_eq!(f.issuer.requests(), 0);
}
