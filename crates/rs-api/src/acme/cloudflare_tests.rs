//! Tests of `cloudflare.rs` (#448, from fohmixer) against the local
//! double of the Cloudflare API.

use super::*;

fn token(text: &str) -> CfToken {
    CfToken::new(text)
}

#[test]
fn a_name_belongs_to_one_of_its_parent_zones() {
    assert_eq!(
        zone_candidates("_acme-challenge.foh.example.org"),
        vec![
            "_acme-challenge.foh.example.org",
            "foh.example.org",
            "example.org"
        ]
    );
    assert_eq!(zone_candidates("example.org"), vec!["example.org"]);
    assert!(zone_candidates("org").is_empty());
    assert!(zone_candidates("").is_empty());
}

#[tokio::test]
async fn the_zone_the_records_and_their_removal() {
    let secret = "k".repeat(24);
    let (base, api) = double::start(&secret, &[("example.org", "zone-1")]).await;
    let http = reqwest::Client::new();
    let tok = token(&secret);
    let dns = Dns::new(&http, &base, &tok);
    assert_eq!(dns.zone_id("foh.example.org").await.unwrap(), "zone-1");
    let fqdn = "_acme-challenge.foh.example.org";
    assert!(dns.txt_records("zone-1", fqdn).await.unwrap().is_empty());
    let first = dns.add_txt("zone-1", fqdn, "value-1").await.unwrap();
    let second = dns.add_txt("zone-1", fqdn, "value-2").await.unwrap();
    assert_ne!(first, second);
    assert_eq!(
        dns.txt_records("zone-1", fqdn).await.unwrap(),
        vec![first.clone(), second.clone()]
    );
    // A record another client made at the same name is not ours.
    api.lock().unwrap().records.insert(
        "foreign".into(),
        (fqdn.into(), "other".into(), "certbot".into()),
    );
    assert_eq!(
        dns.txt_records("zone-1", fqdn).await.unwrap(),
        vec![first.clone(), second.clone()]
    );
    assert!(
        dns.txt_records("zone-1", "other.example.org")
            .await
            .unwrap()
            .is_empty()
    );
    dns.delete("zone-1", &first).await.unwrap();
    assert_eq!(dns.txt_records("zone-1", fqdn).await.unwrap(), vec![second]);
    let error = dns.delete("zone-1", &first).await.unwrap_err();
    assert_eq!(
        error,
        format!("Cloudflare DELETE /zones/zone-1/dns_records/{first}: HTTP 404: Record not found")
    );
    let calls = api.lock().unwrap().calls.clone();
    assert_eq!(calls[0], "GET /zones?name=foh.example.org");
    assert_eq!(calls[1], "GET /zones?name=example.org");
}

#[tokio::test]
async fn api_errors_name_the_call_and_cloudflares_message() {
    let secret = "k".repeat(24);
    let (base, api) = double::start(&secret, &[("example.org", "zone-1")]).await;
    let http = reqwest::Client::new();
    let wrong = token(&"w".repeat(24));
    let error = Dns::new(&http, &base, &wrong)
        .zone_id("foh.example.org")
        .await
        .unwrap_err();
    assert_eq!(
        error,
        "Cloudflare GET /zones?name=foh.example.org: HTTP 403: Authentication error"
    );
    assert!(!error.contains(&"w".repeat(24)), "never the token");
    let tok = token(&secret);
    let dns = Dns::new(&http, &base, &tok);
    let error = dns.zone_id("foh.other.org").await.unwrap_err();
    assert!(
        error.starts_with("no Cloudflare zone for foh.other.org"),
        "{error}"
    );
    api.lock().unwrap().fail = Some((500, "Internal error".into()));
    assert_eq!(
        dns.add_txt("zone-1", "x.example.org", "v")
            .await
            .unwrap_err(),
        "Cloudflare POST /zones/zone-1/dns_records: HTTP 500: Internal error"
    );
    // Nothing answers: the call and the transport error.
    let gone = Dns::new(&http, "http://127.0.0.1:1/client/v4", &tok);
    let error = gone.zone_id("foh.example.org").await.unwrap_err();
    assert!(
        error.starts_with("Cloudflare GET /zones?name=foh.example.org: error sending request"),
        "{error}"
    );
    assert!(!error.contains(&"k".repeat(24)), "never the token: {error}");
}

#[tokio::test]
async fn a_success_needs_a_2xx_status_and_success_true() {
    use axum::routing::get;
    let app = axum::Router::new()
        .route(
            "/ok-false",
            get(|| async { axum::Json(json!({"success": false, "errors": [], "result": 1})) }),
        )
        .route(
            "/created",
            get(|| async {
                (
                    axum::http::StatusCode::CREATED,
                    axum::Json(json!({"success": true, "result": {"id": "r9"}})),
                )
            }),
        )
        .route(
            "/redirect",
            get(|| async {
                (
                    axum::http::StatusCode::MULTIPLE_CHOICES,
                    axum::Json(json!({"success": true, "result": 1})),
                )
            }),
        )
        .route(
            "/plain",
            get(|| async { (axum::http::StatusCode::BAD_GATEWAY, "gateway down") }),
        );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    let base = format!("http://{addr}");
    let http = reqwest::Client::new();
    let tok = token(&"k".repeat(24));
    let dns = Dns::new(&http, &base, &tok);
    let error = dns.call(Method::GET, "/ok-false", None).await.unwrap_err();
    assert!(
        error.starts_with("Cloudflare GET /ok-false: HTTP 200: {"),
        "{error}"
    );
    assert!(error.contains("\"success\":false"), "{error}");
    assert_eq!(
        dns.call(Method::GET, "/created", None).await.unwrap(),
        json!({"id": "r9"})
    );
    assert!(dns.call(Method::GET, "/redirect", None).await.is_err());
    assert_eq!(
        dns.call(Method::GET, "/plain", None).await.unwrap_err(),
        "Cloudflare GET /plain: HTTP 502: gateway down"
    );
}

#[tokio::test]
async fn a_created_record_without_an_id_is_an_error() {
    use axum::routing::post;
    let app = axum::Router::new().route(
        "/zones/z/dns_records",
        post(|| async { axum::Json(json!({"success": true, "result": {}})) }),
    );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    let http = reqwest::Client::new();
    let tok = token(&"k".repeat(24));
    let base = format!("http://{addr}");
    let error = Dns::new(&http, &base, &tok)
        .add_txt("z", "x.example.org", "v")
        .await
        .unwrap_err();
    assert_eq!(error, "Cloudflare created a TXT record without an id: {}");
}

#[test]
fn the_token_comes_from_its_file_and_never_shows() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("acme-cloudflare-token");
    let missing = CfToken::load(&path).unwrap_err();
    assert!(
        missing.starts_with("reading the Cloudflare token file"),
        "{missing}"
    );
    std::fs::write(&path, "  the-token-value\n").unwrap();
    let token = CfToken::load(&path).unwrap();
    assert_eq!(token.0, "the-token-value");
    assert_eq!(format!("{token:?}"), "CfToken(***)");
    for bad in ["", "\n", "two words\n"] {
        std::fs::write(&path, bad).unwrap();
        let error = CfToken::load(&path).unwrap_err();
        assert!(error.ends_with("does not hold one token"), "{error}");
        assert!(!error.contains("words"), "never the content: {error}");
    }
}
