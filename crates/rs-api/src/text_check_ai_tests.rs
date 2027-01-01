//! #83: what is asked, and which answers count.

use super::*;
use serde_json::Value;
use wiremock::matchers::{header, method, path};
use wiremock::{Mock, MockServer, ResponseTemplate};

const TITLE: &str = "Modlitebny večer";
const DESCRIPTION: &str = "Boh nás pozíva k modlitbe.";

fn mistake(field: Field, wrong: &str, right: &str) -> Mistake {
    Mistake {
        field,
        wrong: wrong.into(),
        right: right.into(),
    }
}

/// The model's reply `content`, as OpenRouter wraps it.
fn reply(content: &str) -> ResponseTemplate {
    ResponseTemplate::new(200).set_body_json(json!({
        "choices": [{ "finish_reason": "stop", "message": { "content": content } }],
        "usage": { "cost": 0.0001 },
    }))
}

async fn asked(answer: ResponseTemplate) -> (Result<Vec<Mistake>, CheckError>, MockServer) {
    let server = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path("/chat/completions"))
        .and(header("authorization", "Bearer K"))
        .respond_with(answer)
        .expect(1)
        .mount(&server)
        .await;
    let found = Checker::new(server.uri())
        .check("K", TITLE, DESCRIPTION)
        .await;
    (found, server)
}

async fn problem_of(answer: ResponseTemplate) -> Problem {
    asked(answer).await.0.unwrap_err().problem
}

#[tokio::test]
async fn the_mistakes_of_the_answer_are_returned() {
    let both = json!({ "mistakes": [
        { "field": "title", "wrong": "Modlitebny", "right": "Modlitebný" },
        { "field": "description", "wrong": "pozíva", "right": "pozýva" },
    ]});
    let (found, server) = asked(reply(&both.to_string())).await;
    assert_eq!(
        found.unwrap(),
        [
            mistake(Field::Title, "Modlitebny", "Modlitebný"),
            mistake(Field::Description, "pozíva", "pozýva"),
        ]
    );

    let sent: Value = server.received_requests().await.unwrap()[0]
        .body_json()
        .unwrap();
    assert_eq!(sent["model"], MODEL);
    // OpenRouter's accounting shows the cost under this word (#495).
    assert_eq!(sent["user"], "title_check");
    assert_eq!(sent["provider"]["require_parameters"], true);
    assert_eq!(sent["response_format"]["json_schema"]["strict"], true);
    let text: Value =
        serde_json::from_str(sent["messages"][1]["content"].as_str().unwrap()).unwrap();
    assert_eq!(text, json!({ "title": TITLE, "description": DESCRIPTION }));
}

#[tokio::test]
async fn a_text_without_mistakes_is_a_result() {
    let (found, _server) = asked(reply(r#"{"mistakes":[]}"#)).await;
    assert_eq!(found.unwrap(), []);
}

#[test]
fn only_words_of_the_text_that_get_changed_are_mistakes() {
    let real = mistake(Field::Title, "Modlitebny", "Modlitebný");
    let all = vec![
        real.clone(),
        mistake(Field::Title, "Modlitebni", "Modlitebný"),
        // It stands in the other text.
        mistake(Field::Title, "pozíva", "pozýva"),
        mistake(Field::Description, "pozíva", "pozíva"),
        mistake(Field::Description, "", "."),
        mistake(Field::Description, " ", ", "),
    ];
    assert_eq!(kept(TITLE, DESCRIPTION, all), [real]);
}

#[tokio::test]
async fn a_refused_question_says_why() {
    let refused = |status| ResponseTemplate::new(status).set_body_string("no");
    assert_eq!(problem_of(refused(401)).await, Problem::Key);
    assert_eq!(problem_of(refused(402)).await, Problem::Credit);
    assert_eq!(problem_of(refused(429)).await, Problem::Service);
    assert_eq!(problem_of(refused(503)).await, Problem::Service);

    assert!(Problem::Key.is_final());
    assert!(Problem::Credit.is_final());
    assert!(!Problem::Service.is_final());
}

/// 403 is the key's limit, but also a refusal of this one text.
#[tokio::test]
async fn a_403_is_the_limit_only_when_it_names_one() {
    let refused = |metadata: Value| {
        let error = json!({ "error": { "code": 403, "message": "no", "metadata": metadata } });
        ResponseTemplate::new(403).set_body_json(error)
    };
    let limit = json!({ "limit_source": "openrouter_key_limit" });
    assert_eq!(problem_of(refused(limit)).await, Problem::Credit);
    let flagged = json!({ "reasons": ["violence"], "flagged_input": "..." });
    assert_eq!(problem_of(refused(flagged)).await, Problem::Service);
    let page = ResponseTemplate::new(403).set_body_string("<html>");
    assert_eq!(problem_of(page).await, Problem::Service);
}

#[tokio::test]
async fn an_answer_that_cannot_be_read_is_no_clean_text() {
    let error = ResponseTemplate::new(200).set_body_json(json!({ "error": { "message": "down" } }));
    assert_eq!(problem_of(error).await, Problem::Service);
    let empty = ResponseTemplate::new(200).set_body_json(json!({ "choices": [] }));
    assert_eq!(problem_of(empty).await, Problem::Service);
    // Cut off, and refused by the model.
    assert_eq!(
        problem_of(reply(r#"{"mistakes":["#)).await,
        Problem::Service
    );
    let nothing = json!({ "choices": [{ "finish_reason": "content_filter", "message": { "content": null } }] });
    let nothing = ResponseTemplate::new(200).set_body_json(nothing);
    assert_eq!(problem_of(nothing).await, Problem::Service);
    assert_eq!(
        problem_of(ResponseTemplate::new(200)).await,
        Problem::Service
    );
}

#[tokio::test]
async fn no_answer_at_all_is_a_problem_of_the_service() {
    let checker = Checker::new("http://127.0.0.1:1");
    let e = checker.check("K", TITLE, DESCRIPTION).await.unwrap_err();
    assert_eq!(e.problem, Problem::Service);
}
