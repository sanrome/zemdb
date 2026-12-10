use super::Barriers;
use axum::http::StatusCode;
use serde_json::json;

/// The status and the body of what the barrier answers to `asked`.
async fn arrive(barriers: &Barriers, asked: serde_json::Value) -> (StatusCode, String) {
    let response = barriers.arrive(asked.to_string().as_bytes()).await;
    let status = response.status();
    let body = axum::body::to_bytes(response.into_body(), usize::MAX).await;
    (status, String::from_utf8_lossy(&body.unwrap()).into_owned())
}

#[tokio::test]
async fn a_barrier_lets_through_once_all_came_and_says_who_came_first() {
    let barriers = Barriers::default();
    let first = json!({ "name": "b", "parties": 2, "wait_ms": 5000, "party": "x" });
    let second = json!({ "name": "b", "parties": 2, "wait_ms": 5000, "party": "y" });
    let (first, second) = tokio::join!(arrive(&barriers, first), async {
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
        arrive(&barriers, second).await
    });
    assert_eq!(first, (StatusCode::OK, r#"{"arrival":0}"#.to_string()));
    assert_eq!(second, (StatusCode::OK, r#"{"arrival":1}"#.to_string()));
}

#[tokio::test]
async fn past_its_wait_a_barrier_answers_504_and_not_408_which_a_browser_sends_again() {
    let barriers = Barriers::default();
    let alone = json!({ "name": "b", "parties": 2, "wait_ms": 20 });
    let said = "1 of 2 came to the barrier b in 20 ms".to_string();
    assert_eq!(
        arrive(&barriers, alone).await,
        (StatusCode::GATEWAY_TIMEOUT, said)
    );
}

#[tokio::test]
async fn a_party_that_comes_again_counts_once_with_its_arrival() {
    let barriers = Barriers::default();
    let once = json!({ "name": "b", "parties": 3, "wait_ms": 20, "party": "x" });
    arrive(&barriers, once.clone()).await;
    let again = arrive(&barriers, once).await;
    let said = "1 of 3 came to the barrier b in 20 ms".to_string();
    assert_eq!(again, (StatusCode::GATEWAY_TIMEOUT, said));

    // Once all came, the one that came again has the arrival of its first request.
    let (x, y, z) = (
        json!({ "name": "c", "parties": 2, "wait_ms": 5000, "party": "x" }),
        json!({ "name": "c", "parties": 2, "wait_ms": 5000, "party": "x" }),
        json!({ "name": "c", "parties": 2, "wait_ms": 5000, "party": "z" }),
    );
    let (x, y, z) = tokio::join!(arrive(&barriers, x), arrive(&barriers, y), async {
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
        arrive(&barriers, z).await
    });
    assert_eq!(x, (StatusCode::OK, r#"{"arrival":0}"#.to_string()));
    assert_eq!(y, (StatusCode::OK, r#"{"arrival":0}"#.to_string()));
    assert_eq!(z, (StatusCode::OK, r#"{"arrival":1}"#.to_string()));
}
