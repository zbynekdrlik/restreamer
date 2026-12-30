use super::*;
use crate::db::{create_memory_pool, run_migrations};
use crate::text_check::Field;
use chrono::TimeDelta;

async fn pool() -> SqlitePool {
    let pool = create_memory_pool().await.unwrap();
    run_migrations(&pool).await.unwrap();
    pool
}

fn mistake(wrong: &str, right: &str) -> Mistake {
    Mistake {
        field: Field::Description,
        wrong: wrong.into(),
        right: right.into(),
    }
}

#[tokio::test]
async fn a_text_never_checked_differs_from_one_without_mistakes() {
    let pool = pool().await;
    assert_eq!(get_text_check(&pool, "a").await.unwrap(), None);

    put_text_check(&pool, "a", &[], Utc::now()).await.unwrap();
    assert_eq!(get_text_check(&pool, "a").await.unwrap(), Some(vec![]));

    let found = vec![mistake("nedelnej", "nedeľnej")];
    put_text_check(&pool, "a", &found, Utc::now())
        .await
        .unwrap();
    assert_eq!(get_text_check(&pool, "a").await.unwrap(), Some(found));
    assert_eq!(get_text_check(&pool, "b").await.unwrap(), None);
}

#[tokio::test]
async fn a_result_that_cannot_be_read_is_checked_again() {
    let pool = pool().await;
    sqlx::query("INSERT INTO text_checks (text_hash, mistakes, checked_ms) VALUES ('a', '{', 0)")
        .execute(&pool)
        .await
        .unwrap();
    assert_eq!(get_text_check(&pool, "a").await.unwrap(), None);
}

#[tokio::test]
async fn old_results_are_deleted_and_newer_ones_stay() {
    let pool = pool().await;
    let now = Utc::now();
    put_text_check(&pool, "old", &[], now - TimeDelta::days(3))
        .await
        .unwrap();
    put_text_check(&pool, "new", &[], now).await.unwrap();

    let before = now - TimeDelta::days(2);
    assert_eq!(prune_text_checks(&pool, before).await.unwrap(), 1);
    assert_eq!(get_text_check(&pool, "old").await.unwrap(), None);
    assert_eq!(get_text_check(&pool, "new").await.unwrap(), Some(vec![]));
}

#[tokio::test]
async fn a_word_put_aside_is_no_mistake_in_any_case() {
    let pool = pool().await;
    let all = vec![mistake("PRAMEŇ", "Prameň"), mistake("pozíva", "pozýva")];
    assert_eq!(without_ignored(&pool, all.clone()).await.unwrap(), all);

    // Twice: a second click on another page is no error.
    ignore_in_text_check(&pool, "Prameň").await.unwrap();
    ignore_in_text_check(&pool, "Prameň").await.unwrap();
    assert_eq!(
        without_ignored(&pool, all).await.unwrap(),
        vec![mistake("pozíva", "pozýva")]
    );
}
