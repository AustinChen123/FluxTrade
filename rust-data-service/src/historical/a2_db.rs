pub(super) async fn pool() -> anyhow::Result<sqlx::PgPool> {
    Ok(sqlx::PgPool::connect(&std::env::var("A2_TEST_PG_URL")?).await?)
}
