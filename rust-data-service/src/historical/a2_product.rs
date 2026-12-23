use super::{a2_db, ensure_product_exists};

type Product = (String, String, String, String);

async fn create(exchange: &str, symbol: &str, id: &str) -> anyhow::Result<Vec<Product>> {
    let pool = a2_db::pool().await?;
    let count: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM product")
        .fetch_one(&pool)
        .await?;
    assert_eq!(count, 0);
    ensure_product_exists(&pool, exchange, symbol, id).await?;
    Ok(
        sqlx::query_as("SELECT id, exchange_id, base_asset, quote_asset FROM product")
            .fetch_all(&pool)
            .await?,
    )
}

#[tokio::test]
#[ignore = "AUDIT-D-14 repro: Backpack base retains underscore"]
async fn backpack_btc_usdc_perp() -> anyhow::Result<()> {
    let rows = create("backpack", "BTC_USDC", "BACKPACK:BTC_USDC-PERP").await?;
    assert_eq!(
        rows,
        [(
            "BACKPACK:BTC_USDC-PERP".into(),
            "BACKPACK".into(),
            "BTC".into(),
            "USDC".into(),
        )],
        "D-14 Backpack product"
    );
    Ok(())
}

#[tokio::test]
async fn binance_btcusdt_perp() -> anyhow::Result<()> {
    let rows = create("binance", "BTCUSDT", "BINANCE:BTCUSDT-PERP").await?;
    assert_eq!(
        rows,
        [(
            "BINANCE:BTCUSDT-PERP".into(),
            "BINANCE".into(),
            "BTC".into(),
            "USDT".into(),
        )],
        "D-14 Binance product"
    );
    Ok(())
}
