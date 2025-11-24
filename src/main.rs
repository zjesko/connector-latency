use anyhow::Result;
use metrics_exporter_prometheus::PrometheusBuilder;
use connector_latency::{collectors::{BinanceCollector, HyperliquidCollector}, config::Config};

#[tokio::main]
async fn main() -> Result<()> {
    PrometheusBuilder::new()
        .with_http_listener(std::net::SocketAddr::from(([0, 0, 0, 0], 9090)))
        .install()
        .expect("Failed to start Prometheus");

    let config = Config::load("config.toml")?;
    let hl_coins: Vec<String> = config.tokens.iter().map(|t| t.hyperliquid_key.clone()).collect();
    let bn_symbols: Vec<String> = config.tokens.iter().map(|t| t.binance_key.clone()).collect();

    tokio::spawn(async move {
        loop {
            if let Err(_) = HyperliquidCollector::new(hl_coins.clone()).run().await {
                tokio::time::sleep(tokio::time::Duration::from_secs(1)).await;
            }
        }
    });

    loop {
        if let Err(_) = BinanceCollector::new(bn_symbols.clone()).run().await {
            tokio::time::sleep(tokio::time::Duration::from_secs(1)).await;
        }
    }
}
