use anyhow::Result;
use futures_util::{SinkExt, StreamExt};
use metrics::gauge;
use serde::Deserialize;
use tokio_tungstenite::{connect_async, tungstenite::Message};

const HYPERLIQUID_WS_URL: &str = "wss://api.hyperliquid.xyz/ws";

pub struct HyperliquidCollector {
    coins: Vec<String>,
}

impl HyperliquidCollector {
    pub fn new(coins: Vec<String>) -> Self {
        Self { coins }
    }

    pub async fn run(&self) -> Result<()> {
        let (ws_stream, _) = connect_async(HYPERLIQUID_WS_URL).await?;
        let (mut write, mut read) = ws_stream.split();

        for coin in &self.coins {
            write.send(Message::Text(
                format!(r#"{{"method":"subscribe","subscription":{{"type":"bbo","coin":"{}"}}}}"#, coin)
            )).await?;
        }

        while let Some(Ok(Message::Text(text))) = read.next().await {
            if let Ok(data) = serde_json::from_str::<BboData>(&text) {
                let latency = (std::time::SystemTime::now()
                    .duration_since(std::time::UNIX_EPOCH)
                    .unwrap()
                    .as_millis() as i64 - data.data.time as i64).abs() as f64;

                let bid = data.data.bbo[0].as_ref().and_then(|l| l.px.parse::<f64>().ok()).unwrap_or(0.0);
                let ask = data.data.bbo[1].as_ref().and_then(|l| l.px.parse::<f64>().ok()).unwrap_or(0.0);

                gauge!("best_bid", "token" => data.data.coin.clone(), "connector" => "hyperliquid").set(bid);
                gauge!("best_ask", "token" => data.data.coin.clone(), "connector" => "hyperliquid").set(ask);
                gauge!("latency_ms", "token" => data.data.coin.clone(), "connector" => "hyperliquid").set(latency);

                println!("HYP: {} {:.1}/{:.1} {:.1}ms", data.data.coin, bid, ask, latency);
            }
        }
        Ok(())
    }
}

#[derive(Deserialize)]
struct BboData {
    data: WsBbo,
}

#[derive(Deserialize)]
struct WsBbo {
    coin: String,
    time: u64,
    bbo: [Option<WsLevel>; 2],
}

#[derive(Deserialize)]
struct WsLevel {
    px: String,
}