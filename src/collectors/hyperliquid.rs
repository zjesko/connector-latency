use anyhow::Result;
use futures_util::{SinkExt, StreamExt};
use metrics::{gauge, Gauge};
use quanta::Clock;
use serde::Deserialize;
use std::collections::HashMap;
use std::time::{SystemTime, UNIX_EPOCH};
use tokio::net::TcpStream;
use tokio_native_tls::TlsConnector;
use tokio_tungstenite::tungstenite::Message;

const HOST: &str = "api.hyperliquid.xyz";

pub struct HyperliquidCollector {
    coins: Vec<String>,
}

impl HyperliquidCollector {
    pub fn new(coins: Vec<String>) -> Self {
        Self { coins }
    }

    pub async fn run(&self) -> Result<()> {
        let gauges: HashMap<String, (Gauge, Gauge, Gauge)> = self.coins.iter().map(|c| {
            (c.clone(), (
                gauge!("best_bid", "token" => c.clone(), "connector" => "hyperliquid"),
                gauge!("best_ask", "token" => c.clone(), "connector" => "hyperliquid"),
                gauge!("latency_ms", "token" => c.clone(), "connector" => "hyperliquid"),
            ))
        }).collect();

        let clock = Clock::new();
        let base_ms = SystemTime::now().duration_since(UNIX_EPOCH).unwrap().as_millis() as i64;
        let base_instant = clock.now();

        let tcp = TcpStream::connect((HOST, 443)).await?;
        tcp.set_nodelay(true)?;
        let tls = TlsConnector::from(native_tls::TlsConnector::new()?).connect(HOST, tcp).await?;
        let (ws, _) = tokio_tungstenite::client_async(format!("wss://{}/ws", HOST), tls).await?;
        let (mut write, mut read) = ws.split();

        for coin in &self.coins {
            write.send(Message::Text(format!(
                r#"{{"method":"subscribe","subscription":{{"type":"bbo","coin":"{}"}}}}"#, coin
            ))).await?;
        }

        while let Some(Ok(Message::Text(text))) = read.next().await {
            let now_ms = base_ms + clock.now().duration_since(base_instant).as_millis() as i64;
            let mut bytes = text.into_bytes();
            let Ok(msg) = simd_json::from_slice::<BboMsg>(&mut bytes) else { continue };
            let Some((bid_g, ask_g, lat_g)) = gauges.get(msg.data.coin) else { continue };

            let bid = msg.data.bbo[0].as_ref().and_then(|l| l.px.parse().ok()).unwrap_or(0.0);
            let ask = msg.data.bbo[1].as_ref().and_then(|l| l.px.parse().ok()).unwrap_or(0.0);

            bid_g.set(bid);
            ask_g.set(ask);
            lat_g.set((now_ms - msg.data.time as i64).abs() as f64);
        }
        Ok(())
    }
}

#[derive(Deserialize)]
struct BboMsg<'a> { #[serde(borrow)] data: Bbo<'a> }

#[derive(Deserialize)]
struct Bbo<'a> {
    #[serde(borrow)] coin: &'a str,
    time: u64,
    #[serde(borrow)] bbo: [Option<Level<'a>>; 2],
}

#[derive(Deserialize)]
struct Level<'a> { #[serde(borrow)] px: &'a str }
