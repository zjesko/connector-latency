use anyhow::Result;
use futures_util::StreamExt;
use metrics::{gauge, Gauge};
use quanta::Clock;
use serde::Deserialize;
use std::collections::HashMap;
use std::time::{SystemTime, UNIX_EPOCH};
use tokio::net::TcpStream;
use tokio_native_tls::TlsConnector;
use tokio_tungstenite::tungstenite::Message;

const HOST: &str = "fstream.binance.com";

pub struct BinanceCollector {
    symbols: Vec<String>,
}

impl BinanceCollector {
    pub fn new(symbols: Vec<String>) -> Self {
        Self { symbols }
    }

    pub async fn run(&self) -> Result<()> {
        let gauges: HashMap<String, (Gauge, Gauge, Gauge)> = self.symbols.iter().map(|s| {
            let s = s.to_uppercase();
            (s.clone(), (
                gauge!("best_bid", "token" => s.clone(), "connector" => "binance"),
                gauge!("best_ask", "token" => s.clone(), "connector" => "binance"),
                gauge!("latency_ms", "token" => s, "connector" => "binance"),
            ))
        }).collect();

        let clock = Clock::new();
        let base_ms = SystemTime::now().duration_since(UNIX_EPOCH).unwrap().as_millis() as i64;
        let base_instant = clock.now();

        let streams = self.symbols.iter().map(|s| format!("{}@bookTicker", s.to_lowercase())).collect::<Vec<_>>().join("/");

        let tcp = TcpStream::connect((HOST, 443)).await?;
        tcp.set_nodelay(true)?;
        let tls = TlsConnector::from(native_tls::TlsConnector::new()?).connect(HOST, tcp).await?;
        let (ws, _) = tokio_tungstenite::client_async(format!("wss://{}/stream?streams={}", HOST, streams), tls).await?;
        let (_, mut read) = ws.split();

        while let Some(Ok(Message::Text(text))) = read.next().await {
            let now_ms = base_ms + clock.now().duration_since(base_instant).as_millis() as i64;
            let mut bytes = text.into_bytes();
            let Ok(msg) = simd_json::from_slice::<TickerMsg>(&mut bytes) else { continue };
            let Some((bid_g, ask_g, lat_g)) = gauges.get(msg.data.s) else { continue };

            bid_g.set(msg.data.b.parse().unwrap_or(0.0));
            ask_g.set(msg.data.a.parse().unwrap_or(0.0));
            lat_g.set((now_ms - msg.data.time as i64).abs() as f64);
        }
        Ok(())
    }
}

#[derive(Deserialize)]
struct TickerMsg<'a> { #[serde(borrow)] data: Ticker<'a> }

#[derive(Deserialize)]
struct Ticker<'a> {
    #[serde(borrow)] s: &'a str,
    #[serde(borrow)] b: &'a str,
    #[serde(borrow)] a: &'a str,
    #[serde(rename = "T")] time: u64,
}
