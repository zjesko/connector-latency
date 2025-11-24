use anyhow::Result;
use futures_util::StreamExt;
use metrics::gauge;
use serde::Deserialize;
use tokio_tungstenite::{connect_async, tungstenite::Message};

const BINANCE_WS_URL: &str = "wss://fstream.binance.com/stream";

pub struct BinanceCollector {
    symbols: Vec<String>,
}

impl BinanceCollector {
    pub fn new(symbols: Vec<String>) -> Self {
        Self { symbols }
    }

    pub async fn run(&self) -> Result<()> {
        let streams: Vec<String> = self.symbols.iter()
            .map(|s| format!("{}@bookTicker", s.to_lowercase()))
            .collect();

        let url = format!("{}?streams={}", BINANCE_WS_URL, streams.join("/"));
        println!("Connecting to Binance: {}", url);
        let (ws_stream, _) = connect_async(&url).await?;
        let (_, mut read) = ws_stream.split();
        println!("Connected to Binance!");

        let mut msg_count = 0;
        while let Some(Ok(Message::Text(text))) = read.next().await {
            msg_count += 1;
            if msg_count <= 3 {
                println!("Binance message #{}: {}", msg_count, &text[..text.len().min(200)]);
            }
            match serde_json::from_str::<StreamWrapper>(&text) {
                Ok(wrapper) => {
                    let latency = (std::time::SystemTime::now()
                        .duration_since(std::time::UNIX_EPOCH)
                        .unwrap()
                        .as_millis() as i64 - wrapper.data.time as i64).abs() as f64;

                    let bid = wrapper.data.b.parse::<f64>().unwrap_or(0.0);
                    let ask = wrapper.data.a.parse::<f64>().unwrap_or(0.0);

                    gauge!("best_bid", "token" => wrapper.data.s.clone(), "connector" => "binance").set(bid);
                    gauge!("best_ask", "token" => wrapper.data.s.clone(), "connector" => "binance").set(ask);
                    gauge!("latency_ms", "token" => wrapper.data.s.clone(), "connector" => "binance").set(latency);

                    println!("BIN: {} {:.1}/{:.1} {:.1}ms", wrapper.data.s, bid, ask, latency);
                }
                Err(e) => {
                    println!("Failed to parse Binance message: {} - Error: {}", text, e);
                }
            }
        }
        Ok(())
    }
}

#[derive(Deserialize)]
struct StreamWrapper {
    data: BookTicker,
}

#[derive(Deserialize)]
struct BookTicker {
    s: String,
    b: String,
    a: String,
    #[serde(rename = "T")]
    time: u64,
}
