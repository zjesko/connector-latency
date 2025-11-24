use metrics::gauge;

pub fn record_best_bid(token: &str, connector: &str, price: f64) {
    gauge!("best_bid", "token" => token.to_string(), "connector" => connector.to_string()).set(price);
}

pub fn record_best_ask(token: &str, connector: &str, price: f64) {
    gauge!("best_ask", "token" => token.to_string(), "connector" => connector.to_string()).set(price);
}

pub fn record_latency(token: &str, connector: &str, latency_ms: f64) {
    gauge!("latency_ms", "token" => token.to_string(), "connector" => connector.to_string()).set(latency_ms);
}
