# connector-latency

Monitors WebSocket feed latency from Binance Futures and Hyperliquid. Exports metrics to Prometheus.

## Metrics

- `best_bid{token, connector}` - Best bid price
- `best_ask{token, connector}` - Best ask price
- `latency_ms{token, connector}` - Feed latency in milliseconds

## Configuration

Edit `config.toml`:

```toml
[[tokens]]
name = "BTC"
hyperliquid_key = "BTC"
binance_key = "btcusdt"
```

## Run

```bash
cargo run --release
```

Metrics available at `http://localhost:9090/metrics`

## Grafana

Configure Prometheus/Alloy to scrape `localhost:9090` and import the dashboard from `grafana/dashboards/`.
