use anyhow::Result;
use serde::Deserialize;
use std::fs;

#[derive(Debug, Clone, Deserialize)]
pub struct TokenConfig {
    pub name: String,
    pub hyperliquid_key: String,
    pub binance_key: String,
}

#[derive(Debug, Clone, Deserialize)]
pub struct Config {
    pub tokens: Vec<TokenConfig>,
}

impl Config {
    pub fn load(path: &str) -> Result<Self> {
        let content = fs::read_to_string(path)?;
        let config: Config = toml::from_str(&content)?;
        Ok(config)
    }
}
