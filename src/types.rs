use anyhow::Result;
use async_trait::async_trait;
use std::pin::Pin;
use tokio_stream::Stream;

/// A stream of events from a collector
pub type CollectorStream<'a, E> = Pin<Box<dyn Stream<Item = E> + Send + 'a>>;

/// A collector is a data source that produces a stream of events
#[async_trait]
pub trait Collector<E>: Send + Sync {
    /// Get a stream of events from this collector
    async fn get_event_stream(&self) -> Result<CollectorStream<'_, E>>;
}
