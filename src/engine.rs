use anyhow::Result;
use tokio::task::JoinSet;
use tokio_stream::StreamExt;

use crate::types::Collector;

pub struct Engine<E> {
    collectors: Vec<Box<dyn Collector<E>>>,
}

impl<E> Engine<E> {
    pub fn new() -> Self {
        Self { collectors: vec![] }
    }

    pub fn add_collector(&mut self, collector: Box<dyn Collector<E>>) {
        self.collectors.push(collector);
    }
}

impl<E> Default for Engine<E> {
    fn default() -> Self {
        Self::new()
    }
}

impl<E> Engine<E>
where
    E: Send + 'static,
{
    pub async fn run<F>(self, event_handler: F) -> Result<JoinSet<()>>
    where
        F: FnMut(E) + Send + 'static + Clone,
    {
        let mut set = JoinSet::new();

        for collector in self.collectors {
            let collector = std::sync::Arc::new(collector);
            let mut handler = event_handler.clone();

            set.spawn(async move {
                let mut delay = 1;
                loop {
                    match collector.get_event_stream().await {
                        Ok(mut stream) => {
                            delay = 1;
                            while let Some(event) = stream.next().await {
                                handler(event);
                            }
                        }
                        Err(_) => {}
                    }
                    tokio::time::sleep(tokio::time::Duration::from_secs(delay)).await;
                    delay = (delay * 2).min(30);
                }
            });
        }

        Ok(set)
    }
}