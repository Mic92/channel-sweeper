//! The one allowed abstraction: pluggable narinfo fetching (PLAN.md §4.3).

use anyhow::{bail, Result};
use bytes::Bytes;
use reqwest::{Client, StatusCode};
use std::time::Duration;
use tokio::time::sleep;
use tracing::debug;

#[async_trait::async_trait]
pub trait NarinfoFetch: Send + Sync {
    /// Ok(None) = definitive 404, negative-cache it.
    async fn fetch(&self, hash: &str) -> Result<Option<Bytes>>;
}

pub struct HttpFetch {
    client: Client,
    base: String,
}

impl HttpFetch {
    pub fn new(base: &str) -> Result<Self> {
        Ok(HttpFetch {
            client: Client::builder()
                .pool_max_idle_per_host(1024)
                .timeout(Duration::from_secs(30))
                .build()?,
            base: base.trim_end_matches('/').to_string(),
        })
    }
}

#[async_trait::async_trait]
impl NarinfoFetch for HttpFetch {
    async fn fetch(&self, hash: &str) -> Result<Option<Bytes>> {
        let url = format!("{}/{hash}.narinfo", self.base);
        let mut delay = Duration::from_millis(250);
        for attempt in 0.. {
            let res = self.client.get(&url).send().await;
            match res {
                Ok(r) if r.status() == StatusCode::NOT_FOUND => return Ok(None),
                Ok(r) if r.status().is_success() => match r.bytes().await {
                    Ok(b) => return Ok(Some(b)),
                    Err(e) if attempt < 5 => debug!("{url}: body read failed: {e}"),
                    Err(e) => bail!("{url}: {e}"),
                },
                Ok(r) if r.status().is_server_error() && attempt < 5 => {
                    debug!("{url}: {}", r.status())
                }
                Ok(r) => bail!("{url}: unexpected status {}", r.status()),
                Err(e) if attempt < 5 => debug!("{url}: {e}"),
                Err(e) => bail!("{url}: {e}"),
            }
            sleep(delay).await;
            delay *= 2;
        }
        unreachable!()
    }
}
