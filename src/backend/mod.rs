use anyhow::{anyhow, Result};
use chirpstack_api::gw;
use tokio::sync::mpsc;

use crate::config::Configuration;

#[cfg(feature = "concentratord")]
pub mod concentratord;

/// Sets up the configured backend and returns it.
///
/// Events (uplink frames, gateway stats) are pushed into `event_tx`.
#[cfg_attr(not(feature = "concentratord"), allow(unused_variables))]
pub async fn setup(
    conf: &Configuration,
    event_tx: mpsc::Sender<gw::Event>,
) -> Result<std::sync::Arc<dyn Backend + Sync + Send>> {
    match conf.backend.enabled.as_str() {
        #[cfg(feature = "concentratord")]
        "concentratord" => {
            let b = concentratord::Backend::setup(conf, event_tx).await?;
            Ok(std::sync::Arc::new(b))
        }
        _ => Err(anyhow!("Unsupported backend: {}", conf.backend.enabled)),
    }
}

#[async_trait::async_trait]
pub trait Backend {
    /// Returns the gateway ID (16 hex characters) reported by the backend.
    fn gateway_id(&self) -> String;

    /// Sends the downlink frame and returns the (synchronous) TX
    /// acknowledgement.
    async fn send_downlink_frame(&self, pl: gw::DownlinkFrame) -> Result<gw::DownlinkTxAck>;
}
