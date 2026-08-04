//! TTN v2 protobuf-MQTT gateway client.
//!
//! Protocol (as implemented by kersing/ttn-gateway-connector and spoken by
//! the The Things Stack Gateway Server MQTT frontend, e.g.
//! eu1.cloud.thethings.network:1881, and by gateway-connector-bridge):
//!
//! - MQTT 3.1.1; username = gateway ID, password = gateway key.
//! - LWT: `types.DisconnectMessage` on the global `disconnect` topic.
//! - On connect: subscribe `<id>/down`, publish `types.ConnectMessage` on
//!   the global `connect` topic.
//! - Uplinks: `router.UplinkMessage` on `<id>/up` (QoS 1).
//! - Status: `gateway.Status` on `<id>/status` (QoS 1).
//! - Downlinks: `router.DownlinkMessage` on `<id>/down`.

pub mod downlink;
pub mod proto;
pub mod status;
pub mod uplink;

use std::sync::Arc;
use std::time::Duration;

use anyhow::{anyhow, bail, Result};
use chirpstack_api::gw;
use log::{debug, error, info, warn};
use prost::Message;
use rumqttc::{AsyncClient, Event, LastWill, MqttOptions, Packet, QoS};
use tokio::sync::mpsc;

use crate::backend::Backend;
use crate::config::{self, Configuration};

struct State {
    gateway_id: String,
    gateway_key: String,
    downlink_enabled: bool,
    reconnect_interval_max: Duration,
    backend: Arc<dyn Backend + Sync + Send>,
}

pub async fn setup(
    conf: &Configuration,
    backend: Arc<dyn Backend + Sync + Send>,
    event_rx: mpsc::Receiver<gw::Event>,
) -> Result<()> {
    if conf.ttn.gateway_id.is_empty() {
        bail!("ttn.gateway_id must be configured");
    }
    if conf.ttn.gateway_key.is_empty() {
        bail!("ttn.gateway_key must be configured");
    }

    let (host, port) = parse_server(&conf.ttn.server)?;
    info!(
        "Setting up TTN MQTT client, server: {}:{}, gateway_id: {}",
        host, port, conf.ttn.gateway_id
    );

    let mut opts = MqttOptions::new(conf.ttn.gateway_id.clone(), host, port);
    opts.set_credentials(&conf.ttn.gateway_id, &conf.ttn.gateway_key);
    opts.set_keep_alive(conf.ttn.keep_alive_interval);
    opts.set_max_packet_size(256 * 1024, 256 * 1024);

    let will = proto::types::DisconnectMessage {
        id: conf.ttn.gateway_id.clone(),
        key: conf.ttn.gateway_key.clone(),
    };
    opts.set_last_will(LastWill::new(
        "disconnect",
        will.encode_to_vec(),
        QoS::AtLeastOnce,
        false,
    ));

    if conf.ttn.tls_enabled {
        setup_tls(&mut opts, conf)?;
    }

    let (client, eventloop) = AsyncClient::new(opts, 100);

    let state = Arc::new(State {
        gateway_id: conf.ttn.gateway_id.clone(),
        gateway_key: conf.ttn.gateway_key.clone(),
        downlink_enabled: conf.ttn.downlink_enabled,
        reconnect_interval_max: conf.ttn.reconnect_interval_max,
        backend,
    });

    tokio::spawn(publish_loop(
        client.clone(),
        event_rx,
        state.clone(),
        conf.gateway.clone(),
    ));
    tokio::spawn(mqtt_loop(client, eventloop, state));

    Ok(())
}

#[cfg(feature = "tls")]
fn setup_tls(opts: &mut MqttOptions, conf: &Configuration) -> Result<()> {
    use anyhow::Context;
    use rumqttc::{TlsConfiguration, Transport};

    let ca = if conf.ttn.ca_cert.is_empty() {
        // Use the webpki/OS roots via rustls-native-certs is not available
        // through the Simple config; require an explicit CA bundle.
        bail!("ttn.ca_cert must be configured when tls_enabled is set");
    } else {
        std::fs::read(&conf.ttn.ca_cert)
            .with_context(|| format!("read ca_cert: {}", conf.ttn.ca_cert))?
    };

    opts.set_transport(Transport::Tls(TlsConfiguration::Simple {
        ca,
        alpn: None,
        client_auth: None,
    }));
    Ok(())
}

#[cfg(not(feature = "tls"))]
fn setup_tls(_opts: &mut MqttOptions, _conf: &Configuration) -> Result<()> {
    bail!("tls_enabled is set, but this binary was built without the 'tls' feature");
}

fn parse_server(server: &str) -> Result<(String, u16)> {
    let server = server
        .trim()
        .trim_start_matches("tcp://")
        .trim_start_matches("mqtt://");
    match server.rsplit_once(':') {
        Some((host, port)) => Ok((
            host.to_string(),
            port.parse()
                .map_err(|_| anyhow!("invalid port in ttn.server: {}", server))?,
        )),
        None => Ok((server.to_string(), 1883)),
    }
}

/// Consumes backend events and publishes uplinks + status.
async fn publish_loop(
    client: AsyncClient,
    mut event_rx: mpsc::Receiver<gw::Event>,
    state: Arc<State>,
    gw_conf: config::Gateway,
) {
    let mut acc = status::StatusAccumulator::default();
    let topic_up = format!("{}/up", state.gateway_id);
    let topic_status = format!("{}/status", state.gateway_id);

    while let Some(event) = event_rx.recv().await {
        match event.event {
            Some(gw::event::Event::UplinkFrame(v)) => match uplink::uplink_frame_to_ttn(&v) {
                Ok(msg) => {
                    let uplink_id = v.rx_info.as_ref().map(|r| r.uplink_id).unwrap_or_default();
                    info!("Publishing uplink, uplink_id: {}", uplink_id);
                    if let Err(e) = client
                        .publish(&topic_up, QoS::AtLeastOnce, false, msg.encode_to_vec())
                        .await
                    {
                        error!("Publishing uplink error: {}", e);
                    }
                }
                Err(e) => {
                    warn!("Mapping uplink frame error: {}", e);
                }
            },
            Some(gw::event::Event::GatewayStats(v)) => {
                let status = acc.update_and_build(&v, &gw_conf);
                info!(
                    "Publishing status, rx_in: {}, rx_ok: {}, tx_in: {}, tx_ok: {}",
                    status.rx_in, status.rx_ok, status.tx_in, status.tx_ok
                );
                if let Err(e) = client
                    .publish(&topic_status, QoS::AtLeastOnce, false, status.encode_to_vec())
                    .await
                {
                    error!("Publishing status error: {}", e);
                }
            }
            _ => {}
        }
    }

    warn!("Event channel closed, terminating publish loop");
}

/// Drives the MQTT event loop: connection handshake, downlink dispatch,
/// reconnect with exponential backoff.
async fn mqtt_loop(client: AsyncClient, mut eventloop: rumqttc::EventLoop, state: Arc<State>) {
    let topic_down = format!("{}/down", state.gateway_id);
    let mut reconnect_interval = Duration::from_secs(1);

    loop {
        match eventloop.poll().await {
            Ok(Event::Incoming(Packet::ConnAck(ack))) => {
                if ack.code != rumqttc::ConnectReturnCode::Success {
                    error!("MQTT connection refused, code: {:?}", ack.code);
                    continue;
                }
                info!("Connected to TTN MQTT server");
                reconnect_interval = Duration::from_secs(1);

                if state.downlink_enabled {
                    if let Err(e) = client.subscribe(&topic_down, QoS::AtLeastOnce).await {
                        error!("Subscribing to downlink topic error: {}", e);
                    }
                }

                let connect_msg = proto::types::ConnectMessage {
                    id: state.gateway_id.clone(),
                    key: state.gateway_key.clone(),
                };
                if let Err(e) = client
                    .publish("connect", QoS::AtLeastOnce, false, connect_msg.encode_to_vec())
                    .await
                {
                    error!("Publishing connect message error: {}", e);
                }
            }
            Ok(Event::Incoming(Packet::Publish(p))) => {
                if p.topic == topic_down {
                    tokio::spawn(handle_downlink(state.clone(), p.payload.to_vec()));
                } else {
                    debug!("Ignoring message on unexpected topic: {}", p.topic);
                }
            }
            Ok(_) => {}
            Err(e) => {
                error!(
                    "MQTT error (reconnecting in {:?}): {}",
                    reconnect_interval, e
                );
                tokio::time::sleep(reconnect_interval).await;
                reconnect_interval =
                    std::cmp::min(reconnect_interval * 2, state.reconnect_interval_max);
            }
        }
    }
}

async fn handle_downlink(state: Arc<State>, payload: Vec<u8>) {
    let down = match proto::router::DownlinkMessage::decode(payload.as_slice()) {
        Ok(v) => v,
        Err(e) => {
            warn!("Decoding downlink message error: {}", e);
            return;
        }
    };

    let downlink_id: u32 = rand::random();
    let frame = match downlink::downlink_to_gw(&down, &state.backend.gateway_id(), downlink_id) {
        Ok(v) => v,
        Err(e) => {
            warn!("Mapping downlink message error (dropped): {}", e);
            return;
        }
    };

    // The TTN v2 protocol has no downlink ack channel; the (synchronous)
    // Concentratord TxAck is surfaced in the logs only.
    match state.backend.send_downlink_frame(frame).await {
        Ok(tx_ack) => {
            let ack_items: Vec<String> = tx_ack
                .items
                .iter()
                .map(|i| i.status().as_str_name().to_string())
                .collect();
            if tx_ack
                .items
                .iter()
                .any(|i| i.status() == gw::TxAckStatus::Ok)
            {
                info!(
                    "Downlink acknowledged, downlink_id: {}, items: {:?}",
                    downlink_id, ack_items
                );
            } else {
                warn!(
                    "Downlink not transmitted, downlink_id: {}, items: {:?}",
                    downlink_id, ack_items
                );
            }
        }
        Err(e) => {
            error!(
                "Sending downlink frame error, downlink_id: {}, error: {}",
                downlink_id, e
            );
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parse_server_forms() {
        assert_eq!(
            parse_server("eu1.cloud.thethings.network:1881").unwrap(),
            ("eu1.cloud.thethings.network".to_string(), 1881)
        );
        assert_eq!(
            parse_server("tcp://bridge.example.org:1884").unwrap(),
            ("bridge.example.org".to_string(), 1884)
        );
        assert_eq!(
            parse_server("bridge.example.org").unwrap(),
            ("bridge.example.org".to_string(), 1883)
        );
        assert!(parse_server("host:notaport").is_err());
    }
}
