//! ChirpStack Concentratord backend (ZeroMQ).
//!
//! Adapted from chirpstack-mqtt-forwarder's concentratord backend, with two
//! structural changes:
//!
//! - The REQ (command) socket lives on a dedicated OS thread; commands are
//!   submitted through a channel with a oneshot reply. This keeps blocking
//!   `zmq::poll` calls off the async runtime.
//! - `GetGatewayId` is retried until Concentratord responds, so container
//!   start order does not matter.
//!
//! Wire protocol (identical to upstream): the SUB socket receives single-frame
//! prost-encoded `gw.Event` messages; the REQ socket exchanges one
//! prost-encoded `gw.Command` for one response frame whose type is implied by
//! the command. On any REQ error the socket is recreated, because a REQ
//! socket that missed its reply is stuck (strict send/recv lockstep).

use std::sync::mpsc as std_mpsc;
use std::time::Duration;

use anyhow::{anyhow, Result};
use chirpstack_api::gw;
use chirpstack_api::prost::Message;
use log::{debug, error, info, warn};
use tokio::sync::{mpsc, oneshot};

use crate::config::Configuration;

const COMMAND_TIMEOUT_MS: i64 = 100;

struct CommandRequest {
    cmd: gw::Command,
    resp_tx: oneshot::Sender<Result<Vec<u8>>>,
}

pub struct Backend {
    gateway_id: String,
    cmd_tx: std_mpsc::Sender<CommandRequest>,
}

impl Backend {
    pub async fn setup(
        conf: &Configuration,
        event_tx: mpsc::Sender<gw::Event>,
    ) -> Result<Backend> {
        info!("Setting up ChirpStack Concentratord backend");

        let zmq_ctx = zmq::Context::new();

        // Command thread (owns the REQ socket).
        let (cmd_tx, cmd_rx) = std_mpsc::channel::<CommandRequest>();
        std::thread::Builder::new().name("zmq-command".into()).spawn({
            let zmq_ctx = zmq_ctx.clone();
            let cmd_url = conf.backend.concentratord.command_url.clone();
            move || command_loop(zmq_ctx, cmd_url, cmd_rx)
        })?;

        // Read the gateway ID, retrying until Concentratord is up.
        info!("Reading gateway id");
        let gateway_id = loop {
            match get_gateway_id(&cmd_tx).await {
                Ok(v) => break v,
                Err(e) => {
                    warn!("Could not read gateway id (retry in 1s), error: {}", e);
                    tokio::time::sleep(Duration::from_secs(1)).await;
                }
            }
        };
        info!("Received gateway id, gateway_id: {}", gateway_id);

        // Event thread (owns the SUB socket).
        std::thread::Builder::new().name("zmq-event".into()).spawn({
            let zmq_ctx = zmq_ctx.clone();
            let event_url = conf.backend.concentratord.event_url.clone();
            let forward_crc_ok = conf.backend.filters.forward_crc_ok;
            let forward_crc_invalid = conf.backend.filters.forward_crc_invalid;
            let forward_crc_missing = conf.backend.filters.forward_crc_missing;
            let filters = lrwn_filters::Filters {
                dev_addr_prefixes: conf.backend.filters.dev_addr_prefixes.clone(),
                join_eui_prefixes: conf.backend.filters.join_eui_prefixes.clone(),
                lorawan_only: conf.backend.filters.lorawan_only,
            };
            move || {
                event_loop(
                    zmq_ctx,
                    event_url,
                    event_tx,
                    filters,
                    forward_crc_ok,
                    forward_crc_invalid,
                    forward_crc_missing,
                )
            }
        })?;

        Ok(Backend { gateway_id, cmd_tx })
    }

    async fn send_command(&self, cmd: gw::Command) -> Result<Vec<u8>> {
        let (resp_tx, resp_rx) = oneshot::channel();
        self.cmd_tx
            .send(CommandRequest { cmd, resp_tx })
            .map_err(|_| anyhow!("Command thread has terminated"))?;
        resp_rx
            .await
            .map_err(|_| anyhow!("Command thread dropped the response"))?
    }
}

#[async_trait::async_trait]
impl super::Backend for Backend {
    fn gateway_id(&self) -> String {
        self.gateway_id.clone()
    }

    async fn send_downlink_frame(&self, pl: gw::DownlinkFrame) -> Result<gw::DownlinkTxAck> {
        info!("Sending downlink frame, downlink_id: {}", pl.downlink_id);

        let cmd = gw::Command {
            command: Some(gw::command::Command::SendDownlinkFrame(pl)),
        };
        let resp_b = self.send_command(cmd).await?;
        let tx_ack = gw::DownlinkTxAck::decode(resp_b.as_slice())?;
        Ok(tx_ack)
    }
}

async fn get_gateway_id(cmd_tx: &std_mpsc::Sender<CommandRequest>) -> Result<String> {
    let (resp_tx, resp_rx) = oneshot::channel();
    let cmd = gw::Command {
        command: Some(gw::command::Command::GetGatewayId(
            gw::GetGatewayIdRequest {},
        )),
    };
    cmd_tx
        .send(CommandRequest { cmd, resp_tx })
        .map_err(|_| anyhow!("Command thread has terminated"))?;
    let resp_b = resp_rx
        .await
        .map_err(|_| anyhow!("Command thread dropped the response"))??;
    let resp = gw::GetGatewayIdResponse::decode(resp_b.as_slice())?;
    if resp.gateway_id.len() != 16 {
        return Err(anyhow!(
            "Invalid Gateway ID length, gateway_id: {}",
            resp.gateway_id
        ));
    }
    // An all-zero ID means the backend (e.g. the chirpstack-gateway-mesh
    // proxy) does not know its gateway ID yet: treat as not-yet-available so
    // the caller's retry loop keeps polling instead of adopting it forever.
    if resp.gateway_id == "0000000000000000" {
        return Err(anyhow!(
            "Gateway ID is all-zero (backend does not know its ID yet)"
        ));
    }
    Ok(resp.gateway_id)
}

fn connect_cmd_sock(zmq_ctx: &zmq::Context, cmd_url: &str) -> Result<zmq::Socket> {
    info!(
        "Connecting to Concentratord command API, command_url: {}",
        cmd_url
    );
    let sock = zmq_ctx.socket(zmq::REQ)?;
    sock.connect(cmd_url)?;
    Ok(sock)
}

fn command_loop(
    zmq_ctx: zmq::Context,
    cmd_url: String,
    cmd_rx: std_mpsc::Receiver<CommandRequest>,
) {
    let mut cmd_sock = loop {
        match connect_cmd_sock(&zmq_ctx, &cmd_url) {
            Ok(v) => break v,
            Err(e) => {
                error!("Connecting to Concentratord command API error: {}", e);
                std::thread::sleep(Duration::from_secs(1));
            }
        }
    };

    while let Ok(req) = cmd_rx.recv() {
        let res = || -> Result<Vec<u8>> {
            cmd_sock.send(req.cmd.encode_to_vec(), 0)?;

            // Poll so that we can timeout.
            let mut items = [cmd_sock.as_poll_item(zmq::POLLIN)];
            zmq::poll(&mut items, COMMAND_TIMEOUT_MS)?;
            if !items[0].is_readable() {
                return Err(anyhow!("Could not read command response within timeout"));
            }

            Ok(cmd_sock.recv_bytes(0)?)
        }();

        if res.is_err() {
            // The REQ socket may be in a 'dirty' state (e.g. we did not read
            // the full response); recreate it.
            loop {
                match connect_cmd_sock(&zmq_ctx, &cmd_url) {
                    Ok(v) => {
                        cmd_sock = v;
                        break;
                    }
                    Err(e) => {
                        error!(
                            "Re-connecting to Concentratord command API error, error: {}",
                            e
                        );
                        std::thread::sleep(Duration::from_secs(1));
                    }
                }
            }
        }

        // Receiver may have gone away (e.g. timeout on the caller side).
        let _ = req.resp_tx.send(res);
    }

    warn!("Command channel closed, terminating command loop");
}

#[allow(clippy::too_many_arguments)]
fn event_loop(
    zmq_ctx: zmq::Context,
    event_url: String,
    event_tx: mpsc::Sender<gw::Event>,
    filters: lrwn_filters::Filters,
    forward_crc_ok: bool,
    forward_crc_invalid: bool,
    forward_crc_missing: bool,
) {
    let event_sock = loop {
        let res = || -> Result<zmq::Socket> {
            info!(
                "Connecting to Concentratord event API, event_url: {}",
                event_url
            );
            let sock = zmq_ctx.socket(zmq::SUB)?;
            sock.connect(&event_url)?;
            sock.set_subscribe("".as_bytes())?;
            Ok(sock)
        }();
        match res {
            Ok(v) => break v,
            Err(e) => {
                error!("Connecting to Concentratord event API error: {}", e);
                std::thread::sleep(Duration::from_secs(1));
            }
        }
    };

    loop {
        let event = || -> Result<gw::Event> {
            let msg = event_sock.recv_bytes(0)?;
            Ok(gw::Event::decode(msg.as_slice())?)
        }();

        let event = match event {
            Ok(v) => v,
            Err(e) => {
                error!("Error reading event, error: {}", e);
                continue;
            }
        };

        // Filter uplinks before forwarding.
        if let Some(gw::event::Event::UplinkFrame(v)) = &event.event {
            let uplink_id = v.rx_info.as_ref().map(|v| v.uplink_id).unwrap_or_default();

            if let Some(rx_info) = &v.rx_info {
                let crc_forward = (rx_info.crc_status() == gw::CrcStatus::CrcOk
                    && forward_crc_ok)
                    || (rx_info.crc_status() == gw::CrcStatus::BadCrc && forward_crc_invalid)
                    || (rx_info.crc_status() == gw::CrcStatus::NoCrc && forward_crc_missing);
                if !crc_forward {
                    debug!(
                        "Ignoring uplink frame because of forward_crc_ flags, uplink_id: {}",
                        uplink_id
                    );
                    continue;
                }
            }

            if !lrwn_filters::matches(&v.phy_payload, &filters) {
                debug!(
                    "Ignoring uplink frame because of dev_addr and join_eui filters, uplink_id: {}",
                    uplink_id
                );
                continue;
            }
        }

        if event_tx.blocking_send(event).is_err() {
            warn!("Event channel closed, terminating event loop");
            return;
        }
    }
}
