//! TTN v2 protobuf-MQTT gateway client(s).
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
//!
//! Multi-connection: one client (and one set of tasks) is spawned per
//! `[[ttn]]` config entry. A fan-out task clones every backend event to
//! every connection; downlinks from all connections go through the shared
//! backend command path and thus the shared concentratord JIT queue
//! (first come, first served — the multi-server Semtech UDP semantics).

pub mod downlink;
pub mod proto;
pub mod status;
pub mod uplink;

use std::collections::VecDeque;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use anyhow::{anyhow, bail, Result};
use chirpstack_api::gw;
use log::{debug, error, info, warn};
use prost::Message;
use rumqttc::{AsyncClient, Event, LastWill, MqttOptions, Packet, QoS};
use tokio::sync::{mpsc, Notify};

use crate::backend::Backend;
use crate::config::{self, Configuration};

/// rumqttc request-channel capacity. Kept small on purpose: it is a dumb
/// FIFO with no eviction, so during an outage only a handful of requests
/// may go stale inside it — the real buffering happens upstream in
/// [`EventQueue`], which evicts and age-filters.
const MQTT_REQUEST_CHANNEL_SIZE: usize = 10;

/// Per-connection event buffer tuned for a lossy backhaul:
/// - a full buffer evicts the *oldest* event, so the newest data survives
///   an outage (delivering hours-old uplinks after reconnect is useless);
/// - stats events are coalesced — at most one (the latest) is ever queued,
///   so periodic stats cannot crowd out uplinks;
/// - each event carries its enqueue time, letting the consumer discard
///   events that exceeded the configured maximum age while queued.
struct EventQueue {
    name: String,
    capacity: usize,
    inner: Mutex<VecDeque<(Instant, gw::Event)>>,
    notify: Notify,
}

impl EventQueue {
    fn new(name: String, capacity: usize) -> Self {
        EventQueue {
            name,
            capacity: capacity.max(1),
            inner: Mutex::new(VecDeque::new()),
            notify: Notify::new(),
        }
    }

    fn push(&self, event: gw::Event) {
        let is_stats = matches!(event.event, Some(gw::event::Event::GatewayStats(_)));
        {
            let mut q = self.inner.lock().unwrap();
            if is_stats {
                if let Some(slot) = q
                    .iter_mut()
                    .find(|(_, e)| matches!(e.event, Some(gw::event::Event::GatewayStats(_))))
                {
                    *slot = (Instant::now(), event);
                    drop(q);
                    self.notify.notify_one();
                    return;
                }
            }
            if q.len() >= self.capacity {
                q.pop_front();
                warn!("[{}] Event queue full, dropped oldest event", self.name);
            }
            q.push_back((Instant::now(), event));
        }
        self.notify.notify_one();
    }

    async fn pop(&self) -> (Instant, gw::Event) {
        loop {
            if let Some(item) = self.inner.lock().unwrap().pop_front() {
                return item;
            }
            self.notify.notified().await;
        }
    }

    #[cfg(test)]
    fn len(&self) -> usize {
        self.inner.lock().unwrap().len()
    }
}

struct State {
    name: String,
    gateway_id: String,
    gateway_key: String,
    downlink_enabled: bool,
    reconnect_interval_max: Duration,
    event_max_age: Duration,
    liveness_timeout: Duration,
    backend: Arc<dyn Backend + Sync + Send>,
}

/// Liveness bookkeeping for one connection, shared between the MQTT event
/// loop and its watchdog. A connection can wedge in a state where the
/// process looks healthy but the session is dead — a half-open TCP
/// connection (e.g. carrier-NAT state loss on a 4G backhaul) produces no
/// inbound traffic and **no errors either**, so neither the keep-alive nor
/// the reconnect path ever runs. The watchdog detects that silent-and-
/// error-free combination; anything else (inbound traffic, or an active
/// error/backoff loop during a real outage) counts as alive.
struct ConnHealth {
    last_incoming: Mutex<Instant>,
    last_error: Mutex<Instant>,
}

impl ConnHealth {
    fn new() -> Self {
        ConnHealth {
            last_incoming: Mutex::new(Instant::now()),
            last_error: Mutex::new(Instant::now()),
        }
    }

    fn touch_incoming(&self) {
        *self.last_incoming.lock().unwrap() = Instant::now();
    }

    fn touch_error(&self) {
        *self.last_error.lock().unwrap() = Instant::now();
    }
}

/// True when a connection has shown no sign of life in either direction:
/// nothing received from the server AND no connection errors, both for
/// longer than the timeout. During a real outage the reconnect loop keeps
/// producing errors, so this stays false and the backoff loop (with its
/// event queue) is left to do its job.
fn is_wedged(silent_for: Duration, error_free_for: Duration, timeout: Duration) -> bool {
    silent_for > timeout && error_free_for > timeout
}

pub async fn setup(
    conf: &Configuration,
    backend: Arc<dyn Backend + Sync + Send>,
    event_rx: mpsc::Receiver<gw::Event>,
) -> Result<()> {
    if conf.ttn.is_empty() {
        bail!("at least one [[ttn]] connection must be configured");
    }

    let mut queues: Vec<Arc<EventQueue>> = Vec::new();

    for (i, c) in conf.ttn.iter().enumerate() {
        let name = connection_name(c, i);
        let queue = Arc::new(EventQueue::new(name, c.queue_size));
        setup_connection(c, backend.clone(), queue.clone(), conf.gateway.clone())?;
        queues.push(queue);
    }

    tokio::spawn(fan_out(event_rx, queues));
    Ok(())
}

fn connection_name(c: &config::Ttn, index: usize) -> String {
    if !c.name.is_empty() {
        c.name.clone()
    } else if !c.gateway_id.is_empty() {
        c.gateway_id.clone()
    } else {
        format!("ttn{}", index)
    }
}

/// Clones every backend event to every connection queue. The queues never
/// block (they evict internally), so a stalled connection cannot hold up
/// the others.
async fn fan_out(mut event_rx: mpsc::Receiver<gw::Event>, queues: Vec<Arc<EventQueue>>) {
    while let Some(event) = event_rx.recv().await {
        for q in &queues {
            q.push(event.clone());
        }
    }
    warn!("Event channel closed, terminating fan-out loop");
}

fn setup_connection(
    c: &config::Ttn,
    backend: Arc<dyn Backend + Sync + Send>,
    queue: Arc<EventQueue>,
    gw_conf: config::Gateway,
) -> Result<()> {
    let name = queue.name.clone();
    if c.gateway_id.is_empty() {
        bail!("[{}] ttn.gateway_id must be configured", name);
    }
    if c.gateway_key.is_empty() {
        bail!("[{}] ttn.gateway_key must be configured", name);
    }

    let (host, port) = parse_server(&c.server)?;
    info!(
        "[{}] Setting up TTN MQTT client, server: {}:{}, gateway_id: {}",
        name, host, port, c.gateway_id
    );

    let mut opts = MqttOptions::new(c.gateway_id.clone(), host, port);
    opts.set_credentials(&c.gateway_id, &c.gateway_key);
    opts.set_keep_alive(c.keep_alive_interval);
    opts.set_max_packet_size(256 * 1024, 256 * 1024);
    // Space out the retransmission burst of pending QoS 1 publishes after a
    // reconnect — a recovering constrained link (e.g. 4G) chokes on a burst.
    opts.set_pending_throttle(Duration::from_millis(20));

    let will = proto::types::DisconnectMessage {
        id: c.gateway_id.clone(),
        key: c.gateway_key.clone(),
    };
    opts.set_last_will(LastWill::new(
        "disconnect",
        will.encode_to_vec(),
        QoS::AtLeastOnce,
        false,
    ));

    if c.tls_enabled {
        setup_tls(&mut opts, c)?;
    }

    let (client, eventloop) = AsyncClient::new(opts, MQTT_REQUEST_CHANNEL_SIZE);

    let state = Arc::new(State {
        name,
        gateway_id: c.gateway_id.clone(),
        gateway_key: c.gateway_key.clone(),
        downlink_enabled: c.downlink_enabled,
        reconnect_interval_max: c.reconnect_interval_max,
        event_max_age: c.event_max_age,
        liveness_timeout: c.liveness_timeout,
        backend,
    });

    let health = Arc::new(ConnHealth::new());

    tokio::spawn(publish_loop(client.clone(), queue, state.clone(), gw_conf));
    if !state.liveness_timeout.is_zero() {
        tokio::spawn(watchdog(client.clone(), health.clone(), state.clone()));
    }
    tokio::spawn(mqtt_loop(client, eventloop, state, health));

    Ok(())
}

/// Watches one connection for the wedged state (see [`ConnHealth`]) and
/// escalates in two steps: first a forced disconnect, which kicks the
/// client into its normal reconnect path; if even that produces no life
/// (no error, nothing received), the event loop itself is stuck or dead —
/// exit the process and let the supervisor restart the service, which is
/// the one remedy that always works.
async fn watchdog(client: AsyncClient, health: Arc<ConnHealth>, state: Arc<State>) {
    let timeout = state.liveness_timeout;
    let tick = std::cmp::max(std::cmp::min(timeout / 4, Duration::from_secs(30)), Duration::from_secs(5));
    let mut interval = tokio::time::interval(tick);
    interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    let mut kicked = false;

    loop {
        interval.tick().await;
        let silent_for = health.last_incoming.lock().unwrap().elapsed();
        let error_free_for = health.last_error.lock().unwrap().elapsed();

        if !is_wedged(silent_for, error_free_for, timeout) {
            kicked = false;
            continue;
        }

        if !kicked {
            kicked = true;
            warn!(
                "[{}] Liveness: nothing received for {:?} and no connection errors either — half-open connection suspected, forcing a reconnect",
                state.name, silent_for
            );
            // Non-blocking on purpose: if even the request channel is
            // wedged solid, the escalation below handles it.
            let _ = client.try_disconnect();
        } else {
            error!(
                "[{}] Liveness: still nothing received ({:?}) after the forced reconnect — exiting so the supervisor restarts the service",
                state.name, silent_for
            );
            std::process::exit(1);
        }
    }
}

#[cfg(feature = "tls")]
fn setup_tls(opts: &mut MqttOptions, c: &config::Ttn) -> Result<()> {
    use anyhow::Context;
    use rumqttc::{TlsConfiguration, Transport};

    let ca = if c.ca_cert.is_empty() {
        // Use the webpki/OS roots via rustls-native-certs is not available
        // through the Simple config; require an explicit CA bundle.
        bail!("ttn.ca_cert must be configured when tls_enabled is set");
    } else {
        std::fs::read(&c.ca_cert).with_context(|| format!("read ca_cert: {}", c.ca_cert))?
    };

    opts.set_transport(Transport::Tls(TlsConfiguration::Simple {
        ca,
        alpn: None,
        client_auth: None,
    }));
    Ok(())
}

#[cfg(not(feature = "tls"))]
fn setup_tls(_opts: &mut MqttOptions, _c: &config::Ttn) -> Result<()> {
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

/// Consumes this connection's events and publishes uplinks + status.
/// Events that spent longer than `event_max_age` in the queue (backhaul
/// outage) are discarded so recovery spends the link on fresh data only.
async fn publish_loop(
    client: AsyncClient,
    queue: Arc<EventQueue>,
    state: Arc<State>,
    gw_conf: config::Gateway,
) {
    let mut acc = status::StatusAccumulator::default();
    let topic_up = format!("{}/up", state.gateway_id);
    let topic_status = format!("{}/status", state.gateway_id);

    loop {
        let (queued_at, event) = queue.pop().await;
        if !state.event_max_age.is_zero() && queued_at.elapsed() > state.event_max_age {
            debug!(
                "[{}] Discarding stale event, queued: {:?} ago, max age: {:?}",
                state.name,
                queued_at.elapsed(),
                state.event_max_age
            );
            continue;
        }
        match event.event {
            Some(gw::event::Event::UplinkFrame(v)) => match uplink::uplink_frame_to_ttn(&v) {
                Ok(msg) => {
                    let uplink_id = v.rx_info.as_ref().map(|r| r.uplink_id).unwrap_or_default();
                    info!("[{}] Publishing uplink, uplink_id: {}", state.name, uplink_id);
                    if let Err(e) = client
                        .publish(&topic_up, QoS::AtLeastOnce, false, msg.encode_to_vec())
                        .await
                    {
                        error!("[{}] Publishing uplink error: {}", state.name, e);
                    }
                }
                Err(e) => {
                    warn!("[{}] Mapping uplink frame error: {}", state.name, e);
                }
            },
            Some(gw::event::Event::GatewayStats(v)) => {
                let status = acc.update_and_build(&v, &gw_conf);
                info!(
                    "[{}] Publishing status, rx_in: {}, rx_ok: {}, tx_in: {}, tx_ok: {}",
                    state.name, status.rx_in, status.rx_ok, status.tx_in, status.tx_ok
                );
                if let Err(e) = client
                    .publish(&topic_status, QoS::AtLeastOnce, false, status.encode_to_vec())
                    .await
                {
                    error!("[{}] Publishing status error: {}", state.name, e);
                }
            }
            _ => {}
        }
    }
}

/// Drives one connection's MQTT event loop: connection handshake, downlink
/// dispatch, reconnect with exponential backoff. Reports inbound traffic
/// and errors to [`ConnHealth`] for the liveness watchdog.
async fn mqtt_loop(
    client: AsyncClient,
    mut eventloop: rumqttc::EventLoop,
    state: Arc<State>,
    health: Arc<ConnHealth>,
) {
    let topic_down = format!("{}/down", state.gateway_id);
    let mut reconnect_interval = Duration::from_secs(1);

    loop {
        let polled = eventloop.poll().await;
        match &polled {
            Ok(Event::Incoming(_)) => health.touch_incoming(),
            Err(_) => health.touch_error(),
            _ => {}
        }
        match polled {
            Ok(Event::Incoming(Packet::ConnAck(ack))) => {
                if ack.code != rumqttc::ConnectReturnCode::Success {
                    error!("[{}] MQTT connection refused, code: {:?}", state.name, ack.code);
                    continue;
                }
                info!("[{}] Connected to TTN MQTT server", state.name);
                reconnect_interval = Duration::from_secs(1);

                // The handshake runs in its own task: awaiting client
                // requests from this task would deadlock when the request
                // channel is full after an outage — this event loop is the
                // only thing that drains it.
                let handshake_client = client.clone();
                let handshake_state = state.clone();
                let handshake_topic = topic_down.clone();
                tokio::spawn(async move {
                    if handshake_state.downlink_enabled {
                        if let Err(e) = handshake_client
                            .subscribe(&handshake_topic, QoS::AtLeastOnce)
                            .await
                        {
                            error!(
                                "[{}] Subscribing to downlink topic error: {}",
                                handshake_state.name, e
                            );
                        }
                    }

                    let connect_msg = proto::types::ConnectMessage {
                        id: handshake_state.gateway_id.clone(),
                        key: handshake_state.gateway_key.clone(),
                    };
                    if let Err(e) = handshake_client
                        .publish("connect", QoS::AtLeastOnce, false, connect_msg.encode_to_vec())
                        .await
                    {
                        error!(
                            "[{}] Publishing connect message error: {}",
                            handshake_state.name, e
                        );
                    }
                });
            }
            Ok(Event::Incoming(Packet::Publish(p))) => {
                if p.topic == topic_down {
                    tokio::spawn(handle_downlink(state.clone(), p.payload.to_vec()));
                } else {
                    debug!(
                        "[{}] Ignoring message on unexpected topic: {}",
                        state.name, p.topic
                    );
                }
            }
            Ok(_) => {}
            Err(e) => {
                error!(
                    "[{}] MQTT error (reconnecting in {:?}): {}",
                    state.name, reconnect_interval, e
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
            warn!("[{}] Decoding downlink message error: {}", state.name, e);
            return;
        }
    };

    let downlink_id: u32 = rand::random();
    let frame = match downlink::downlink_to_gw(&down, &state.backend.gateway_id(), downlink_id) {
        Ok(v) => v,
        Err(e) => {
            warn!(
                "[{}] Mapping downlink message error (dropped): {}",
                state.name, e
            );
            return;
        }
    };

    // The TTN v2 protocol has no downlink ack channel; the (synchronous)
    // Concentratord TxAck is surfaced in the logs only. Downlinks from all
    // connections share the JIT queue; a conflicting later downlink is
    // rejected by concentratord (COLLISION_PACKET) and logged here.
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
                    "[{}] Downlink acknowledged, downlink_id: {}, items: {:?}",
                    state.name, downlink_id, ack_items
                );
            } else {
                warn!(
                    "[{}] Downlink not transmitted, downlink_id: {}, items: {:?}",
                    state.name, downlink_id, ack_items
                );
            }
        }
        Err(e) => {
            error!(
                "[{}] Sending downlink frame error, downlink_id: {}, error: {}",
                state.name, downlink_id, e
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

    #[test]
    fn connection_names() {
        let mut c = config::Ttn::default();
        assert_eq!(connection_name(&c, 2), "ttn2");
        c.gateway_id = "gw-a".into();
        assert_eq!(connection_name(&c, 2), "gw-a");
        c.name = "primary".into();
        assert_eq!(connection_name(&c, 2), "primary");
    }

    fn uplink_event(id: u32) -> gw::Event {
        gw::Event {
            event: Some(gw::event::Event::UplinkFrame(gw::UplinkFrame {
                rx_info: Some(gw::UplinkRxInfo {
                    uplink_id: id,
                    ..Default::default()
                }),
                ..Default::default()
            })),
        }
    }

    fn stats_event() -> gw::Event {
        gw::Event {
            event: Some(gw::event::Event::GatewayStats(Default::default())),
        }
    }

    fn uplink_id(event: &gw::Event) -> Option<u32> {
        match &event.event {
            Some(gw::event::Event::UplinkFrame(v)) => {
                Some(v.rx_info.as_ref().map(|r| r.uplink_id).unwrap_or_default())
            }
            _ => None,
        }
    }

    #[test]
    fn wedge_detection() {
        let t = Duration::from_secs(300);
        // healthy: recent inbound traffic
        assert!(!is_wedged(Duration::from_secs(10), Duration::from_secs(900), t));
        // real outage: no inbound, but the reconnect loop errors actively
        assert!(!is_wedged(Duration::from_secs(900), Duration::from_secs(5), t));
        // wedged: silent AND error-free — half-open connection
        assert!(is_wedged(Duration::from_secs(900), Duration::from_secs(900), t));
        // boundary: not wedged until both exceed the timeout
        assert!(!is_wedged(Duration::from_secs(299), Duration::from_secs(900), t));
    }

    #[tokio::test]
    async fn fan_out_clones_to_all_queues() {
        let (event_tx, event_rx) = mpsc::channel(10);
        let q_a = Arc::new(EventQueue::new("a".into(), 10));
        let q_b = Arc::new(EventQueue::new("b".into(), 10));

        tokio::spawn(fan_out(event_rx, vec![q_a.clone(), q_b.clone()]));

        for i in 0..3 {
            event_tx.send(uplink_event(i)).await.unwrap();
        }
        drop(event_tx);

        for i in 0..3 {
            assert_eq!(uplink_id(&q_a.pop().await.1), Some(i));
            assert_eq!(uplink_id(&q_b.pop().await.1), Some(i));
        }
        assert_eq!(q_a.len(), 0);
        assert_eq!(q_b.len(), 0);
    }

    #[tokio::test]
    async fn queue_evicts_oldest_when_full() {
        let q = EventQueue::new("t".into(), 2);
        q.push(uplink_event(1));
        q.push(uplink_event(2));
        q.push(uplink_event(3)); // evicts uplink 1

        assert_eq!(uplink_id(&q.pop().await.1), Some(2));
        assert_eq!(uplink_id(&q.pop().await.1), Some(3));
        assert_eq!(q.len(), 0);
    }

    #[tokio::test]
    async fn queue_coalesces_stats() {
        let q = EventQueue::new("t".into(), 10);
        q.push(stats_event());
        q.push(uplink_event(1));
        q.push(stats_event()); // replaces the queued stats in place

        assert_eq!(q.len(), 2);
        let first = q.pop().await.1;
        assert!(matches!(
            first.event,
            Some(gw::event::Event::GatewayStats(_))
        ));
        assert_eq!(uplink_id(&q.pop().await.1), Some(1));
    }
}
