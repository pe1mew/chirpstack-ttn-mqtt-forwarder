# Changelog

All notable changes to this project are documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/), and this project adheres to [Semantic Versioning](https://semver.org/).

---

## [0.3.1] — 2026-08-14

**Added**
- Per-connection **liveness watchdog** (`liveness_timeout`, default `5m`,
  `0s` disables). A connection can wedge in a state that is silent and
  error-free at the same time — a half-open TCP connection (observed in
  production on a 4G backhaul after a carrier-NAT state loss) delivers
  nothing, errors never, and therefore never triggers the reconnect path;
  the process looked healthy while the uplink stream was dead until a
  manual service restart. The watchdog treats "nothing received AND no
  connection errors, both for longer than `liveness_timeout`" as wedged
  and escalates in two steps: a forced disconnect first (kicks the client
  into its normal reconnect path), and if even that produces no sign of
  life, a process exit so the supervisor restarts the service — the
  remedy that always works, automated. During a genuine outage the
  reconnect/backoff loop produces errors, which count as liveness: the
  watchdog stays quiet and the 0.3.0 event queue keeps doing its job.

## [0.3.0] — 2026-08-06

Resilience for lossy backhaul (e.g. 4G sites), field-validated on a live
gateway with a forced WAN outage: bounded queueing during the outage, a
single clean reconnect, no stale-uplink flood, no stall.

**Added**
- Per-connection `queue_size` (default `100`) and `event_max_age`
  (default `5m`, `0s` disables) configuration.

**Changed**
- The per-connection event buffer now evicts the **oldest** event when
  full (the newest data survives an outage; previously the newest was
  dropped), coalesces stats messages to at most one queued (periodic
  stats no longer crowd out uplinks), and discards events that exceeded
  `event_max_age` while queued instead of publishing them — after an
  outage the recovering link carries only fresh data.
- The MQTT request channel was shrunk (100 → 10) so backlog lives in the
  evicting buffer rather than a blind FIFO, and pending QoS 1
  retransmissions after a reconnect are throttled (20 ms apart) to avoid
  choking a barely-recovered link.

**Fixed**
- Reconnect deadlock: the post-connect handshake (downlink subscribe +
  connect message) was awaited from inside the MQTT event loop; with a
  full request channel after an outage this blocked the only task that
  drains that channel, so the connection could never finish
  reconnecting. The handshake now runs in its own task.

## [0.2.1] — 2026-08-05

**Fixed**
- Reject an all-zero gateway ID from the backend (e.g. the
  chirpstack-gateway-mesh proxy during startup): treat it as
  not-yet-available and keep polling instead of adopting the zero ID for
  the lifetime of the process.

## [0.2.0] — 2026-08-04

**Added**
- Native multi-connection support: `[ttn]` became an array of tables
  (`[[ttn]]`). One MQTT client per entry (own handshake, LWT, status
  counters, reconnect state, optional `name` log label), fed from the single
  Concentratord ZMQ subscription via a fan-out task with bounded
  per-connection queues — a stalled connection drops its own events instead
  of blocking the others. Downlinks from all connections share the command
  thread and thus the Concentratord JIT queue, first come first served
  (multi-server Semtech UDP semantics). Filters remain global.

**Changed**
- Configuration syntax: single `[ttn]` table → `[[ttn]]` array of tables
  (breaking; update existing configuration files).

## [0.1.0] — 2026-08-04

First release: bridges ChirpStack Concentratord (ZeroMQ, protobuf `gw.*`)
to the TTN protobuf-MQTT gateway protocol, as spoken by the The Things Stack
Gateway Server MQTT frontend (e.g. `eu1.cloud.thethings.network:1881`) and
self-hosted `gateway-connector-bridge` instances. Drop-in replacement for
gateways commissioned with the mp_pkt_fwd + ttn-gateway-connector stack.

**Added**
- Concentratord backend: ZMQ SUB event stream and REQ/REP command socket on
  dedicated threads, gateway-ID handshake with retry (container start-order
  independent), 100 ms command timeout with REQ-socket recreation, CRC and
  DevAddr/JoinEUI filters.
- TTN client: gateway-ID/key authentication, `connect`/`disconnect`
  announce messages and MQTT Last Will, uplink/status publishing, downlink
  handling with exact timestamp pass-through (context encoding), optional
  TLS (`tls` build feature).
- Wire-exact TTN v2 schema, hand-written prost types pinned from the
  protobuf-c descriptors in kersing/ttn-gateway-connector (vendored
  reference in `proto/`).
- Cumulative status counters, static/GNSS location, frequency-plan and
  gateway metadata.
- `configfile` subcommand, layered TOML config with `$ENV_VAR`
  substitution, Dockerfile (multi-arch, balena-ready), unit tests.
- Design document (`design/design.md`).

**Validated**
- Live on a Seeed SenseCAP M1 (balena fleet) against
  `eu1.cloud.thethings.network:1881` with a nine-year-old gateway
  registration: uplinks, downlinks with exact RX1 timing (concentrator
  counter round-trip), TxAck OK — concurrent with ChirpStack MQTT and
  Helium forwarding from the same Concentratord.
