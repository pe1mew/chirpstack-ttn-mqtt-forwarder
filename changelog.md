# Changelog

All notable changes to this project are documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/), and this project adheres to [Semantic Versioning](https://semver.org/).

---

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
