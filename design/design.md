# ChirpStack → TTN MQTT Forwarder — Design

**Project:** `chirpstack-ttn-mqtt-forwarder`
**Status:** Implemented (v0.2.0) — this document reflects the as-built design
**Date:** 2026-08-04
**Author:** Remko Welling / Claude

**v0.2.0 addendum — native multi-connection.** `[ttn]` became an array of
tables (`[[ttn]]`). One MQTT client (with its own handshake, LWT, status
accumulator and reconnect state) is spawned per entry, all fed from the
single concentratord ZMQ subscription through a fan-out task (bounded
per-connection queues, `try_send` — a stalled connection drops events
instead of blocking the others). Downlinks from every connection go through
the shared command thread into the concentratord JIT queue, first come,
first served — the same semantics as multi-server Semtech UDP. Filters
remain global (`[backend.filters]`), matching mp_pkt_fwd; per-connection
filters are a possible future extension.

---

## 1. Goal

Create a new forwarder daemon that:

- **Southbound** interfaces with **ChirpStack Concentratord** over its ZeroMQ
  architecture (protobuf `gw.Event` / `gw.Command` messages), exactly like
  `chirpstack-mqtt-forwarder` does.
- **Northbound** speaks the **TTN protobuf-over-MQTT gateway protocol**
  (`router.UplinkMessage` / `router.DownlinkMessage` / `gateway.Status` via a
  `gateway-connector-bridge`-style MQTT broker), exactly like the Kersing
  `mp_pkt_fwd` / `ttn-gateway-connector` stack does.
- Runs in the **same environments as the ChirpStack gateway**: embedded LoRa
  gateways (armv7hf, aarch64) and, primarily, as an additional container
  service in the **balena ChirpStack gateway** stack.

```
┌──────────────┐  SPI/USB  ┌────────────────┐  ZMQ (protobuf gw.*)  ┌─────────────────────────┐  MQTT (protobuf router.*)  ┌──────────────────┐
│ SX130x       │──────────▶│ ChirpStack     │──────────────────────▶│ chirpstack-ttn-         │───────────────────────────▶│ TTN gateway-     │
│ concentrator │           │ Concentratord  │◀──────────────────────│ mqtt-forwarder (NEW)    │◀───────────────────────────│ connector-bridge │
└──────────────┘           └────────────────┘                       └─────────────────────────┘                            └──────────────────┘
```

---

## 2. Protocol generation and counterpart (RESOLVED)

The TTN protocol implemented by `packet_forwarder`/`ttn-gateway-connector` is
the **TTN v2-era** gateway protocol:

- Protobuf schemas originating from the `github.com/TheThingsNetwork/ttn/api`
  monorepo (`router.proto`, `gateway.proto`, `protocol/lorawan.proto`) plus
  `gateway-connector-bridge/types/types.proto`. The authoritative schema
  revision is the generated code vendored in `kersing/ttn-gateway-connector`
  (extracted field tables are vendored in `proto/` of this repo).

**Decision (2026-08-04):** the deployed target is the **The Things Stack
Gateway Server MQTT frontend** at `eu1.cloud.thethings.network:1881`
(TLS: `8881`), which still speaks exactly this protobuf-MQTT protocol (kept
for The Things Gateway–class hardware). The commissioned gateways use this
protocol today and are replaced like-for-like. In the deployment's own
terminology this endpoint is referred to as the "TTN packet broker".
A self-hosted `gateway-connector-bridge` speaks the same protocol and remains
a supported secondary target (and test harness).

---

## 3. Source material analysis

### 3.1 `chirpstack-mqtt-forwarder` (Rust, submodule) — the ZMQ side to reuse

| Aspect | Finding |
|---|---|
| Language/runtime | Rust, tokio multi-thread, statically linked musl builds |
| ZMQ binding | `zmq` crate 0.10 (C libzmq, compiled from source by `zeromq-src` — no system libzmq needed) |
| Event socket | `zmq::SUB`, `connect` to `ipc:///tmp/concentratord_event` (default), `subscribe("")` |
| Command socket | `zmq::REQ`, `connect` to `ipc:///tmp/concentratord_command` (default) |
| Framing | **Single-frame raw protobuf.** SUB receives one `gw.Event`; REQ sends one `gw.Command`, REP returns one response whose type is implied by the command |
| Protobuf types | `chirpstack_api::gw`: `Event{UplinkFrame, GatewayStats, Mesh}`, `Command{GetGatewayId, SendDownlinkFrame, SetGatewayConfiguration, Mesh}`, `GetGatewayIdResponse`, `DownlinkTxAck` |
| Gateway ID | `GetGatewayId` command at startup → 16-char lowercase hex string |
| Downlink ack | **Synchronous**: the REP reply to `SendDownlinkFrame` *is* the `DownlinkTxAck` |
| Reliability tricks | 100 ms REQ poll timeout; on any error the REQ socket is destroyed and recreated (REQ/REP lockstep would otherwise wedge); `std::sync::Mutex` serializes commands |
| Filters | CRC filters + `lrwn_filters` DevAddr/JoinEUI prefix filtering on raw PHYPayload |
| Config | Layered TOML files, `$ENV_VAR` interpolation, `#[serde(default)]` everywhere |
| Reuse verdict | **Reuse `src/backend/concentratord.rs`, config, logging, filter machinery nearly verbatim.** Replace only the northbound `src/mqtt.rs` |

Key architectural note: uplink flow in the donor code bypasses the `Backend`
trait — the backend calls four free functions on the northbound module:
`send_uplink_frame(&gw::UplinkFrame)`, `send_gateway_stats(&gw::GatewayStats)`,
`send_tx_ack(&gw::DownlinkTxAck)`, `send_mesh_event(&gw::MeshEvent)`. Our new
northbound module implements the same four entry points (we will introduce a
channel instead — see §5).

### 3.2 `packet_forwarder` (C, submodule) — the TTN protocol specification

The repo itself contains only the adapter (`mp_pkt_fwd/src/ttn_transport.c`);
the protocol lives in the external `kersing/ttn-gateway-connector` library.
Extracted protocol facts:

| Aspect | Finding |
|---|---|
| Transport | Plain MQTT 3.1.1 over TCP, default port 1883, **no TLS** in the C stack (we will add optional TLS) |
| Auth | MQTT CONNECT `username` = gateway ID string, `password` = gateway key |
| Topics | `<gateway_id>/up` (pub, QoS 1), `<gateway_id>/down` (sub, QoS 1), `<gateway_id>/status` (pub, QoS 1), global `connect` / `disconnect` (pub, QoS 1) |
| LWT | `DisconnectMessage` on the `disconnect` topic |
| Connect handshake | TCP → MQTT CONNECT (user/pass, keepalive 20 s, LWT) → SUBSCRIBE `<id>/down` → PUBLISH `ConnectMessage{id, key}` to `connect` |
| Payloads | Binary protobuf: `router.UplinkMessage`, `router.DownlinkMessage`, `gateway.Status`, `types.ConnectMessage/DisconnectMessage` |
| Downlink timing | Timestamp-based only (`gateway_configuration.timestamp` = concentrator µs counter); no immediate, no GPS class-B on the TTN path |
| Downlink ack | **None in the protocol** — errors are only visible in aggregated status counters |
| Status cadence | Every `stat_interval` (default 30 s, clamped ≤ 55 s in the C code because status doubled as the keepalive there) |
| Status counters | `rx_in/rx_ok/tx_in/tx_ok` are **cumulative running totals**, not per-interval deltas |
| Discovery | None — broker host, gateway ID and key are static configuration |
| Proto pinning | **Vendor the exact `.proto` revisions bundled in `kersing/ttn-gateway-connector`.** Current `TheThingsNetwork/api` master is wire-incompatible in places (field 21 `gps: GPSMetadata` was replaced by `location: LocationMetadata`) |

---

## 4. Language choice: Rust

Considered: C (extend `mp_pkt_fwd`), Go (TTN's own tooling language), Rust.

**Decision: Rust.**

1. **Maximum reuse.** The concentratord ZMQ backend, config system, CRC/LoRaWAN
   filters, logging and cross-compile packaging of `chirpstack-mqtt-forwarder`
   are reusable with minimal change. `chirpstack_api` provides all `gw.*`
   types; `prost-build` generates the TTN v2 types from the vendored protos.
2. **The C path is a dead end.** `ttn-gateway-connector` is unmaintained
   (2019), TLS-less, uses 512-byte fixed MQTT buffers, and carries latent
   memory-safety bugs (uninitialized `downlink_type`, missing null-guards,
   stack-pointer escapes). Wiring ZMQ + protobuf envelope decoding into the C
   forwarder would be more work than rewriting the (small) TTN client in Rust.
3. **Go** would mean rewriting *both* sides from scratch; no advantage.
4. **Deployment fit.** Rust + musl gives a single static binary (~2–4 MB with
   `opt-level="z"`, LTO, strip) for `armv7-unknown-linux-musleabihf` and
   `aarch64-unknown-linux-musl` — ideal for a slim balena container, identical
   to how `chirpstack-mqtt-forwarder` and `chirpstack-concentratord` ship.

---

## 5. Architecture

### 5.1 Process model

Single async binary (`tokio`), mirroring the donor project but replacing the
implicit cross-module coupling with an explicit channel pair, which removes
the donor's startup-order and circular-dependency warts:

```
                 ┌────────────────────────────────────────────────────────┐
                 │              chirpstack-ttn-mqtt-forwarder             │
                 │                                                        │
  ZMQ SUB  ──────┼─▶ backend::concentratord ──ev──▶ mpsc ──▶ ttn::client ─┼──▶ MQTT pub <id>/up, <id>/status
  (events)       │      │  event_loop            (Event chan)   │         │
                 │      │                                       │         │
  ZMQ REQ/REP ◀──┼── send_downlink_frame ◀──cmd── mpsc ◀── downlink_cb ◀──┼─── MQTT sub <id>/down
  (commands)     │      │                      (Command chan)             │
                 │      └── TxAck (sync REP) ──▶ log/metrics (no TTN ack) │
                 │                                                        │
                 │   config (TOML+env)   stats accumulator   logging      │
                 └────────────────────────────────────────────────────────┘
```

Tasks:

1. **`backend::concentratord::event_loop`** — SUB socket poll loop
   (spawn_blocking, 100 ms poll, as in donor). Applies CRC + LoRaWAN filters,
   pushes `gw::Event` into the event channel.
2. **Command executor** — dedicated blocking thread owning the REQ socket;
   receives `gw::DownlinkFrame` via an mpsc channel + oneshot for the reply.
   This fixes the donor's known wart of blocking `zmq::poll` inside async fns.
3. **`ttn::client`** — rumqttc (MQTT 3.1.1 mode) event loop: publishes
   uplinks/status, receives downlinks, manages LWT/`connect`/`disconnect`
   messages, reconnect with backoff.
4. **Stats task** — converts per-interval `gw::GatewayStats` into cumulative
   `gateway.Status` (see §7.3) on the concentratord stats cadence.

### 5.2 Module layout

```
src/
  main.rs             CLI (clap), config load, task startup, signal handling
  config.rs           TOML config structs (adapted from donor)
  logging.rs          simple_logger / syslog (verbatim from donor)
  backend/
    mod.rs            Backend trait (downlink direction) + setup
    concentratord.rs  ZMQ SUB/REQ backend (adapted from donor; commands via
                      dedicated thread instead of Mutex-in-async)
  ttn/
    mod.rs            TTN client: connect/subscribe/LWT/reconnect
    proto.rs          prost-generated TTN v2 types (build.rs + vendored protos)
    uplink.rs         gw::UplinkFrame  -> router::UplinkMessage
    downlink.rs       router::DownlinkMessage -> gw::DownlinkFrame
    status.rs         gw::GatewayStats -> gateway::Status (+ accumulators)
proto/                vendored TTN v2 .proto files (pinned revision, see §3.2)
```

The `Backend` trait is kept (donor shape) so a future `semtech_udp` southbound
could be added, but only `concentratord` is in scope.

### 5.3 Key dependencies

| Crate | Purpose |
|---|---|
| `zmq` (0.10, via `zeromq-src`) | libzmq compiled from source; no system dependency |
| `chirpstack_api` (default-features off, `json`) | `gw.*` protobuf types |
| `prost` / `prost-build` | TTN v2 message types from vendored protos |
| `rumqttc` | MQTT client (3.1.1 mode for bridge compatibility; rustls optional TLS) |
| `tokio` | async runtime |
| `lrwn_filters` | DevAddr/JoinEUI prefix filters |
| `clap`, `toml`, `serde`, `humantime-serde`, `anyhow`, `log`, `simple_logger`, `syslog`, `signal-hook`, `hex` | as in donor |

Note: the TTN v2 protos use gogo-proto annotations; these are options only and
strip cleanly for `prost-build` (a small build.rs preprocessing step removes
the `gogo.proto` imports/options, or we vendor pre-cleaned copies).

---

## 6. Southbound: Concentratord ZMQ interface

Adopted 1:1 from the donor implementation; normative summary:

- **Event SUB socket** → `event_url` (default `ipc:///tmp/concentratord_event`),
  subscribe to everything. Each message is one prost-encoded `gw.Event`.
  Handled variants: `UplinkFrame`, `GatewayStats`. (`Mesh` events are ignored
  in v1 — TTN v2 has no counterpart.)
- **Command REQ socket** → `command_url` (default
  `ipc:///tmp/concentratord_command`). One prost-encoded `gw.Command` per
  request; single-frame reply.
  - Startup: `GetGatewayId {}` → `GetGatewayIdResponse { gateway_id }`
    (16-char hex). Retried until concentratord is up (improvement over the
    donor, which exits — important under balena where container start order
    is not guaranteed).
  - Downlink: `SendDownlinkFrame(gw.DownlinkFrame)` → reply is
    `gw.DownlinkTxAck` (synchronous, 100 ms budget).
- **Failure handling**: on any REQ error, close and recreate the socket
  (REQ/REP lockstep recovery); ZMQ handles SUB reconnects transparently.
- **Filters** (applied before forwarding): `forward_crc_ok` /
  `forward_crc_invalid` / `forward_crc_missing`, plus optional
  `dev_addr_prefixes`, `join_eui_prefixes`, `lorawan_only`.

For the balena deployment the URLs will be `tcp://` endpoints (see §10);
`ipc://` remains the default for single-host installs.

---

## 7. Northbound: TTN protobuf MQTT interface

### 7.1 Connection lifecycle

1. TCP (or TLS, if configured) connect to `server` (host:port, default port
   1883).
2. MQTT CONNECT: `client_id` = gateway ID, `username` = `gateway_id` (TTN
   console ID string), `password` = `gateway_key`, keepalive = 20 s
   (configurable), LWT = `types.DisconnectMessage{id, key}` on topic
   `disconnect`, QoS 1, not retained.
3. SUBSCRIBE `"<gateway_id>/down"`, QoS 1.
4. PUBLISH `types.ConnectMessage{id, key}` to topic `connect`, QoS 1.
5. On connection loss: exponential backoff reconnect (1 s → 2× → max 300 s),
   then repeat steps 2–4.

Unlike the C implementation, MQTT keepalive is handled natively by rumqttc,
so the status interval is **not** load-bearing for liveness and needs no
55 s clamp.

Uplinks received while disconnected: dropped by default (matching donor and
mp_pkt_fwd behaviour), with a drop counter in the logs. A small bounded
in-memory buffer (config option, default off) may be added later.

### 7.2 Uplink mapping — `gw.UplinkFrame` → `router.UplinkMessage`

| `router.UplinkMessage` field | Source (`gw.UplinkFrame`) | Notes |
|---|---|---|
| `payload` | `phy_payload` | raw PHYPayload |
| `protocol_metadata.lorawan.modulation` | `tx_info.modulation` | `LORA` / `FSK` |
| `protocol_metadata.lorawan.data_rate` | `lora.spreading_factor`, `lora.bandwidth` | format `"SF{sf}BW{bw_khz}"`, e.g. `SF7BW125` (bandwidth in ChirpStack v4 is Hz → divide by 1000) |
| `protocol_metadata.lorawan.coding_rate` | `lora.code_rate` enum | `CR_4_5` → `"4/5"` etc. |
| `protocol_metadata.lorawan.bit_rate` | `fsk.datarate` | FSK only |
| `protocol_metadata.lorawan.f_cnt` | `phy_payload[6] \| phy_payload[7] << 8` | LoRa data frames only (guard `size >= 8` and MType != Join) |
| `gateway_metadata.timestamp` | `rx_info.context` → u32 (big-endian) | concentratord encodes the SX130x µs counter in the 4-byte context |
| `gateway_metadata.time` | `rx_info.gw_time` (fallback `rx_info.time`, fallback system time) | nanoseconds since Unix epoch |
| `gateway_metadata.frequency` | `tx_info.frequency` | Hz, u32 → u64 |
| `gateway_metadata.rssi` | `rx_info.rssi` | i32 → f32 |
| `gateway_metadata.snr` | `rx_info.snr` | LoRa only |
| `gateway_metadata.channel` | `rx_info.channel` | |
| `gateway_metadata.rf_chain` | `rx_info.rf_chain` | |
| `gateway_metadata.gateway_id` | *(not set)* | bridge derives identity from MQTT credentials, as in mp_pkt_fwd |

One MQTT PUBLISH per uplink frame, QoS 1.

### 7.3 Status mapping — `gw.GatewayStats` → `gateway.Status`

Concentratord emits per-interval stats (default every 30 s); TTN v2 expects
**cumulative** counters. The status task keeps running totals:

| `gateway.Status` field | Source | Notes |
|---|---|---|
| `timestamp` | concentrator time not directly available northbound; use monotonic µs since forwarder start | matches semantic "concentrator time" loosely; low-value field |
| `time` | system time, ns since epoch | |
| `rx_in` | Σ `rx_packets_received` | cumulative |
| `rx_ok` | Σ `rx_packets_received_ok` | cumulative |
| `tx_in` | Σ `tx_packets_received` | cumulative |
| `tx_ok` | Σ `tx_packets_emitted` | cumulative |
| `platform`, `contact_email`, `description`, `frequency_plan` | static config (`[gateway]` section) | |
| `gps` (`GPSMetadata{lat, lon, alt}`) | `gw.GatewayStats.location` if present, else static config | vendored *old* schema: field 21 is `gps`, not `location` |
| `os.load_1/5/15`, `os.memory_percentage`, `os.temperature` | `/proc` + sysfs readings (optional feature) | temperature path configurable (e.g. `/sys/class/thermal/thermal_zone0/temp`) |
| `rtt` | omitted in v1 | rumqttc does not surface ping RTT; can be added via application-level timing later |
| `bridge`, `router`, `fpga`, `dsp`, `hal`, `ip`, `boot_time` | not set | matches mp_pkt_fwd |

Published to `<gateway_id>/status`, QoS 1, on every received `GatewayStats`
event (i.e. concentratord's `stat_interval` drives cadence).

### 7.4 Downlink mapping — `router.DownlinkMessage` → `gw.DownlinkFrame`

| `gw.DownlinkFrame` field | Source (`router.DownlinkMessage`) | Notes |
|---|---|---|
| `downlink_id` | generated (random u32) | TTN v2 has no downlink correlation ID |
| `gateway_id` | from concentratord handshake | |
| `items[0].phy_payload` | `payload` | |
| `items[0].tx_info.frequency` | `gateway_configuration.frequency` | Hz |
| `items[0].tx_info.power` | `gateway_configuration.power` | dBm; concentratord clamps to its TX LUT / applies antenna gain from its own config |
| `items[0].tx_info.timing` | `Delay { delay: 0 }` with `context` = `gateway_configuration.timestamp` as 4-byte big-endian u32 | concentratord's SX130x implementation decodes `context` as the µs counter; delay 0 yields TX at exactly the TTN-provided timestamp. **Implementation note:** `context` is formally opaque — this mirrors what concentratord itself wrote into uplink contexts, verified by round-trip test |
| `items[0].tx_info.modulation.lora.spreading_factor/bandwidth` | parse `protocol_configuration.lorawan.data_rate` (`SFxxBWyyy`) | bandwidth kHz → Hz |
| `...lora.code_rate` | `coding_rate` string → enum | `"4/5"`→`CR_4_5`, also accept `"2/3"`→`CR_4_6`, `"1/2"`→`CR_4_8` (mp_pkt_fwd compat) |
| `...lora.polarization_inversion` | `gateway_configuration.polarization_inversion` | |
| `...fsk.datarate` | `protocol_configuration.lorawan.bit_rate` | FSK only |
| `...fsk.frequency_deviation` | `gateway_configuration.frequency_deviation` | FSK only |

Malformed messages (missing `protocol_configuration`/`gateway_configuration`,
unparsable data rate, `timestamp == 0`) are rejected with a WARN log — never a
crash (the C implementation segfaults on several of these).

### 7.5 TxAck handling

Concentratord returns a synchronous `gw.DownlinkTxAck` for every downlink.
**The TTN v2 protocol has no ack channel**, so:

- `TxAckStatus::Ok` → counted into `tx_ok` cumulative status counter, DEBUG log.
- Any error status (`TooLate`, `TooEarly`, `CollisionPacket`, `TxFreq`, …) →
  WARN log with full status, counted into `tx_in` only.

This preserves the donor's valuable synchronous ack for observability even
though it cannot be reported upstream.

---

## 8. Configuration

TOML, layered files (`-c` repeatable, concatenated), `$ENV_VAR` interpolation
before parsing — same mechanics as the donor, which makes balena environment
variable injection trivial.

```toml
[logging]
level = "info"
log_to_syslog = false

[backend]
enabled = "concentratord"

  [backend.filters]
  forward_crc_ok = true
  forward_crc_invalid = false
  forward_crc_missing = false
  # dev_addr_prefixes = []
  # join_eui_prefixes = []

  [backend.concentratord]
  event_url = "ipc:///tmp/concentratord_event"
  command_url = "ipc:///tmp/concentratord_command"

[ttn]
# gateway-connector-bridge MQTT endpoint, host:port
server = "$TTN_BRIDGE_SERVER"
gateway_id = "$TTN_GATEWAY_ID"      # TTN console gateway ID string
gateway_key = "$TTN_GATEWAY_KEY"    # gateway access key
downlink_enabled = true
keep_alive_interval = "20s"
reconnect_interval_max = "300s"
qos = 1
# TLS (extension over the original protocol; leave empty for plain TCP)
ca_cert = ""
tls_cert = ""
tls_key = ""

[gateway]
description = ""
platform = "balena-chirpstack-gateway"
contact_email = ""
frequency_plan = "EU_863_870"
# static location, used if concentratord provides none
# latitude = 0.0
# longitude = 0.0
# altitude = 0
```

CLI: `-c/--config <file>` (repeatable), `configfile` subcommand printing the
annotated template (donor pattern), `--version`.

---

## 9. Reliability & error handling

| Failure | Behaviour |
|---|---|
| Concentratord not yet running at start | Retry `GetGatewayId` every 1 s indefinitely (donor exits; we must not, for balena start-order independence) |
| Concentratord restarts | SUB reconnects via ZMQ automatically; REQ socket recreated on first error |
| Downlink REP timeout (100 ms) | Error logged, REQ socket recreated, downlink dropped (matches donor) |
| MQTT broker unreachable | Exponential backoff 1 s → 300 s; LWT informs bridge of ungraceful loss |
| Uplink while MQTT down | Dropped + counted (v1); optional bounded buffer later |
| Malformed TTN downlink | WARN + drop |
| Panic policy | `panic = "abort"` + container restart policy (`on-failure` / balena default) as the outer supervisor |

---

## 10. Deployment

### 10.1 Balena ChirpStack gateway integration (primary target)

The forwarder joins the existing balena stack as one additional service. Two
options for the ZMQ transport between containers:

1. **TCP (recommended):** configure concentratord to bind
   `tcp://0.0.0.0:3001` (event) / `tcp://0.0.0.0:3002` (command); the
   forwarder connects to `tcp://concentratord:3001` / `:3002` over the
   compose network. No shared volumes, works across container restarts.
2. IPC via a shared volume mounted at the socket path in both containers —
   works, but couples restart ordering and file permissions; not preferred.

`docker-compose.yml` fragment:

```yaml
services:
  chirpstack-ttn-mqtt-forwarder:
    build: ./chirpstack-ttn-mqtt-forwarder
    restart: unless-stopped
    depends_on:
      - concentratord
    environment:
      - TTN_BRIDGE_SERVER=bridge.example.org:1883
      - TTN_GATEWAY_ID=eui-0102030405060708
      - TTN_GATEWAY_KEY=…    # set via balena device/fleet variables
```

Balena fleet/device variables map directly onto the `$VAR` interpolation in
the TOML config. The concentratord service in the existing stack needs its
`[concentratord] api.event_bind` / `api.command_bind` set to the `tcp://`
endpoints (or the shared-volume alternative).

Note: the ChirpStack MQTT forwarder service (if present in the stack) can run
**concurrently** with this forwarder only if concentratord's PUB socket serves
both SUB clients — it does (PUB fan-out). Both forwarders may issue commands
to the single REP socket; ZMQ REP handles interleaved REQ clients correctly.
Simultaneous downlink from two networks is a spectrum/regulatory concern, not
a technical one — document that dual attachment implies the gateway serves
two networks.

### 10.2 Dockerfile (multi-stage)

```dockerfile
FROM --platform=$BUILDPLATFORM rust:1-bookworm AS build
# cross toolchain for armv7hf/aarch64 musl, protobuf-compiler
# cargo build --release --target ${TARGET}-unknown-linux-musl*
FROM scratch
COPY --from=build /app/target/.../chirpstack-ttn-mqtt-forwarder /usr/bin/
COPY config/chirpstack-ttn-mqtt-forwarder.toml /etc/chirpstack-ttn-mqtt-forwarder/
ENTRYPOINT ["/usr/bin/chirpstack-ttn-mqtt-forwarder", "-c", "/etc/chirpstack-ttn-mqtt-forwarder/chirpstack-ttn-mqtt-forwarder.toml"]
```

Static musl binary → `FROM scratch` (or `alpine` if a shell is wanted for
debugging). Build targets: `aarch64-unknown-linux-musl`,
`armv7-unknown-linux-musleabihf`, `x86_64-unknown-linux-musl` (CI/testing).

### 10.3 Native packages (secondary)

Reuse the donor's packaging approach if bare-metal installs are ever needed:
`cargo deb` for Debian-based gateways, opkg `package.sh` pattern for vendor
gateways. Not in scope for v1; the release profile
(`opt-level="z"`, LTO, strip, panic=abort) is adopted regardless.

MIPS targets are explicitly **out of scope** (the ZMQ backend does not build
for musl MIPS — same restriction as the donor).

---

## 11. Testing strategy

1. **Unit tests** for all three mappers (`uplink.rs`, `downlink.rs`,
   `status.rs`) — table-driven, including edge cases: FSK, join requests
   (no f_cnt), CRC states, bad data-rate strings, `timestamp == 0`,
   cumulative counter accumulation.
2. **Integration test with fake Concentratord + real broker**, adapted from
   the donor's `tests/concentratord_test.rs`: bind `zmq::PUB` + `zmq::REP` in
   the test, run Mosquitto (docker-compose), assert full round trips:
   - publish `gw.Event(UplinkFrame)` → expect `router.UplinkMessage` on
     `<id>/up` with correctly mapped fields;
   - publish `router.DownlinkMessage` on `<id>/down` → expect
     `gw.Command(SendDownlinkFrame)` on the REP socket with correct
     context/timing; reply with `DownlinkTxAck`;
   - expect `ConnectMessage` on `connect` at startup and
     `DisconnectMessage` LWT on kill.
3. **Wire-compat check** against a self-hosted `gateway-connector-bridge`
   instance (docker) as the acceptance test — proves the vendored protos match
   the real counterpart.
4. **On-device test** in the balena stack with real concentratord +
   SX130x hardware.

---

## 12. Open issues / decisions

| # | Issue | Proposed resolution |
|---|---|---|
| 1 | ~~Protocol counterpart~~ | **Resolved (§2):** The Things Stack GS MQTT frontend `eu1.cloud.thethings.network:1881`; self-hosted `gateway-connector-bridge` as secondary target |
| 2 | `context` → `timestamp` mapping relies on concentratord's internal context encoding (4-byte BE µs counter) | Accept with round-trip integration test; raise upstream if a public accessor is ever added |
| 3 | No downlink ack channel in TTN v2 | Log + local counters only (§7.5) |
| 4 | Uplink loss while MQTT is down | v1: drop + count. Later: optional bounded ring buffer |
| 5 | `rtt` status field | Omit in v1 |
| 6 | Gateway ID mismatch: concentratord yields an 8-byte EUI hex, TTN uses a console ID string | Both are config/handshake inputs: ZMQ gateway ID is used for logging and `gw.DownlinkFrame.gateway_id`; the TTN `gateway_id` string is used for all MQTT topics/auth. No coupling required |
| 7 | TLS | Optional rustls support as an extension (original protocol is plaintext); default off for bridge compatibility |

---

## 13. References

- Donor ZMQ implementation: `chirpstack-mqtt-forwarder/src/backend/concentratord.rs`
- Donor MQTT/config/tests: `chirpstack-mqtt-forwarder/src/{mqtt.rs,config.rs}`, `tests/concentratord_test.rs`
- TTN adapter: `packet_forwarder/mp_pkt_fwd/src/ttn_transport.c`, `inc/ttn_transport.h`
- TTN connector API: `kersing/ttn-gateway-connector` (`src/connector.h`, `src/network.h`)
- TTN v2 protos: `TheThingsNetwork/ttn/api` (archived) — vendor via `kersing/ttn-gateway-connector` pinned revision
- Bridge counterpart: `TheThingsNetwork/gateway-connector-bridge`
- ChirpStack gateway protobuf: `chirpstack/chirpstack-api` (`gw` package)
