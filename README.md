# chirpstack-ttn-mqtt-forwarder

A forwarder that bridges **ChirpStack Concentratord** (ZeroMQ, protobuf
`gw.*` messages) to the **TTN protobuf-over-MQTT gateway protocol**
(`router.UplinkMessage` / `router.DownlinkMessage` / `gateway.Status`), as
spoken by:

- the The Things Stack **Gateway Server MQTT frontend**
  (e.g. `eu1.cloud.thethings.network:1881`, TLS on `8881`), and
- self-hosted `TheThingsNetwork/gateway-connector-bridge` instances.

It is a drop-in replacement for gateways commissioned with the Kersing
`mp_pkt_fwd` + `ttn-gateway-connector` stack, with the radio side served by
ChirpStack Concentratord instead of a built-in HAL. See
[design/design.md](design/design.md) for the full design.

```
SX130x ── ChirpStack Concentratord ── ZeroMQ (gw.*) ── chirpstack-ttn-mqtt-forwarder ── MQTT (router.*) ── TTN
```

## Repository layout

| Path | Contents |
|---|---|
| `src/` | The forwarder (Rust) |
| `proto/` | Vendored TTN v2 protocol schema (reference; Rust types are hand-written in `src/ttn/proto.rs`) |
| `design/` | Design document |
| `config/` | Default/container configuration |
| `chirpstack-mqtt-forwarder/` | Submodule: donor implementation studied for the ZMQ side |
| `packet_forwarder/` | Submodule: mp_pkt_fwd, protocol reference for the TTN side |

## Configuration

TOML; `-c` may be repeated (files are concatenated), `$ENV_VARS` are
substituted before parsing. Print the annotated template with:

```bash
chirpstack-ttn-mqtt-forwarder configfile
```

Minimal example:

```toml
[backend]
  enabled = "concentratord"
  [backend.concentratord]
    event_url = "ipc:///tmp/concentratord_event"
    command_url = "ipc:///tmp/concentratord_command"

[[ttn]]
  server = "eu1.cloud.thethings.network:1881"
  gateway_id = "my-gateway"
  gateway_key = "NNSXS.…"
```

`[[ttn]]` is an array of tables: repeat the block to serve multiple upstreams
from one radio. Every connection receives all uplinks and stats; each
connection's downlinks go through the shared concentratord JIT queue first
come, first served (the same semantics as multi-server Semtech UDP). An
optional `name` per connection labels its log lines.

```toml
[[ttn]]
  name = "ttn-eu1"
  server = "eu1.cloud.thethings.network:1881"
  gateway_id = "my-gateway"
  gateway_key = "NNSXS.…"

[[ttn]]
  name = "private-bridge"
  server = "bridge.example.org:1883"
  gateway_id = "my-gateway"
  gateway_key = "secret"
  downlink_enabled = false
```

## Building

Production builds happen in the Docker/balena build (Linux):

```bash
docker build -t chirpstack-ttn-mqtt-forwarder .
```

Local development on any platform (skips the ZeroMQ backend, which needs a
Linux/C++ toolchain; mappers, protocol and config are fully covered):

```bash
cargo test --no-default-features
```

Features: `concentratord` (default; requires libzmq build via `zeromq-src`),
`tls` (rustls; enabled in the Docker build).

## Balena deployment

Add as a service next to the concentratord service, with Concentratord
binding its ZeroMQ APIs on TCP:

```yaml
services:
  chirpstack-ttn-mqtt-forwarder:
    build: ./chirpstack-ttn-mqtt-forwarder
    restart: unless-stopped
    depends_on:
      - concentratord
    environment:
      - CONCENTRATORD_EVENT_URL=tcp://concentratord:3001
      - CONCENTRATORD_COMMAND_URL=tcp://concentratord:3002
      # Set TTN_GATEWAY_ID / TTN_GATEWAY_KEY as balena fleet/device variables.
      - TTN_SERVER=eu1.cloud.thethings.network:1881
```

The forwarder retries the Concentratord connection until it is up, so
container start order does not matter. Required environment variables when
using the shipped [config/chirpstack-ttn-mqtt-forwarder.toml](config/chirpstack-ttn-mqtt-forwarder.toml):
`CONCENTRATORD_EVENT_URL`, `CONCENTRATORD_COMMAND_URL`, `TTN_SERVER`,
`TTN_GATEWAY_ID`, `TTN_GATEWAY_KEY` (plus optional `GATEWAY_DESCRIPTION`,
`GATEWAY_CONTACT_EMAIL`).

## Protocol notes

- Uplinks are published per frame to `<gateway_id>/up`, status every
  Concentratord stats interval to `<gateway_id>/status` (counters are
  cumulative, per protocol), downlinks arrive on `<gateway_id>/down`.
- `connect` / `disconnect` announce messages and the MQTT Last Will follow
  the ttn-gateway-connector behaviour.
- Downlink TX timing is timestamp-based: the TTN timestamp (concentrator µs
  counter) is passed to Concentratord via the context bytes with zero delay.
- The protocol has no downlink acknowledgement channel; Concentratord's
  synchronous TxAck result is logged and reflected in the status counters.

## Contributing

See [contributing.md](contributing.md) and the
[Code of Conduct](code_of_conduct.md). Notable changes are tracked in
[changelog.md](changelog.md).

## Acknowledgements

- **Orne Brocaar** for ChirpStack: Concentratord, the `chirpstack_api`
  protobuf definitions, and chirpstack-mqtt-forwarder, whose concentratord
  backend this project's ZMQ side is adapted from.
- **Jac Kersing** for the multi-protocol packet forwarder (`mp_pkt_fwd`) and
  `ttn-gateway-connector` — the reference implementation and the pinned
  source of the wire schema.
- **JP Meijers** for `ttn-resin-gateway-rpi`, the original
  environment-variable-driven balena TTN gateway this lineage descends from.
- **The Things Network / The Things Industries** for the gateway-connector
  protocol and for keeping its MQTT frontend available in The Things Stack.

## About this project: AI-assisted development

This project was made exclusively with the help of **Claude** (Anthropic),
under my supervision. The goal is to practice and experiment with
programming, leveraging AI tools such as Claude, and to learn to work with
these tools. Please note that, while AI assistance has accelerated
development, I cannot guarantee the originality or accuracy of all code
segments, as the sources used by large language models are not always
transparent or verifiable. The results and information presented here have
not been exhaustively validated. As such, I advise caution: **do not rely on
this code or its output for critical applications without independent
verification.** The disclaimer below applies in full.

## Disclaimer

This project is distributed in the hope that it will be useful, but WITHOUT
ANY WARRANTY; without even the implied warranty of MERCHANTABILITY or
FITNESS FOR A PARTICULAR PURPOSE.

## License

The code in this repository is MIT licensed — see [LICENSE](LICENSE). The
reference submodules and the origins of the derived parts (donor backend,
wire schema) keep their own licenses — see [license.md](license.md) for the
complete overview.
