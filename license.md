# License Information

## This repository: MIT

The work in this repository — the Rust sources under `src/`, the vendored
protocol schema under `proto/`, the Dockerfile, configuration and all
documentation under `design/` — is licensed under the **MIT License**,
Copyright (c) 2026 Remko Welling (PE1MEW). See [LICENSE](LICENSE) for the
full text.

## Third-party components and derived work

| Component | Author / copyright | License | Role |
|---|---|---|---|
| [chirpstack-mqtt-forwarder](https://github.com/chirpstack/chirpstack-mqtt-forwarder) | Orne Brocaar | MIT | submodule, study reference; `src/backend/concentratord.rs`, the configuration mechanics and the filter handling are **adapted from this project** |
| [packet_forwarder](https://github.com/pe1mew/packet_forwarder) (Kersing mp_pkt_fwd fork) | Semtech Corporation, Jac Kersing and contributors | Semtech Revised BSD (base) | submodule, study reference only — protocol behaviour reference; no code from it is included |
| [ttn-gateway-connector](https://github.com/kersing/ttn-gateway-connector) | The Things Network / Jac Kersing | MIT | not vendored; the wire schema in `proto/` and `src/ttn/proto.rs` was **extracted from its generated protobuf-c descriptors** (message/field layout only) |
| TTN v2 API protos ([TheThingsNetwork/ttn](https://github.com/TheThingsNetwork/ttn), [gateway-connector-bridge](https://github.com/TheThingsNetwork/gateway-connector-bridge)) | The Things Network Foundation | MIT | origin of the protocol schema reproduced (as a subset) in `proto/` |
| [chirpstack-api](https://github.com/chirpstack/chirpstack-api) (`chirpstack_api` crate) | Orne Brocaar | MIT | ChirpStack `gw.*` protobuf types (build dependency) |
| Rust crate dependencies (`tokio`, `rumqttc`, `prost`, `zmq`, …) | respective authors | MIT / Apache-2.0 (see `Cargo.lock`) | linked into the binary |

## Notes

- The submodules are study references: nothing from them is compiled into
  the released binary. The two genuinely derived elements are the
  concentratord ZMQ backend (adapted from the MIT-licensed
  chirpstack-mqtt-forwarder) and the TTN v2 message schema (field numbers
  and types, from the MIT-licensed TTN repositories); both origins are
  credited here and in the source files.
- LoRaWAN® is a mark used under license from the LoRa Alliance.

## Disclaimer

This project is distributed in the hope that it will be useful, but WITHOUT
ANY WARRANTY; without even the implied warranty of MERCHANTABILITY or
FITNESS FOR A PARTICULAR PURPOSE. See also the AI-assisted development note
in the [README](README.md#about-this-project-ai-assisted-development).
