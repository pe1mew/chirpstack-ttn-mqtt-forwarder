# TTN v2 gateway protocol — vendored schema reference

These `.proto` files document the **exact wire schema** spoken by this
forwarder. They were reconstructed from the `protobuf-c` generated descriptor
tables in `kersing/ttn-gateway-connector` (`src/github.com/...*.pb-c.c`),
which is the code compiled into the commissioned gateways and therefore the
ground truth for the wire format — **not** from any branch of the upstream
`TheThingsNetwork/ttn` repository (whose later revisions are source- and in
places wire-incompatible, e.g. `gps`/`location`).

Only the messages and fields used by this forwarder are declared; protobuf
skips unknown fields on decode and omits unset fields on encode, so this
subset is wire-compatible with the full schema.

The Rust types are **hand-written prost structs** in `src/ttn/proto.rs` with
explicit field tags matching these files; there is no code generation step.
If you change anything here, change `src/ttn/proto.rs` to match, and vice
versa.

Counterpart servers speaking this protocol:

- The Things Stack v3 Gateway Server MQTT frontend
  (e.g. `eu1.cloud.thethings.network:1881`, TLS on `8881`)
- self-hosted `TheThingsNetwork/gateway-connector-bridge`
