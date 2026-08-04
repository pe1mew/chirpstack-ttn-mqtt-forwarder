# Multi-stage build. Builds natively for the platform Docker/balena is
# building for (amd64, arm64, armv7), so it works unchanged as a balena
# service.
FROM rust:1-bookworm AS builder

RUN apt-get update && \
    apt-get install -y --no-install-recommends protobuf-compiler g++ pkg-config && \
    rm -rf /var/lib/apt/lists/*

WORKDIR /app
COPY Cargo.toml Cargo.lock* ./
COPY src ./src
COPY proto ./proto

RUN cargo build --release --features tls

FROM debian:bookworm-slim

RUN apt-get update && \
    apt-get install -y --no-install-recommends ca-certificates && \
    rm -rf /var/lib/apt/lists/*

COPY --from=builder /app/target/release/chirpstack-ttn-mqtt-forwarder /usr/bin/chirpstack-ttn-mqtt-forwarder
COPY config/chirpstack-ttn-mqtt-forwarder.toml /etc/chirpstack-ttn-mqtt-forwarder/chirpstack-ttn-mqtt-forwarder.toml

ENTRYPOINT ["/usr/bin/chirpstack-ttn-mqtt-forwarder"]
CMD ["-c", "/etc/chirpstack-ttn-mqtt-forwarder/chirpstack-ttn-mqtt-forwarder.toml"]
