use crate::config::{Configuration, Ttn};

pub fn run(conf: &Configuration) {
    print!(
        r#"# Logging settings.
[logging]

  # Log level.
  #
  # Valid options are:
  #   * trace
  #   * debug
  #   * info
  #   * warn
  #   * error
  level = "{logging_level}"

  # Log to syslog (Linux only).
  #
  # When set to true, log messages are being written to syslog instead of
  # stdout.
  log_to_syslog = {logging_log_to_syslog}


# Backend settings (radio side).
[backend]

  # Enabled backend.
  #
  # Valid options are:
  #   * concentratord
  enabled = "{backend_enabled}"

  # Frame filters (global, applied before fan-out to the connections).
  [backend.filters]

    # Forward frames with valid CRC.
    forward_crc_ok = {filters_crc_ok}

    # Forward frames with invalid CRC.
    forward_crc_invalid = {filters_crc_invalid}

    # Forward frames with missing CRC.
    forward_crc_missing = {filters_crc_missing}

    # DevAddr prefix filters, e.g. ["0000ff00/24"].
    dev_addr_prefixes = []

    # JoinEUI prefix filters, e.g. ["0000ff0000000000/24"].
    join_eui_prefixes = []

  # ChirpStack Concentratord backend.
  [backend.concentratord]

    # Event API URL (ZeroMQ SUB).
    event_url = "{concentratord_event_url}"

    # Command API URL (ZeroMQ REQ).
    command_url = "{concentratord_command_url}"

"#,
        logging_level = conf.logging.level,
        logging_log_to_syslog = conf.logging.log_to_syslog,
        backend_enabled = conf.backend.enabled,
        filters_crc_ok = conf.backend.filters.forward_crc_ok,
        filters_crc_invalid = conf.backend.filters.forward_crc_invalid,
        filters_crc_missing = conf.backend.filters.forward_crc_missing,
        concentratord_event_url = conf.backend.concentratord.event_url,
        concentratord_command_url = conf.backend.concentratord.command_url,
    );

    // One [[ttn]] block per configured connection; a single template block
    // when none are configured yet.
    let default_ttn = vec![Ttn::default()];
    let connections: &[Ttn] = if conf.ttn.is_empty() {
        &default_ttn
    } else {
        &conf.ttn
    };

    for c in connections {
        print!(
            r#"# TTN protobuf MQTT connection (network side). This block may be repeated
# to serve multiple upstreams; every connection receives all uplinks, and
# downlinks share the concentratord JIT queue first come, first served.
[[ttn]]

  # Optional label used in log lines; defaults to the gateway ID.
  name = "{ttn_name}"

  # MQTT endpoint as host:port.
  #
  # E.g. eu1.cloud.thethings.network:1881 (The Things Stack Gateway Server
  # MQTT frontend) or a self-hosted gateway-connector-bridge.
  server = "{ttn_server}"

  # Gateway ID as registered with the network (MQTT username).
  gateway_id = "{ttn_gateway_id}"

  # Gateway key / API key (MQTT password).
  gateway_key = "{ttn_gateway_key}"

  # Subscribe to and process downlinks.
  downlink_enabled = {ttn_downlink_enabled}

  # MQTT keep-alive interval.
  keep_alive_interval = "{ttn_keep_alive}"

  # Maximum reconnect backoff interval.
  reconnect_interval_max = "{ttn_reconnect_max}"

  # Enable TLS (requires a binary built with the 'tls' feature; use
  # port 8881 with The Things Stack).
  tls_enabled = {ttn_tls_enabled}

  # CA certificate (PEM), required when tls_enabled is set.
  ca_cert = "{ttn_ca_cert}"

"#,
            ttn_name = c.name,
            ttn_server = c.server,
            ttn_gateway_id = c.gateway_id,
            ttn_gateway_key = c.gateway_key,
            ttn_downlink_enabled = c.downlink_enabled,
            ttn_keep_alive = humantime::format_duration(c.keep_alive_interval),
            ttn_reconnect_max = humantime::format_duration(c.reconnect_interval_max),
            ttn_tls_enabled = c.tls_enabled,
            ttn_ca_cert = c.ca_cert,
        );
    }

    println!(
        r#"# Gateway metadata, reported in the status message (all connections).
[gateway]

  # Human-readable description.
  description = "{gw_description}"

  # Platform name.
  platform = "{gw_platform}"

  # Contact e-mail.
  contact_email = "{gw_contact_email}"

  # Frequency plan identifier, e.g. "EU_863_870".
  frequency_plan = "{gw_frequency_plan}"

  # Static location, used when Concentratord does not provide one.
  latitude = {gw_latitude}
  longitude = {gw_longitude}
  altitude = {gw_altitude}
"#,
        gw_description = conf.gateway.description,
        gw_platform = conf.gateway.platform,
        gw_contact_email = conf.gateway.contact_email,
        gw_frequency_plan = conf.gateway.frequency_plan,
        gw_latitude = conf.gateway.latitude,
        gw_longitude = conf.gateway.longitude,
        gw_altitude = conf.gateway.altitude,
    );
}
