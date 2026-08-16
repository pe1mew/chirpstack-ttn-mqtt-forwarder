use std::time::Duration;
use std::{env, fs};

use anyhow::Result;
use serde::{Deserialize, Serialize};

#[derive(Serialize, Deserialize, Default)]
#[serde(default)]
pub struct Configuration {
    pub logging: Logging,
    pub backend: Backend,
    /// One or more upstream connections (`[[ttn]]` array of tables). Every
    /// connection receives all uplinks and stats; downlinks from every
    /// connection share the concentratord JIT queue (first come, first
    /// served — same semantics as multi-server Semtech UDP).
    pub ttn: Vec<Ttn>,
    pub gateway: Gateway,
}

impl Configuration {
    pub fn get(filenames: &[String]) -> Result<Configuration> {
        let mut content = String::new();

        for file_name in filenames {
            content.push_str(&fs::read_to_string(file_name)?);
        }

        // Replace environment variables in config.
        for (k, v) in env::vars() {
            content = content.replace(&format!("${}", k), &v);
        }

        let config: Configuration = toml::from_str(&content)?;
        Ok(config)
    }
}

#[derive(Serialize, Deserialize)]
#[serde(default)]
pub struct Logging {
    pub level: String,
    pub log_to_syslog: bool,
}

impl Default for Logging {
    fn default() -> Self {
        Logging {
            level: "info".to_string(),
            log_to_syslog: false,
        }
    }
}

#[derive(Serialize, Deserialize)]
#[serde(default)]
pub struct Backend {
    pub enabled: String,
    pub filters: Filters,
    pub concentratord: Concentratord,
}

impl Default for Backend {
    fn default() -> Self {
        Backend {
            enabled: "concentratord".to_string(),
            filters: Filters::default(),
            concentratord: Concentratord::default(),
        }
    }
}

#[derive(Serialize, Deserialize)]
#[serde(default)]
pub struct Filters {
    pub forward_crc_ok: bool,
    pub forward_crc_invalid: bool,
    pub forward_crc_missing: bool,
    pub lorawan_only: bool,
    pub dev_addr_prefixes: Vec<lrwn_filters::DevAddrPrefix>,
    pub join_eui_prefixes: Vec<lrwn_filters::EuiPrefix>,
}

impl Default for Filters {
    fn default() -> Self {
        Filters {
            forward_crc_ok: true,
            forward_crc_invalid: false,
            forward_crc_missing: false,
            lorawan_only: false,
            dev_addr_prefixes: vec![],
            join_eui_prefixes: vec![],
        }
    }
}

#[derive(Serialize, Deserialize)]
#[serde(default)]
pub struct Concentratord {
    pub event_url: String,
    pub command_url: String,
}

impl Default for Concentratord {
    fn default() -> Self {
        Concentratord {
            event_url: "ipc:///tmp/concentratord_event".into(),
            command_url: "ipc:///tmp/concentratord_command".into(),
        }
    }
}

#[derive(Serialize, Deserialize, Clone)]
#[serde(default)]
pub struct Ttn {
    /// Optional label used in log lines; defaults to the gateway ID.
    pub name: String,
    /// MQTT endpoint as host:port, e.g. "eu1.cloud.thethings.network:1881".
    pub server: String,
    /// Gateway ID string as registered with the network (MQTT username).
    pub gateway_id: String,
    /// Gateway key / API key (MQTT password).
    pub gateway_key: String,
    /// Subscribe to and process downlinks.
    pub downlink_enabled: bool,
    #[serde(with = "humantime_serde")]
    pub keep_alive_interval: Duration,
    #[serde(with = "humantime_serde")]
    pub reconnect_interval_max: Duration,
    /// Enable TLS (requires the "tls" build feature; use port 8881).
    pub tls_enabled: bool,
    /// Optional CA certificate path (PEM). Empty = system trust store.
    pub ca_cert: String,
    /// Per-connection event buffer depth. When the connection is stalled
    /// (e.g. backhaul outage) and the buffer is full, the oldest event is
    /// evicted so the newest data survives the outage.
    pub queue_size: usize,
    /// Buffered events older than this are discarded at publish time
    /// instead of being sent — after an outage, stale uplinks are useless
    /// to the network and only delay recovery. 0 disables the age check.
    #[serde(with = "humantime_serde")]
    pub event_max_age: Duration,
    /// Liveness watchdog: if nothing is received from the server for this
    /// long while the connection also reports no errors (a half-open
    /// connection, e.g. after a carrier-NAT state loss on 4G, looks exactly
    /// like that: silent and error-free), force a reconnect; if that brings
    /// no life either, exit the process so the supervisor restarts it.
    /// During a real outage the reconnect loop produces errors, which count
    /// as liveness — the watchdog does not fire and the in-process event
    /// queue survives. 0 disables the watchdog.
    #[serde(with = "humantime_serde")]
    pub liveness_timeout: Duration,
}

impl Default for Ttn {
    fn default() -> Self {
        Ttn {
            name: "".into(),
            server: "eu1.cloud.thethings.network:1881".into(),
            gateway_id: "".into(),
            gateway_key: "".into(),
            downlink_enabled: true,
            keep_alive_interval: Duration::from_secs(20),
            reconnect_interval_max: Duration::from_secs(300),
            tls_enabled: false,
            ca_cert: "".into(),
            queue_size: 100,
            event_max_age: Duration::from_secs(300),
            liveness_timeout: Duration::from_secs(300),
        }
    }
}

#[derive(Serialize, Deserialize, Clone)]
#[serde(default)]
pub struct Gateway {
    pub description: String,
    pub platform: String,
    pub contact_email: String,
    pub frequency_plan: String,
    /// Static location, used when Concentratord provides none.
    pub latitude: f64,
    pub longitude: f64,
    pub altitude: i32,
}

impl Default for Gateway {
    fn default() -> Self {
        Gateway {
            description: "".into(),
            platform: "chirpstack-ttn-mqtt-forwarder".into(),
            contact_email: "".into(),
            frequency_plan: "".into(),
            latitude: 0.0,
            longitude: 0.0,
            altitude: 0,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_multiple_ttn_connections() {
        let conf: Configuration = toml::from_str(
            r#"
            [[ttn]]
            server = "eu1.cloud.thethings.network:1881"
            gateway_id = "gw-a"
            gateway_key = "key-a"

            [[ttn]]
            name = "bridge"
            server = "bridge.example.org:1883"
            gateway_id = "gw-b"
            gateway_key = "key-b"
            downlink_enabled = false
            "#,
        )
        .unwrap();

        assert_eq!(conf.ttn.len(), 2);
        assert_eq!(conf.ttn[0].gateway_id, "gw-a");
        assert!(conf.ttn[0].downlink_enabled); // default
        assert_eq!(conf.ttn[0].name, "");
        assert_eq!(conf.ttn[1].name, "bridge");
        assert_eq!(conf.ttn[1].server, "bridge.example.org:1883");
        assert!(!conf.ttn[1].downlink_enabled);
    }

    #[test]
    fn empty_config_has_no_connections() {
        let conf: Configuration = toml::from_str("").unwrap();
        assert!(conf.ttn.is_empty());
    }
}
