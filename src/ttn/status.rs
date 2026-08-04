//! Mapping: `gw.GatewayStats` (ChirpStack, per-interval) →
//! `gateway.Status` (TTN v2, cumulative totals).

use chirpstack_api::gw;

use super::proto::gateway;
use crate::config;

/// TTN v2 status counters are cumulative running totals, while Concentratord
/// reports per-interval values; this accumulator keeps the totals
/// (wrapping, as the fields are u32 like in mp_pkt_fwd).
#[derive(Default)]
pub struct StatusAccumulator {
    rx_in: u32,
    rx_ok: u32,
    tx_in: u32,
    tx_ok: u32,
}

impl StatusAccumulator {
    pub fn update_and_build(
        &mut self,
        stats: &gw::GatewayStats,
        conf: &config::Gateway,
    ) -> gateway::Status {
        self.rx_in = self.rx_in.wrapping_add(stats.rx_packets_received);
        self.rx_ok = self.rx_ok.wrapping_add(stats.rx_packets_received_ok);
        self.tx_in = self.tx_in.wrapping_add(stats.tx_packets_received);
        self.tx_ok = self.tx_ok.wrapping_add(stats.tx_packets_emitted);

        let time = stats
            .time
            .as_ref()
            .map(|t| t.seconds * 1_000_000_000 + t.nanos as i64)
            .unwrap_or_else(|| {
                std::time::SystemTime::now()
                    .duration_since(std::time::UNIX_EPOCH)
                    .map(|d| d.as_nanos() as i64)
                    .unwrap_or_default()
            });

        // Location from Concentratord if available, else static config.
        let gps = stats
            .location
            .as_ref()
            .map(|l| gateway::GpsMetadata {
                latitude: l.latitude as f32,
                longitude: l.longitude as f32,
                altitude: l.altitude as i32,
                ..Default::default()
            })
            .or_else(|| {
                if conf.latitude != 0.0 || conf.longitude != 0.0 {
                    Some(gateway::GpsMetadata {
                        latitude: conf.latitude as f32,
                        longitude: conf.longitude as f32,
                        altitude: conf.altitude,
                        ..Default::default()
                    })
                } else {
                    None
                }
            });

        gateway::Status {
            time,
            platform: conf.platform.clone(),
            contact_email: conf.contact_email.clone(),
            description: conf.description.clone(),
            frequency_plan: conf.frequency_plan.clone(),
            rx_in: self.rx_in,
            rx_ok: self.rx_ok,
            tx_in: self.tx_in,
            tx_ok: self.tx_ok,
            gps,
            ..Default::default()
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn counters_accumulate() {
        let mut acc = StatusAccumulator::default();
        let conf = config::Gateway::default();

        let stats = gw::GatewayStats {
            rx_packets_received: 10,
            rx_packets_received_ok: 8,
            tx_packets_received: 3,
            tx_packets_emitted: 2,
            ..Default::default()
        };

        let s1 = acc.update_and_build(&stats, &conf);
        assert_eq!((s1.rx_in, s1.rx_ok, s1.tx_in, s1.tx_ok), (10, 8, 3, 2));

        let s2 = acc.update_and_build(&stats, &conf);
        assert_eq!((s2.rx_in, s2.rx_ok, s2.tx_in, s2.tx_ok), (20, 16, 6, 4));
        assert!(s2.time > 0);
    }

    #[test]
    fn static_location_fallback() {
        let mut acc = StatusAccumulator::default();
        let conf = config::Gateway {
            latitude: 52.1,
            longitude: 6.2,
            altitude: 12,
            ..Default::default()
        };

        let s = acc.update_and_build(&gw::GatewayStats::default(), &conf);
        let gps = s.gps.unwrap();
        assert!((gps.latitude - 52.1).abs() < 1e-4);
        assert!((gps.longitude - 6.2).abs() < 1e-4);
        assert_eq!(gps.altitude, 12);
    }

    #[test]
    fn concentratord_location_wins() {
        let mut acc = StatusAccumulator::default();
        let conf = config::Gateway {
            latitude: 52.1,
            ..Default::default()
        };
        let stats = gw::GatewayStats {
            location: Some(chirpstack_api::common::Location {
                latitude: 48.0,
                longitude: 2.0,
                altitude: 100.0,
                ..Default::default()
            }),
            ..Default::default()
        };
        let s = acc.update_and_build(&stats, &conf);
        assert!((s.gps.unwrap().latitude - 48.0).abs() < 1e-4);
    }

    #[test]
    fn no_location_no_gps() {
        let mut acc = StatusAccumulator::default();
        let s = acc.update_and_build(&gw::GatewayStats::default(), &config::Gateway::default());
        assert!(s.gps.is_none());
    }
}
