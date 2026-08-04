//! Mapping: `gw.UplinkFrame` (ChirpStack) → `router.UplinkMessage` (TTN v2).

use anyhow::{anyhow, bail, Result};
use chirpstack_api::gw;

use super::proto::{gateway, lorawan, protocol, router};

pub fn uplink_frame_to_ttn(up: &gw::UplinkFrame) -> Result<router::UplinkMessage> {
    let tx_info = up
        .tx_info
        .as_ref()
        .ok_or_else(|| anyhow!("tx_info is missing"))?;
    let rx_info = up
        .rx_info
        .as_ref()
        .ok_or_else(|| anyhow!("rx_info is missing"))?;
    let modulation = tx_info
        .modulation
        .as_ref()
        .and_then(|m| m.parameters.as_ref())
        .ok_or_else(|| anyhow!("modulation is missing"))?;

    let mut lw = lorawan::Metadata::default();
    match modulation {
        gw::modulation::Parameters::Lora(v) => {
            lw.modulation = lorawan::Modulation::Lora as i32;
            lw.data_rate = format!("SF{}BW{}", v.spreading_factor, v.bandwidth / 1000);
            lw.coding_rate = code_rate_to_str(v.code_rate(), &v.code_rate_legacy)?;
            lw.f_cnt = extract_f_cnt(&up.phy_payload).unwrap_or_default();
        }
        gw::modulation::Parameters::Fsk(v) => {
            lw.modulation = lorawan::Modulation::Fsk as i32;
            lw.bit_rate = v.datarate;
        }
        _ => bail!("unsupported modulation"),
    }

    let gtw = gateway::RxMetadata {
        timestamp: context_to_timestamp(&rx_info.context),
        time: rx_time_ns(rx_info),
        rf_chain: rx_info.rf_chain,
        channel: rx_info.channel,
        frequency: tx_info.frequency as u64,
        rssi: rx_info.rssi as f32,
        snr: match modulation {
            gw::modulation::Parameters::Lora(_) => rx_info.snr,
            _ => 0.0,
        },
        ..Default::default()
    };

    Ok(router::UplinkMessage {
        payload: up.phy_payload.clone(),
        protocol_metadata: Some(protocol::RxMetadata { lorawan: Some(lw) }),
        gateway_metadata: Some(gtw),
    })
}

/// Decodes the concentrator microsecond counter from the (formally opaque)
/// context bytes. Concentratord encodes the SX130x counter as a big-endian
/// u32 in the first 4 bytes; the same encoding is used in the downlink
/// direction (see downlink.rs), so this round-trips.
pub fn context_to_timestamp(context: &[u8]) -> u32 {
    if context.len() >= 4 {
        u32::from_be_bytes([context[0], context[1], context[2], context[3]])
    } else {
        0
    }
}

/// RX time in nanoseconds since the Unix epoch; falls back to system time
/// when the gateway did not provide one (matches mp_pkt_fwd behaviour).
fn rx_time_ns(rx_info: &gw::UplinkRxInfo) -> i64 {
    if let Some(ts) = &rx_info.gw_time {
        ts.seconds * 1_000_000_000 + ts.nanos as i64
    } else {
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|d| d.as_nanos() as i64)
            .unwrap_or_default()
    }
}

fn code_rate_to_str(cr: gw::CodeRate, legacy: &str) -> Result<String> {
    Ok(match cr {
        gw::CodeRate::Cr45 => "4/5".to_string(),
        gw::CodeRate::Cr46 => "4/6".to_string(),
        gw::CodeRate::Cr47 => "4/7".to_string(),
        gw::CodeRate::Cr48 => "4/8".to_string(),
        _ => {
            if legacy.is_empty() {
                bail!("unsupported code rate: {:?}", cr);
            }
            legacy.to_string()
        }
    })
}

/// Extracts the 16-bit FCnt from the FHDR of LoRaWAN data frames.
/// Returns None for join-requests and other non-data frames (mp_pkt_fwd read
/// these bytes unconditionally, which yields garbage for joins).
fn extract_f_cnt(phy_payload: &[u8]) -> Option<u32> {
    if phy_payload.len() < 8 {
        return None;
    }
    // MHDR MType: 2 = UnconfirmedDataUp, 4 = ConfirmedDataUp
    let m_type = phy_payload[0] >> 5;
    if m_type != 2 && m_type != 4 {
        return None;
    }
    Some(phy_payload[6] as u32 | (phy_payload[7] as u32) << 8)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn lora_uplink() -> gw::UplinkFrame {
        gw::UplinkFrame {
            // UnconfirmedDataUp (MType 2 -> 0x40), DevAddr 01020304,
            // FCtrl 00, FCnt 0x1234 (LE: 0x34 0x12)
            phy_payload: vec![0x40, 0x04, 0x03, 0x02, 0x01, 0x00, 0x34, 0x12, 0x01],
            tx_info: Some(gw::UplinkTxInfo {
                frequency: 868_100_000,
                modulation: Some(gw::Modulation {
                    parameters: Some(gw::modulation::Parameters::Lora(gw::LoraModulationInfo {
                        bandwidth: 125_000,
                        spreading_factor: 7,
                        code_rate: gw::CodeRate::Cr45.into(),
                        ..Default::default()
                    })),
                }),
            }),
            rx_info: Some(gw::UplinkRxInfo {
                gateway_id: "0102030405060708".into(),
                uplink_id: 1,
                rssi: -100,
                snr: 5.5,
                channel: 2,
                rf_chain: 1,
                context: vec![0x00, 0x01, 0xE2, 0x40], // 123456
                crc_status: gw::CrcStatus::CrcOk.into(),
                ..Default::default()
            }),
            ..Default::default()
        }
    }

    #[test]
    fn lora_uplink_mapping() {
        let msg = uplink_frame_to_ttn(&lora_uplink()).unwrap();

        assert_eq!(msg.payload[0], 0x40);
        let lw = msg.protocol_metadata.unwrap().lorawan.unwrap();
        assert_eq!(lw.modulation, lorawan::Modulation::Lora as i32);
        assert_eq!(lw.data_rate, "SF7BW125");
        assert_eq!(lw.coding_rate, "4/5");
        assert_eq!(lw.f_cnt, 0x1234);

        let gtw = msg.gateway_metadata.unwrap();
        assert_eq!(gtw.timestamp, 123_456);
        assert_eq!(gtw.frequency, 868_100_000);
        assert_eq!(gtw.rssi, -100.0);
        assert_eq!(gtw.snr, 5.5);
        assert_eq!(gtw.channel, 2);
        assert_eq!(gtw.rf_chain, 1);
        assert!(gtw.time > 0);
    }

    #[test]
    fn join_request_has_no_f_cnt() {
        let mut up = lora_uplink();
        // JoinRequest: MType 0
        up.phy_payload = vec![0x00; 23];
        let msg = uplink_frame_to_ttn(&up).unwrap();
        let lw = msg.protocol_metadata.unwrap().lorawan.unwrap();
        assert_eq!(lw.f_cnt, 0);
    }

    #[test]
    fn fsk_uplink_mapping() {
        let mut up = lora_uplink();
        up.tx_info.as_mut().unwrap().modulation = Some(gw::Modulation {
            parameters: Some(gw::modulation::Parameters::Fsk(gw::FskModulationInfo {
                datarate: 50_000,
                ..Default::default()
            })),
        });
        let msg = uplink_frame_to_ttn(&up).unwrap();
        let lw = msg.protocol_metadata.unwrap().lorawan.unwrap();
        assert_eq!(lw.modulation, lorawan::Modulation::Fsk as i32);
        assert_eq!(lw.bit_rate, 50_000);
        assert_eq!(lw.data_rate, "");
        // SNR must not be set for FSK
        assert_eq!(msg.gateway_metadata.unwrap().snr, 0.0);
    }

    #[test]
    fn short_context_yields_zero_timestamp() {
        let mut up = lora_uplink();
        up.rx_info.as_mut().unwrap().context = vec![0x01];
        let msg = uplink_frame_to_ttn(&up).unwrap();
        assert_eq!(msg.gateway_metadata.unwrap().timestamp, 0);
    }
}
