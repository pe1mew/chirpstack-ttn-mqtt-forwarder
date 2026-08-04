//! Mapping: `router.DownlinkMessage` (TTN v2) → `gw.DownlinkFrame` (ChirpStack).

use anyhow::{anyhow, bail, Result};
use chirpstack_api::gw;

use super::proto::{lorawan, router};

pub fn downlink_to_gw(
    down: &router::DownlinkMessage,
    gateway_id: &str,
    downlink_id: u32,
) -> Result<gw::DownlinkFrame> {
    if down.payload.is_empty() {
        bail!("downlink payload is empty");
    }
    let gtw = down
        .gateway_configuration
        .as_ref()
        .ok_or_else(|| anyhow!("gateway_configuration is missing"))?;
    let lw = down
        .protocol_configuration
        .as_ref()
        .and_then(|p| p.lorawan.as_ref())
        .ok_or_else(|| anyhow!("protocol_configuration.lorawan is missing"))?;

    // The TTN v2 protocol is timestamp-based only; a zero timestamp would
    // mean "transmit at counter wrap" and is rejected (mp_pkt_fwd had UB
    // here).
    if gtw.timestamp == 0 {
        bail!("downlink timestamp is zero");
    }

    let modulation = match lw.modulation {
        m if m == lorawan::Modulation::Lora as i32 => {
            let (spreading_factor, bandwidth) = parse_data_rate(&lw.data_rate)?;
            gw::modulation::Parameters::Lora(gw::LoraModulationInfo {
                bandwidth,
                spreading_factor,
                code_rate: code_rate_from_str(&lw.coding_rate)?.into(),
                polarization_inversion: gtw.polarization_inversion,
                ..Default::default()
            })
        }
        m if m == lorawan::Modulation::Fsk as i32 => {
            if lw.bit_rate == 0 {
                bail!("FSK downlink without bit_rate");
            }
            gw::modulation::Parameters::Fsk(gw::FskModulationInfo {
                datarate: lw.bit_rate,
                frequency_deviation: gtw.frequency_deviation,
            })
        }
        m => bail!("unsupported modulation: {}", m),
    };

    let tx_info = gw::DownlinkTxInfo {
        frequency: gtw.frequency as u32,
        power: gtw.power,
        modulation: Some(gw::Modulation {
            parameters: Some(modulation),
        }),
        // Concentratord resolves TX time as context (concentrator counter,
        // big-endian u32 — the inverse of the uplink mapping) plus delay.
        timing: Some(gw::Timing {
            parameters: Some(gw::timing::Parameters::Delay(gw::DelayTimingInfo {
                delay: Some(prost_types::Duration {
                    seconds: 0,
                    nanos: 0,
                }),
            })),
        }),
        context: gtw.timestamp.to_be_bytes().to_vec(),
        ..Default::default()
    };

    Ok(gw::DownlinkFrame {
        downlink_id,
        gateway_id: gateway_id.to_string(),
        items: vec![gw::DownlinkFrameItem {
            phy_payload: down.payload.clone(),
            tx_info: Some(tx_info),
            ..Default::default()
        }],
        ..Default::default()
    })
}

/// Parses a TTN data-rate string like "SF7BW125" into
/// (spreading_factor, bandwidth_hz).
fn parse_data_rate(s: &str) -> Result<(u32, u32)> {
    let rest = s
        .strip_prefix("SF")
        .ok_or_else(|| anyhow!("invalid data_rate: {}", s))?;
    let bw_pos = rest
        .find("BW")
        .ok_or_else(|| anyhow!("invalid data_rate: {}", s))?;
    let sf: u32 = rest[..bw_pos]
        .parse()
        .map_err(|_| anyhow!("invalid spreading factor in data_rate: {}", s))?;
    let bw_khz: u32 = rest[bw_pos + 2..]
        .parse()
        .map_err(|_| anyhow!("invalid bandwidth in data_rate: {}", s))?;
    if !(5..=12).contains(&sf) {
        bail!("spreading factor out of range: {}", sf);
    }
    Ok((sf, bw_khz * 1000))
}

/// Accepts the alternate spellings mp_pkt_fwd accepted ("2/3", "1/2").
fn code_rate_from_str(s: &str) -> Result<gw::CodeRate> {
    Ok(match s {
        "4/5" => gw::CodeRate::Cr45,
        "4/6" | "2/3" => gw::CodeRate::Cr46,
        "4/7" => gw::CodeRate::Cr47,
        "4/8" | "1/2" => gw::CodeRate::Cr48,
        _ => bail!("unsupported coding_rate: {}", s),
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::ttn::proto::{gateway, protocol};

    fn lora_downlink() -> router::DownlinkMessage {
        router::DownlinkMessage {
            payload: vec![0x60, 0x04, 0x03, 0x02, 0x01, 0x00, 0x01, 0x00],
            protocol_configuration: Some(protocol::TxConfiguration {
                lorawan: Some(lorawan::TxConfiguration {
                    modulation: lorawan::Modulation::Lora as i32,
                    data_rate: "SF9BW125".into(),
                    coding_rate: "4/5".into(),
                    ..Default::default()
                }),
            }),
            gateway_configuration: Some(gateway::TxConfiguration {
                timestamp: 1_123_456,
                frequency: 869_525_000,
                power: 27,
                polarization_inversion: true,
                ..Default::default()
            }),
        }
    }

    #[test]
    fn lora_downlink_mapping() {
        let frame = downlink_to_gw(&lora_downlink(), "0102030405060708", 42).unwrap();

        assert_eq!(frame.downlink_id, 42);
        assert_eq!(frame.gateway_id, "0102030405060708");
        assert_eq!(frame.items.len(), 1);

        let item = &frame.items[0];
        assert_eq!(item.phy_payload[0], 0x60);

        let tx_info = item.tx_info.as_ref().unwrap();
        assert_eq!(tx_info.frequency, 869_525_000);
        assert_eq!(tx_info.power, 27);
        assert_eq!(tx_info.context, 1_123_456u32.to_be_bytes().to_vec());

        match tx_info.modulation.as_ref().unwrap().parameters.as_ref() {
            Some(gw::modulation::Parameters::Lora(l)) => {
                assert_eq!(l.spreading_factor, 9);
                assert_eq!(l.bandwidth, 125_000);
                assert_eq!(l.code_rate(), gw::CodeRate::Cr45);
                assert!(l.polarization_inversion);
            }
            other => panic!("unexpected modulation: {:?}", other),
        }

        match tx_info.timing.as_ref().unwrap().parameters.as_ref() {
            Some(gw::timing::Parameters::Delay(d)) => {
                let delay = d.delay.as_ref().unwrap();
                assert_eq!((delay.seconds, delay.nanos), (0, 0));
            }
            other => panic!("unexpected timing: {:?}", other),
        }
    }

    #[test]
    fn rejects_zero_timestamp() {
        let mut down = lora_downlink();
        down.gateway_configuration.as_mut().unwrap().timestamp = 0;
        assert!(downlink_to_gw(&down, "01", 1).is_err());
    }

    #[test]
    fn rejects_missing_configuration() {
        let mut down = lora_downlink();
        down.protocol_configuration = None;
        assert!(downlink_to_gw(&down, "01", 1).is_err());

        let mut down = lora_downlink();
        down.gateway_configuration = None;
        assert!(downlink_to_gw(&down, "01", 1).is_err());
    }

    #[test]
    fn rejects_bad_data_rate() {
        for bad in ["SF7", "BW125", "SFxBW125", "SF13BW125", "SF7BWx"] {
            let mut down = lora_downlink();
            down.protocol_configuration
                .as_mut()
                .unwrap()
                .lorawan
                .as_mut()
                .unwrap()
                .data_rate = bad.into();
            assert!(downlink_to_gw(&down, "01", 1).is_err(), "accepted {}", bad);
        }
    }

    #[test]
    fn accepts_alternate_code_rates() {
        assert_eq!(code_rate_from_str("2/3").unwrap(), gw::CodeRate::Cr46);
        assert_eq!(code_rate_from_str("1/2").unwrap(), gw::CodeRate::Cr48);
    }

    #[test]
    fn fsk_downlink_mapping() {
        let mut down = lora_downlink();
        {
            let lw = down
                .protocol_configuration
                .as_mut()
                .unwrap()
                .lorawan
                .as_mut()
                .unwrap();
            lw.modulation = lorawan::Modulation::Fsk as i32;
            lw.bit_rate = 50_000;
        }
        down.gateway_configuration
            .as_mut()
            .unwrap()
            .frequency_deviation = 25_000;

        let frame = downlink_to_gw(&down, "01", 1).unwrap();
        let tx_info = frame.items[0].tx_info.as_ref().unwrap();
        match tx_info.modulation.as_ref().unwrap().parameters.as_ref() {
            Some(gw::modulation::Parameters::Fsk(f)) => {
                assert_eq!(f.datarate, 50_000);
                assert_eq!(f.frequency_deviation, 25_000);
            }
            other => panic!("unexpected modulation: {:?}", other),
        }
    }
}
