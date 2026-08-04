//! Hand-written prost types for the TTN v2 gateway protocol.
//!
//! Field tags are wire-exact to the protobuf-c descriptor tables in
//! kersing/ttn-gateway-connector (the code running on the commissioned
//! gateways). See proto/README.md; keep proto/ttn/*.proto in sync.

pub mod lorawan {
    #[derive(Clone, Copy, Debug, PartialEq, Eq, ::prost::Enumeration)]
    #[repr(i32)]
    pub enum Modulation {
        Lora = 0,
        Fsk = 1,
    }

    #[derive(Clone, PartialEq, ::prost::Message)]
    pub struct Metadata {
        #[prost(enumeration = "Modulation", tag = "11")]
        pub modulation: i32,
        #[prost(string, tag = "12")]
        pub data_rate: ::prost::alloc::string::String,
        #[prost(uint32, tag = "13")]
        pub bit_rate: u32,
        #[prost(string, tag = "14")]
        pub coding_rate: ::prost::alloc::string::String,
        #[prost(uint32, tag = "15")]
        pub f_cnt: u32,
    }

    #[derive(Clone, PartialEq, ::prost::Message)]
    pub struct TxConfiguration {
        #[prost(enumeration = "Modulation", tag = "11")]
        pub modulation: i32,
        #[prost(string, tag = "12")]
        pub data_rate: ::prost::alloc::string::String,
        #[prost(uint32, tag = "13")]
        pub bit_rate: u32,
        #[prost(string, tag = "14")]
        pub coding_rate: ::prost::alloc::string::String,
        #[prost(uint32, tag = "15")]
        pub f_cnt: u32,
    }
}

pub mod protocol {
    // Upstream declares single-member oneofs; an optional message field with
    // the same tag is wire-identical.
    #[derive(Clone, PartialEq, ::prost::Message)]
    pub struct RxMetadata {
        #[prost(message, optional, tag = "1")]
        pub lorawan: ::core::option::Option<super::lorawan::Metadata>,
    }

    #[derive(Clone, PartialEq, ::prost::Message)]
    pub struct TxConfiguration {
        #[prost(message, optional, tag = "1")]
        pub lorawan: ::core::option::Option<super::lorawan::TxConfiguration>,
    }
}

pub mod gateway {
    #[derive(Clone, PartialEq, ::prost::Message)]
    pub struct GpsMetadata {
        #[prost(int64, tag = "1")]
        pub time: i64,
        #[prost(float, tag = "2")]
        pub latitude: f32,
        #[prost(float, tag = "3")]
        pub longitude: f32,
        #[prost(int32, tag = "4")]
        pub altitude: i32,
    }

    #[derive(Clone, PartialEq, ::prost::Message)]
    pub struct RxMetadata {
        #[prost(string, tag = "1")]
        pub gateway_id: ::prost::alloc::string::String,
        #[prost(bool, tag = "2")]
        pub gateway_trusted: bool,
        #[prost(uint32, tag = "11")]
        pub timestamp: u32,
        #[prost(int64, tag = "12")]
        pub time: i64,
        #[prost(bytes = "vec", tag = "13")]
        pub encrypted_time: ::prost::alloc::vec::Vec<u8>,
        #[prost(uint32, tag = "21")]
        pub rf_chain: u32,
        #[prost(uint32, tag = "22")]
        pub channel: u32,
        #[prost(uint64, tag = "31")]
        pub frequency: u64,
        #[prost(float, tag = "32")]
        pub rssi: f32,
        #[prost(float, tag = "33")]
        pub snr: f32,
        #[prost(message, optional, tag = "41")]
        pub gps: ::core::option::Option<GpsMetadata>,
    }

    #[derive(Clone, PartialEq, ::prost::Message)]
    pub struct TxConfiguration {
        #[prost(uint32, tag = "11")]
        pub timestamp: u32,
        #[prost(uint32, tag = "21")]
        pub rf_chain: u32,
        #[prost(uint64, tag = "22")]
        pub frequency: u64,
        #[prost(int32, tag = "23")]
        pub power: i32,
        #[prost(bool, tag = "31")]
        pub polarization_inversion: bool,
        #[prost(uint32, tag = "32")]
        pub frequency_deviation: u32,
    }

    #[derive(Clone, PartialEq, ::prost::Message)]
    pub struct Status {
        #[prost(uint32, tag = "1")]
        pub timestamp: u32,
        #[prost(int64, tag = "2")]
        pub time: i64,
        #[prost(bool, tag = "3")]
        pub gateway_trusted: bool,
        #[prost(int64, tag = "4")]
        pub boot_time: i64,
        #[prost(string, repeated, tag = "11")]
        pub ip: ::prost::alloc::vec::Vec<::prost::alloc::string::String>,
        #[prost(string, tag = "12")]
        pub platform: ::prost::alloc::string::String,
        #[prost(string, tag = "13")]
        pub contact_email: ::prost::alloc::string::String,
        #[prost(string, tag = "14")]
        pub description: ::prost::alloc::string::String,
        #[prost(string, tag = "15")]
        pub frequency_plan: ::prost::alloc::string::String,
        #[prost(string, tag = "16")]
        pub bridge: ::prost::alloc::string::String,
        #[prost(string, tag = "17")]
        pub router: ::prost::alloc::string::String,
        #[prost(uint32, tag = "18")]
        pub fpga: u32,
        #[prost(uint32, tag = "19")]
        pub dsp: u32,
        #[prost(string, tag = "20")]
        pub hal: ::prost::alloc::string::String,
        #[prost(message, optional, tag = "21")]
        pub gps: ::core::option::Option<GpsMetadata>,
        #[prost(uint32, tag = "31")]
        pub rtt: u32,
        #[prost(uint32, tag = "41")]
        pub rx_in: u32,
        #[prost(uint32, tag = "42")]
        pub rx_ok: u32,
        #[prost(uint32, tag = "43")]
        pub tx_in: u32,
        #[prost(uint32, tag = "44")]
        pub tx_ok: u32,
        #[prost(uint32, tag = "45")]
        pub lm_ok: u32,
        #[prost(uint32, tag = "46")]
        pub lm_st: u32,
        #[prost(uint32, tag = "47")]
        pub lm_nw: u32,
        #[prost(uint32, tag = "48")]
        pub l_pps: u32,
        #[prost(message, optional, tag = "51")]
        pub os: ::core::option::Option<status::OsMetrics>,
        #[prost(string, repeated, tag = "52")]
        pub messages: ::prost::alloc::vec::Vec<::prost::alloc::string::String>,
    }

    pub mod status {
        #[derive(Clone, PartialEq, ::prost::Message)]
        pub struct OsMetrics {
            #[prost(float, tag = "1")]
            pub load_1: f32,
            #[prost(float, tag = "2")]
            pub load_5: f32,
            #[prost(float, tag = "3")]
            pub load_15: f32,
            #[prost(float, tag = "11")]
            pub cpu_percentage: f32,
            #[prost(float, tag = "21")]
            pub memory_percentage: f32,
            #[prost(float, tag = "31")]
            pub temperature: f32,
        }
    }
}

pub mod router {
    #[derive(Clone, PartialEq, ::prost::Message)]
    pub struct UplinkMessage {
        #[prost(bytes = "vec", tag = "1")]
        pub payload: ::prost::alloc::vec::Vec<u8>,
        #[prost(message, optional, tag = "11")]
        pub protocol_metadata: ::core::option::Option<super::protocol::RxMetadata>,
        #[prost(message, optional, tag = "12")]
        pub gateway_metadata: ::core::option::Option<super::gateway::RxMetadata>,
    }

    #[derive(Clone, PartialEq, ::prost::Message)]
    pub struct DownlinkMessage {
        #[prost(bytes = "vec", tag = "1")]
        pub payload: ::prost::alloc::vec::Vec<u8>,
        #[prost(message, optional, tag = "11")]
        pub protocol_configuration: ::core::option::Option<super::protocol::TxConfiguration>,
        #[prost(message, optional, tag = "12")]
        pub gateway_configuration: ::core::option::Option<super::gateway::TxConfiguration>,
    }
}

pub mod types {
    #[derive(Clone, PartialEq, ::prost::Message)]
    pub struct ConnectMessage {
        #[prost(string, tag = "1")]
        pub id: ::prost::alloc::string::String,
        #[prost(string, tag = "3")]
        pub key: ::prost::alloc::string::String,
    }

    #[derive(Clone, PartialEq, ::prost::Message)]
    pub struct DisconnectMessage {
        #[prost(string, tag = "1")]
        pub id: ::prost::alloc::string::String,
        #[prost(string, tag = "3")]
        pub key: ::prost::alloc::string::String,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use prost::Message;

    #[test]
    fn connect_message_wire_format() {
        let msg = types::ConnectMessage {
            id: "gw".into(),
            key: "k".into(),
        };
        // field 1 (string): 0x0A len bytes; field 3 (string): 0x1A len bytes
        assert_eq!(msg.encode_to_vec(), vec![0x0A, 2, b'g', b'w', 0x1A, 1, b'k']);
    }

    #[test]
    fn gateway_rx_metadata_tags() {
        let m = gateway::RxMetadata {
            timestamp: 1,
            ..Default::default()
        };
        // field 11, varint => key = 11<<3 = 88 = 0x58
        assert_eq!(m.encode_to_vec(), vec![0x58, 1]);

        let m = gateway::RxMetadata {
            frequency: 1,
            ..Default::default()
        };
        // field 31, varint => key = 31<<3 = 248 = 0xF8, 0x01 (two-byte key)
        assert_eq!(m.encode_to_vec(), vec![0xF8, 0x01, 1]);
    }
}
