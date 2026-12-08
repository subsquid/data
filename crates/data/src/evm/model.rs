use serde::Deserialize;
use sqd_primitives::{BlockNumber, DataMask, ItemIndex};

use crate::types::HexBytes;

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Withdrawal {
    pub address: HexBytes,
    pub amount: HexBytes,
    pub index: HexBytes,
    pub validator_index: HexBytes
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct BlockHeader {
    pub number: BlockNumber,
    pub hash: HexBytes,
    pub parent_hash: HexBytes,
    pub timestamp: i64,
    pub transactions_root: HexBytes,
    pub receipts_root: HexBytes,
    pub state_root: HexBytes,
    pub logs_bloom: HexBytes,
    pub sha3_uncles: HexBytes,
    pub extra_data: HexBytes,
    pub miner: HexBytes,
    pub nonce: Option<HexBytes>,
    pub mix_hash: Option<HexBytes>,
    pub size: u64,
    pub gas_limit: HexBytes,
    pub gas_used: HexBytes,
    pub difficulty: Option<HexBytes>,
    pub total_difficulty: Option<HexBytes>,
    pub base_fee_per_gas: Option<HexBytes>,
    pub uncles: Option<Vec<HexBytes>>,
    pub withdrawals: Option<Vec<Withdrawal>>,
    pub withdrawals_root: Option<HexBytes>,
    pub blob_gas_used: Option<HexBytes>,
    pub excess_blob_gas: Option<HexBytes>,
    pub parent_beacon_block_root: Option<HexBytes>,
    pub requests_hash: Option<HexBytes>,
    pub l1_block_number: Option<BlockNumber>,
    // Tempo-specific block header fields
    pub main_block_general_gas_limit: Option<HexBytes>,
    pub shared_gas_limit: Option<HexBytes>,
    pub timestamp_millis_part: Option<HexBytes>,
    // Avalanche-specific block header fields
    pub block_extra_data: Option<HexBytes>,
    pub block_gas_cost: Option<HexBytes>,
    pub ext_data_gas_used: Option<HexBytes>,
    pub ext_data_hash: Option<HexBytes>,
    pub min_delay_excess: Option<HexBytes>,
    pub timestamp_milliseconds: Option<HexBytes>,
    pub target_exponent: Option<HexBytes>,
    pub min_price_exponent: Option<HexBytes>,
    pub settled_height: Option<HexBytes>,
    pub settled_gas_unix: Option<HexBytes>,
    pub settled_gas_numerator: Option<HexBytes>,
    pub settled_excess: Option<HexBytes>
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct EIP7702Authorization {
    pub chain_id: HexBytes,
    pub address: HexBytes,
    #[serde(deserialize_with = "sqd_data_core::serde::decode_string")]
    pub nonce: u64,
    pub y_parity: u8,
    pub r: HexBytes,
    pub s: HexBytes
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct TempoCall {
    pub to: Option<HexBytes>,
    pub value: HexBytes,
    pub input: HexBytes
}

#[derive(Deserialize)]
#[serde(tag = "type")]
pub enum TempoPrimitiveSignature {
    #[serde(rename = "secp256k1", rename_all = "camelCase")]
    Secp256k1 {
        r: HexBytes,
        s: HexBytes,
        y_parity: Option<u8>,
        v: Option<u8>
    },
    #[serde(rename = "p256", rename_all = "camelCase")]
    P256 {
        r: HexBytes,
        s: HexBytes,
        pub_key_x: HexBytes,
        pub_key_y: HexBytes,
        pre_hash: bool
    },
    #[serde(rename = "webAuthn", rename_all = "camelCase")]
    WebAuthn {
        r: HexBytes,
        s: HexBytes,
        pub_key_x: HexBytes,
        pub_key_y: HexBytes,
        webauthn_data: HexBytes
    }
}

/// Tempo `AccountSignature`: a primitive signature or a configurable account quorum.
#[derive(Deserialize)]
#[serde(untagged)]
pub enum TempoAccountSignature {
    Primitive(TempoPrimitiveSignature),
    /// RLP hex without the 0x05 type byte, as the node sends it.
    ConfigurableAccount(HexBytes)
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct TempoKeychainSignature {
    pub user_address: HexBytes,
    pub signature: TempoAccountSignature,
    pub version: Option<String>
}

#[derive(Deserialize)]
#[serde(untagged)]
pub enum TempoSignature {
    Keychain(TempoKeychainSignature),
    Primitive(TempoPrimitiveSignature),
    /// RLP hex without the 0x05 type byte, as the node sends it.
    ConfigurableAccount(HexBytes)
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct TempoSignedAuthorization {
    pub chain_id: HexBytes,
    pub address: HexBytes,
    pub nonce: u64,
    pub signature: TempoSignature
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct TempoTokenLimit {
    pub token: HexBytes,
    pub limit: HexBytes
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct TempoSignedKeyAuthorization {
    pub chain_id: HexBytes,
    pub key_type: String,
    pub key_id: HexBytes,
    pub expiry: Option<HexBytes>,
    pub limits: Option<Vec<TempoTokenLimit>>,
    pub signature: TempoAccountSignature
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct TempoFeePayerSignature {
    pub v: u8,
    pub r: HexBytes,
    pub s: HexBytes
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct AccessListItem {
    pub address: HexBytes,
    pub storage_keys: Vec<HexBytes>
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Transaction {
    pub transaction_index: ItemIndex,
    pub hash: HexBytes,
    pub nonce: u64,
    pub from: HexBytes,
    pub to: Option<HexBytes>,
    // Optional for Tempo 0x76 transactions which use batched `calls` instead
    pub input: Option<HexBytes>,
    // Optional for Tempo 0x76 transactions which use batched `calls`
    pub value: Option<HexBytes>,
    #[serde(rename = "type")]
    pub r#type: Option<u64>,
    pub gas: HexBytes,
    pub gas_price: Option<HexBytes>,
    pub max_fee_per_gas: Option<HexBytes>,
    pub max_priority_fee_per_gas: Option<HexBytes>,
    pub v: Option<HexBytes>,
    pub r: Option<HexBytes>,
    pub s: Option<HexBytes>,
    pub y_parity: Option<u8>,
    pub access_list: Option<Vec<AccessListItem>>,
    pub chain_id: Option<u64>,
    pub max_fee_per_blob_gas: Option<HexBytes>,

    pub blob_versioned_hashes: Option<Vec<HexBytes>>,
    pub authorization_list: Option<Vec<EIP7702Authorization>>,

    // Tempo 0x76 transaction fields
    pub calls: Option<Vec<TempoCall>>,
    pub nonce_key: Option<HexBytes>,
    pub fee_token: Option<HexBytes>,
    pub fee_payer_signature: Option<TempoFeePayerSignature>,
    pub signature: Option<TempoSignature>,
    pub valid_before: Option<HexBytes>,
    pub valid_after: Option<HexBytes>,
    pub aa_authorization_list: Option<Vec<TempoSignedAuthorization>>,
    pub key_authorization: Option<TempoSignedKeyAuthorization>,

    pub contract_address: Option<HexBytes>,
    pub cumulative_gas_used: HexBytes,
    pub effective_gas_price: Option<HexBytes>,
    pub gas_used: HexBytes,
    pub logs_bloom: HexBytes,
    pub status: Option<u8>,
    pub blob_gas_used: Option<HexBytes>,
    pub blob_gas_price: Option<HexBytes>,

    pub l1_base_fee_scalar: Option<u64>,
    pub l1_blob_base_fee: Option<HexBytes>,
    pub l1_blob_base_fee_scalar: Option<u64>,
    pub l1_fee: Option<HexBytes>,
    pub l1_fee_scalar: Option<f64>,
    pub l1_gas_price: Option<HexBytes>,
    pub l1_gas_used: Option<HexBytes>
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Log {
    pub log_index: ItemIndex,
    pub transaction_index: ItemIndex,
    pub transaction_hash: HexBytes,
    pub address: HexBytes,
    pub data: HexBytes,
    pub topics: Vec<HexBytes>
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct TraceActionCreate {
    pub from: HexBytes,
    pub value: Option<HexBytes>,
    pub gas: HexBytes,
    pub init: HexBytes,
    pub creation_method: Option<String>
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct TraceActionCall {
    pub from: HexBytes,
    pub to: HexBytes,
    pub value: Option<HexBytes>,
    pub gas: HexBytes,
    pub input: HexBytes,
    pub call_type: String
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct TraceActionReward {
    pub author: HexBytes,
    pub value: HexBytes,
    pub reward_type: String
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct TraceActionSelfDestruct {
    pub address: Option<HexBytes>,
    pub refund_address: HexBytes,
    pub balance: Option<HexBytes>
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct TraceResultCreate {
    pub gas_used: HexBytes,
    pub code: Option<HexBytes>,
    pub address: Option<HexBytes>
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct TraceResultCall {
    pub gas_used: Option<HexBytes>,
    pub output: Option<HexBytes>
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Trace {
    pub transaction_index: u32,
    pub trace_address: Vec<u32>,
    pub subtraces: u32,
    pub error: Option<String>,
    pub revert_reason: Option<String>,
    #[serde(flatten)]
    pub op: TraceOp
}

#[derive(Deserialize)]
#[serde(tag = "type")]
pub enum TraceOp {
    #[serde(rename = "create")]
    Create {
        action: TraceActionCreate,
        result: Option<TraceResultCreate>
    },
    #[serde(rename = "call")]
    Call {
        action: TraceActionCall,
        result: Option<TraceResultCall>
    },
    #[serde(rename = "selfdestruct")]
    SelfDestruct { action: TraceActionSelfDestruct },
    #[serde(rename = "reward")]
    Reward { action: TraceActionReward }
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct StateDiff {
    pub transaction_index: ItemIndex,
    pub address: HexBytes,
    pub key: String,
    pub kind: String,
    pub prev: Option<HexBytes>,
    pub next: Option<HexBytes>
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Block {
    pub header: BlockHeader,
    pub transactions: Vec<Transaction>,
    pub logs: Option<Vec<Log>>,
    pub traces: Option<Vec<Trace>>,
    pub state_diffs: Option<Vec<StateDiff>>
}

impl sqd_primitives::Block for Block {
    fn number(&self) -> BlockNumber {
        self.header.number
    }

    fn hash(&self) -> &str {
        &self.header.hash
    }

    fn parent_number(&self) -> BlockNumber {
        self.header.number.saturating_sub(1)
    }

    fn parent_hash(&self) -> &str {
        &self.header.parent_hash
    }

    fn timestamp(&self) -> Option<i64> {
        // saturate: an absurd source value must not panic (debug) or wrap into a plausible date
        Some(self.header.timestamp.saturating_mul(1000))
    }

    fn data_availability_mask(&self) -> DataMask {
        let mut mask = DataMask::default();
        if self.logs.is_some() {
            mask.set(0)
        }
        if self.traces.is_some() {
            mask.set(1)
        }
        if self.state_diffs.is_some() {
            mask.set(2)
        }
        mask
    }

    fn has_data(mask: DataMask, name: &str) -> bool {
        match name {
            "logs" => mask.get(0),
            "traces" => mask.get(1),
            "statediffs" => mask.get(2),
            _ => true
        }
    }
}
