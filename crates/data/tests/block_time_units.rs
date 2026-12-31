//! Pins the unit of `Block::timestamp` for every network kind: Unix milliseconds, whatever the
//! source sends. EVM, Solana and Bitcoin sources send seconds; Tron and both Hyperliquid kinds
//! send milliseconds. The archive writer compares block times with each other and with its clock
//! in this unit.

use serde::de::DeserializeOwned;
use serde_json::{json, Value};
use sqd_primitives::Block;

fn timestamp<B: Block + DeserializeOwned>(block: Value) -> Option<i64> {
    serde_json::from_value::<B>(block).unwrap().timestamp()
}

#[test]
fn evm_seconds_become_milliseconds() {
    let block = json!({
        "header": {
            "number": 1,
            "hash": "0x01",
            "parentHash": "0x00",
            "timestamp": 1_438_269_988,
            "transactionsRoot": "0x02",
            "receiptsRoot": "0x03",
            "stateRoot": "0x04",
            "logsBloom": "0x00",
            "sha3Uncles": "0x05",
            "extraData": "0x",
            "miner": "0x06",
            "size": 1000,
            "gasLimit": "0x1",
            "gasUsed": "0x0"
        },
        "transactions": []
    });
    assert_eq!(timestamp::<sqd_data::evm::model::Block>(block), Some(1_438_269_988_000));
}

#[test]
fn solana_seconds_become_milliseconds_and_an_absent_time_stays_absent() {
    let block = |time: Value| {
        json!({
            "header": {
                "number": 2,
                "hash": "2",
                "parentNumber": 1,
                "parentHash": "1",
                "height": 2,
                "timestamp": time
            },
            "transactions": [],
            "instructions": [],
            "logs": [],
            "balances": [],
            "tokenBalances": [],
            "rewards": [],
            "accounts": []
        })
    };
    assert_eq!(
        timestamp::<sqd_data::solana::model::Block>(block(json!(1_700_000_000))),
        Some(1_700_000_000_000)
    );
    assert_eq!(timestamp::<sqd_data::solana::model::Block>(block(Value::Null)), None);
}

#[test]
fn bitcoin_seconds_become_milliseconds() {
    let block = json!({
        "header": {
            "number": 0,
            "hash": "0x01",
            "parentHash": "0x00",
            "timestamp": 1_231_006_505u32,
            "medianTime": 1_231_006_505u32,
            "version": 1,
            "merkleRoot": "0x02",
            "nonce": 2_083_236_893u32,
            "target": "0x03",
            "bits": "0x1d00ffff",
            "difficulty": 1.0,
            "chainWork": "0x04",
            "strippedSize": 285,
            "size": 285,
            "weight": 1140
        },
        "transactions": []
    });
    assert_eq!(
        timestamp::<sqd_data::bitcoin::model::Block>(block),
        Some(1_231_006_505_000)
    );
}

#[test]
fn tron_milliseconds_stay_milliseconds() {
    let block = json!({
        "header": {
            "height": 1,
            "hash": "0x01",
            "parentHash": "0x00",
            "txTrieRoot": "0x02",
            "timestamp": 1_529_891_469_000i64,
            "witnessAddress": "0x03"
        },
        "transactions": [],
        "logs": [],
        "internalTransactions": []
    });
    assert_eq!(
        timestamp::<sqd_data::tron::model::Block>(block),
        Some(1_529_891_469_000)
    );
}

#[test]
fn hyperliquid_fills_milliseconds_stay_milliseconds() {
    let block = json!({
        "header": {"number": 1, "hash": "0x01", "parentHash": "0x00", "timestamp": 1_767_000_000_123i64},
        "fills": []
    });
    assert_eq!(
        timestamp::<sqd_data::hyperliquid_fills::model::Block>(block),
        Some(1_767_000_000_123)
    );
}

#[test]
fn hyperliquid_replica_cmds_milliseconds_stay_milliseconds() {
    let block = json!({
        "header": {
            "height": 1,
            "hash": "0x01",
            "parentHash": "0x00",
            "round": 10,
            "parentRound": 9,
            "proposer": "0x02",
            "timestamp": 1_767_000_000_123i64,
            "hardfork": {"version": 1, "round": 1}
        },
        "actions": []
    });
    assert_eq!(
        timestamp::<sqd_data::hyperliquid_replica_cmds::model::Block>(block),
        Some(1_767_000_000_123)
    );
}
