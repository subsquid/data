//! Pins the instruction columns that `SolanaChunkBuilder` derives from base58 instruction data:
//! the `d1`..`d16` discriminator prefixes, `b9` and `data_size`, for data of every length class,
//! in a block with enough instructions that any parallel decoding has to split the work.
//! The expected values come from a full `bs58` decode here, independent of the builder.

use std::{
    collections::{BTreeMap, HashMap},
    hash::{DefaultHasher, Hash, Hasher},
    io::BufRead
};

use arrow::{
    array::{Array, AsArray, RecordBatch},
    datatypes::{UInt16Type, UInt32Type, UInt64Type, UInt8Type}
};
use serde_json::{json, Value};
use sqd_data::solana::{model::Block, tables::SolanaChunkBuilder};
use sqd_data_core::BlockChunkBuilder;

const ACCOUNTS: [&str; 3] = [
    "11111111111111111111111111111111",
    "TokenkegQfeZyiNwAJbNbGKPFXCWuBvf9Ss623VQ5DA",
    "ComputeBudget111111111111111111111111111111"
];

/// Lengths around every discriminator width, plus long data where base58 decoding is costly.
/// 3910 bytes encode to the longest instruction data seen on mainnet, about 5340 symbols.
const DATA_LENGTHS: [usize; 15] = [0, 1, 2, 3, 4, 7, 8, 9, 15, 16, 17, 40, 300, 3000, 3910];

/// The 8-byte Anchor event discriminator, the prefix the builder's `b9` branch looks for.
const ANCHOR_EVENT_DISCRIMINATOR: [u8; 8] = [0xe4, 0x45, 0xa5, 0x2e, 0x51, 0xcb, 0x9a, 0x1d];

fn instruction_data(index: usize) -> Vec<u8> {
    if index % 25 == 0 {
        // Anchor event data: the discriminator, then bytes 8.. including the `b9` byte.
        let mut data = ANCHOR_EVENT_DISCRIMINATOR.to_vec();
        data.extend((0..(index % 40 + 2)).map(|i| (index + i) as u8));
        return data;
    }
    let len = DATA_LENGTHS[index % DATA_LENGTHS.len()];
    if index % 25 == 12 {
        // Leading zero bytes encode as leading '1' symbols, outside the base58 integer. Every
        // fifth such input is all zeros, the rest continue with ordinary bytes.
        let mut data = vec![0; 1 + (index / 25) % 20];
        if (index / 25) % 5 != 0 {
            data.extend(pseudo_random_bytes(index, len));
        }
        return data;
    }
    pseudo_random_bytes(index, len)
}

fn pseudo_random_bytes(index: usize, len: usize) -> Vec<u8> {
    // Deterministic bytes that differ per instruction, so every data string is unique.
    let mut state = (index as u64 + 1).wrapping_mul(0x9e37_79b9_7f4a_7c15);
    (0..len)
        .map(|_| {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            (state >> 24) as u8
        })
        .collect()
}

fn instruction_json(index: usize, data: &str) -> Value {
    json!({
        "transactionIndex": 0,
        "instructionAddress": [index],
        "programId": index % ACCOUNTS.len(),
        "accounts": [0, 1],
        "data": data,
        "isCommitted": true,
        "hasDroppedLogMessages": false
    })
}

fn block_json(instructions: Vec<Value>) -> Value {
    json!({
        "header": {
            "number": 1000,
            "hash": "4sGjMW1sUnHzSxGspuhpqLDx6wiyjNtZAMdL4VZHirAn",
            "parentNumber": 999,
            "parentHash": "8yGxUz1gpgBnxw2TL1Fb8LmXPcK2usaoLp6BVhjNXKBr",
            "height": 900,
            "timestamp": 1_700_000_000
        },
        "transactions": [{
            "transactionIndex": 0,
            "version": "legacy",
            "accountKeys": [0, 1, 2],
            "addressTableLookups": [],
            "numReadonlySignedAccounts": 0,
            "numReadonlyUnsignedAccounts": 1,
            "numRequiredSignatures": 1,
            "recentBlockhash": "8yGxUz1gpgBnxw2TL1Fb8LmXPcK2usaoLp6BVhjNXKBr",
            "signatures": ["5VERv8NMvzbJMEkV8xnrLkEaWRtSz9CosKDYjCJjBRnbJLgp8uirBgmQpjKhoR4tjF3ZpRzrFmBV6UjKdiSZkQUW"],
            "err": null,
            "fee": "5000",
            "loadedAddresses": {"readonly": [], "writable": []},
            "hasDroppedLogMessages": false
        }],
        "instructions": instructions,
        "logs": [],
        "balances": [],
        "tokenBalances": [],
        "rewards": [],
        "accounts": ACCOUNTS
    })
}

fn build_instructions_table(blocks: &[Block]) -> anyhow::Result<RecordBatch> {
    let mut builder = SolanaChunkBuilder::new();
    for block in blocks {
        builder.push(block)?;
    }
    let mut chunk = builder.prepare_in_memory()?;
    let table = chunk.get_mut("instructions").expect("instructions table");
    table.read_record_batch(0, table.num_rows())
}

fn column<'a>(batch: &'a RecordBatch, name: &str) -> &'a dyn Array {
    batch
        .column_by_name(name)
        .unwrap_or_else(|| panic!("no column {name}"))
        .as_ref()
}

fn string_values(array: &dyn Array) -> Vec<String> {
    if let Some(a) = array.as_string_opt::<i32>() {
        return a.iter().map(|v| v.unwrap().to_string()).collect();
    }
    let a = array.as_string::<i64>();
    a.iter().map(|v| v.unwrap().to_string()).collect()
}

fn fixed_binary(array: &dyn Array, row: usize) -> Option<Vec<u8>> {
    let a = array.as_fixed_size_binary();
    a.is_valid(row).then(|| a.value(row).to_vec())
}

macro_rules! primitive {
    ($array:expr, $ty:ty, $row:expr) => {{
        let a = $array.as_primitive::<$ty>();
        a.is_valid($row).then(|| a.value($row))
    }};
}

#[test]
fn discriminator_columns_match_a_full_decode_for_every_instruction() {
    const COUNT: usize = 500;
    let mut expected: HashMap<String, Vec<u8>> = HashMap::new();
    let instructions = (0..COUNT)
        .map(|i| {
            let bytes = instruction_data(i);
            let data = bs58::encode(&bytes).into_string();
            let json = instruction_json(i, &data);
            expected.insert(data, bytes);
            json
        })
        .collect();
    let block: Block = serde_json::from_value(block_json(instructions)).unwrap();

    let batch = build_instructions_table(&[block]).unwrap();
    assert_eq!(batch.num_rows(), COUNT);
    assert_eq!(
        expected
            .values()
            .filter(|b| b.starts_with(&ANCHOR_EVENT_DISCRIMINATOR))
            .count(),
        COUNT / 25,
        "the input must include Anchor event data for the b9 branch"
    );
    assert!(
        expected.values().filter(|b| b.first() == Some(&0)).count() >= COUNT / 25,
        "the input must include data with leading zero bytes"
    );
    assert!(
        expected.values().any(|b| b.len() == 3910),
        "the input must include the longest instruction data"
    );

    let data = string_values(column(&batch, "data"));
    for (row, data) in data.iter().enumerate() {
        let bytes = &expected[data];
        let prefix = |n: usize| bytes.get(..n).map(|s| s.to_vec());

        assert_eq!(primitive!(column(&batch, "d1"), UInt8Type, row), bytes.first().copied());
        assert_eq!(
            primitive!(column(&batch, "d2"), UInt16Type, row),
            prefix(2).map(|s| u16::from_be_bytes(s.try_into().unwrap()))
        );
        assert_eq!(
            primitive!(column(&batch, "d4"), UInt32Type, row),
            prefix(4).map(|s| u32::from_be_bytes(s.try_into().unwrap()))
        );
        assert_eq!(
            primitive!(column(&batch, "d8"), UInt64Type, row),
            prefix(8).map(|s| u64::from_be_bytes(s.try_into().unwrap()))
        );
        for n in [3, 5, 6, 7, 9, 10, 11, 12, 13, 14, 15, 16] {
            assert_eq!(
                fixed_binary(column(&batch, &format!("d{n}")), row),
                prefix(n),
                "d{n}, row {row}"
            );
        }
        // Known defect, pinned on purpose: the builder compares the 8 decoded bytes with the
        // 16-character string "e445a52e51cb9a1d", which never matches, so `b9` is null even for
        // the Anchor event discriminator rows. A fix of that comparison must update this check.
        assert_eq!(primitive!(column(&batch, "b9"), UInt8Type, row), None);
        assert_eq!(
            primitive!(column(&batch, "data_size"), UInt64Type, row),
            Some(data.len() as u64)
        );
    }
}

#[test]
fn invalid_base58_instruction_data_fails_the_block() {
    let mut instructions: Vec<Value> = (0..50)
        .map(|i| instruction_json(i, &bs58::encode(instruction_data(i)).into_string()))
        .collect();
    // '0' is not in the base58 alphabet.
    instructions[37] = instruction_json(37, "0invalid");
    let block: Block = serde_json::from_value(block_json(instructions)).unwrap();

    let mut builder = SolanaChunkBuilder::new();
    let err = builder.push(&block).expect_err("push must fail");
    assert!(
        format!("{err:#}").contains("failed to decode instruction data"),
        "unexpected error: {err:#}"
    );
}

#[test]
fn invalid_base58_symbol_late_in_long_instruction_data_fails_the_block() {
    // Only the first 16 bytes feed the columns, but a bad symbol anywhere must still fail the
    // block: at the end of the string, and well past the symbols those bytes depend on.
    for position in [5339, 100] {
        let mut data = bs58::encode(pseudo_random_bytes(7, 3910)).into_string();
        assert_eq!(data.len(), 5340);
        data.replace_range(position..position + 1, "0");
        let mut instructions: Vec<Value> = (0..50)
            .map(|i| instruction_json(i, &bs58::encode(instruction_data(i)).into_string()))
            .collect();
        instructions[37] = instruction_json(37, &data);
        let block: Block = serde_json::from_value(block_json(instructions)).unwrap();

        let mut builder = SolanaChunkBuilder::new();
        let err = builder.push(&block).expect_err("push must fail");
        assert!(
            format!("{err:#}").contains("failed to decode instruction data"),
            "symbol at {position}: unexpected error: {err:#}"
        );
    }
}

/// Replay check for real blocks: prints a digest of every table built from the JSON lines in
/// `$SOLANA_BLOCKS_JSONL`. Run before and after a builder change; the digests must match.
#[test]
#[ignore]
fn digest_of_real_blocks() {
    let path = std::env::var("SOLANA_BLOCKS_JSONL").expect("SOLANA_BLOCKS_JSONL");
    let file = std::io::BufReader::new(std::fs::File::open(path).unwrap());
    let blocks: Vec<Block> = file
        .lines()
        .map(|line| serde_json::from_str(&line.unwrap()).unwrap())
        .collect();

    let mut builder = SolanaChunkBuilder::new();
    let started = std::time::Instant::now();
    for block in &blocks {
        builder.push(block).unwrap();
    }
    let push_time = started.elapsed();
    let mut chunk = builder.prepare_in_memory().unwrap();

    let mut digests = BTreeMap::new();
    for (name, table) in chunk.iter_mut() {
        let batch = table.read_record_batch(0, table.num_rows()).unwrap();
        let mut hasher = DefaultHasher::new();
        format!("{batch:?}").hash(&mut hasher);
        digests.insert(name.to_string(), (batch.num_rows(), hasher.finish()));
    }
    println!("blocks={} push={:?}", blocks.len(), push_time);
    for (name, (rows, digest)) in digests {
        println!("DIGEST {name} rows={rows} {digest:016x}");
    }
}
