use anyhow::Context;
use sqd_array::builder::{
    BooleanBuilder, FixedSizeBinaryBuilder, StringBuilder, UInt16Builder, UInt32Builder, UInt64Builder, UInt8Builder
};
use sqd_bloom_filter::BloomFilter;
use sqd_data_core::table_builder;

use crate::solana::{
    model::{AccountIndex, Block, Instruction},
    tables::common::{AccountListBuilder, Base58Builder, InstructionAddressListBuilder}
};

const ACCOUNT_BLOOM_BYTES: usize = 64;
const ACCOUNT_BLOOM_NUM_HASHES: usize = 7;

table_builder! {
    InstructionBuilder {
        block_number: UInt64Builder,
        transaction_index: UInt32Builder,
        instruction_address: InstructionAddressListBuilder,
        program_id: Base58Builder,
        data: Base58Builder,
        a0: Base58Builder,
        a1: Base58Builder,
        a2: Base58Builder,
        a3: Base58Builder,
        a4: Base58Builder,
        a5: Base58Builder,
        a6: Base58Builder,
        a7: Base58Builder,
        a8: Base58Builder,
        a9: Base58Builder,
        a10: Base58Builder,
        a11: Base58Builder,
        a12: Base58Builder,
        a13: Base58Builder,
        a14: Base58Builder,
        a15: Base58Builder,
        rest_accounts: AccountListBuilder,
        accounts_bloom: FixedSizeBinaryBuilder = FixedSizeBinaryBuilder::new(ACCOUNT_BLOOM_BYTES, 0),

        compute_units_consumed: UInt64Builder,
        error: StringBuilder,
        is_committed: BooleanBuilder,
        has_dropped_log_messages: BooleanBuilder,

        d1: UInt8Builder,
        d2: UInt16Builder,
        d3: FixedSizeBinaryBuilder = FixedSizeBinaryBuilder::new(3, 0),
        d4: UInt32Builder,
        d5: FixedSizeBinaryBuilder = FixedSizeBinaryBuilder::new(5, 0),
        d6: FixedSizeBinaryBuilder = FixedSizeBinaryBuilder::new(6, 0),
        d7: FixedSizeBinaryBuilder = FixedSizeBinaryBuilder::new(7, 0),
        d8: UInt64Builder,
        d9: FixedSizeBinaryBuilder = FixedSizeBinaryBuilder::new(9, 0),
        d10: FixedSizeBinaryBuilder = FixedSizeBinaryBuilder::new(10, 0),
        d11: FixedSizeBinaryBuilder = FixedSizeBinaryBuilder::new(11, 0),
        d12: FixedSizeBinaryBuilder = FixedSizeBinaryBuilder::new(12, 0),
        d13: FixedSizeBinaryBuilder = FixedSizeBinaryBuilder::new(13, 0),
        d14: FixedSizeBinaryBuilder = FixedSizeBinaryBuilder::new(14, 0),
        d15: FixedSizeBinaryBuilder = FixedSizeBinaryBuilder::new(15, 0),
        d16: FixedSizeBinaryBuilder = FixedSizeBinaryBuilder::new(16, 0),

        b9: UInt8Builder,

        accounts_size: UInt64Builder,
        data_size: UInt64Builder,
    }

    description(d) {
        d.downcast.block_number = vec!["block_number"];
        d.downcast.item_index = vec!["transaction_index", "instruction_address"];
        d.sort_key = vec![
            "program_id",
            "d1",
            "b9",
            "block_number",
            "transaction_index"
        ];
        d.options.add_stats("d1");
        d.options.add_stats("d2");
        d.options.add_stats("d3");
        d.options.add_stats("d4");
        d.options.add_stats("d5");
        d.options.add_stats("d6");
        d.options.add_stats("d7");
        d.options.add_stats("d8");
        d.options.add_stats("d9");
        d.options.add_stats("d10");
        d.options.add_stats("d11");
        d.options.add_stats("d12");
        d.options.add_stats("d13");
        d.options.add_stats("d14");
        d.options.add_stats("d15");
        d.options.add_stats("d16");
        d.options.add_stats("program_id");
        d.options.add_stats("block_number");
        d.options.use_dictionary("program_id");
        d.options.use_dictionary("a0");
        d.options.use_dictionary("a1");
        d.options.use_dictionary("a2");
        d.options.use_dictionary("a3");
        d.options.use_dictionary("a4");
        d.options.use_dictionary("a5");
        d.options.use_dictionary("a6");
        d.options.use_dictionary("a8");
        d.options.use_dictionary("a9");
        d.options.use_dictionary("a10");
        d.options.use_dictionary("a11");
        d.options.use_dictionary("a12");
        d.options.use_dictionary("a13");
        d.options.use_dictionary("a14");
        d.options.use_dictionary("a15");
        d.options.use_dictionary("rest_accounts.list.element");
        d.options.row_group_size = 20_000;
    }
}

impl InstructionBuilder {
    pub fn push(&mut self, block: &Block, row: &Instruction) -> anyhow::Result<()> {
        self.push_decoded(block, row, decode_discriminator_bytes(row))
    }

    /// `data` is `decode_discriminator_bytes(row)`. Its error comes after the account errors, as in `push`.
    pub(super) fn push_decoded(
        &mut self,
        block: &Block,
        row: &Instruction,
        data: anyhow::Result<DiscriminatorBytes>
    ) -> anyhow::Result<()> {
        self.block_number.append(block.header.number);
        self.transaction_index.append(row.transaction_index);

        for address in &row.instruction_address {
            self.instruction_address.values().append(*address);
        }
        self.instruction_address.append();

        self.program_id.append(block.get_account(row.program_id)?);
        self.data.append(&row.data);
        self.data_size.append(row.data.len() as u64);
        self.a0
            .append_option(row.accounts.first().map(|i| block.get_account(*i)).transpose()?);
        self.a1
            .append_option(row.accounts.get(1).map(|i| block.get_account(*i)).transpose()?);
        self.a2
            .append_option(row.accounts.get(2).map(|i| block.get_account(*i)).transpose()?);
        self.a3
            .append_option(row.accounts.get(3).map(|i| block.get_account(*i)).transpose()?);
        self.a4
            .append_option(row.accounts.get(4).map(|i| block.get_account(*i)).transpose()?);
        self.a5
            .append_option(row.accounts.get(5).map(|i| block.get_account(*i)).transpose()?);
        self.a6
            .append_option(row.accounts.get(6).map(|i| block.get_account(*i)).transpose()?);
        self.a7
            .append_option(row.accounts.get(7).map(|i| block.get_account(*i)).transpose()?);
        self.a8
            .append_option(row.accounts.get(8).map(|i| block.get_account(*i)).transpose()?);
        self.a9
            .append_option(row.accounts.get(9).map(|i| block.get_account(*i)).transpose()?);
        self.a10
            .append_option(row.accounts.get(10).map(|i| block.get_account(*i)).transpose()?);
        self.a11
            .append_option(row.accounts.get(11).map(|i| block.get_account(*i)).transpose()?);
        self.a12
            .append_option(row.accounts.get(12).map(|i| block.get_account(*i)).transpose()?);
        self.a13
            .append_option(row.accounts.get(13).map(|i| block.get_account(*i)).transpose()?);
        self.a14
            .append_option(row.accounts.get(14).map(|i| block.get_account(*i)).transpose()?);
        self.a15
            .append_option(row.accounts.get(15).map(|i| block.get_account(*i)).transpose()?);

        if let Some(accounts) = row.accounts.get(16..) {
            for account in accounts {
                self.rest_accounts.values().append(block.get_account(*account)?);
            }
            self.rest_accounts.append();
        } else {
            self.rest_accounts.append_null();
        }

        self.accounts_size.append(row.accounts.len() as u64 * 44);
        self.append_accounts_bloom(block, &row.accounts)?;

        // meta
        self.compute_units_consumed.append_option(row.compute_units_consumed);
        {
            let err = row.error.as_ref().map(|json| json.to_string());
            let err = err.as_deref();
            self.error.append_option(err);
        }
        self.is_committed.append(row.is_committed);
        self.has_dropped_log_messages.append(row.has_dropped_log_messages);

        // discriminators
        let data = data?;
        let data = data.as_slice();

        macro_rules! desc {
            ($ty:ty) => {
                data.get(..size_of::<$ty>())
                    .map(|slice| <$ty>::from_be_bytes(slice.try_into().unwrap()))
            };
        }

        self.d1.append_option(desc!(u8));
        self.d2.append_option(desc!(u16));
        self.d3.append_option(data.get(..3));
        self.d4.append_option(desc!(u32));
        self.d5.append_option(data.get(..5));
        self.d6.append_option(data.get(..6));
        self.d7.append_option(data.get(..7));
        self.d8.append_option(desc!(u64));
        self.d9.append_option(data.get(..9));
        self.d10.append_option(data.get(..10));
        self.d11.append_option(data.get(..11));
        self.d12.append_option(data.get(..12));
        self.d13.append_option(data.get(..13));
        self.d14.append_option(data.get(..14));
        self.d15.append_option(data.get(..15));
        self.d16.append_option(data.get(..16));

        if data.get(..8) == Some(b"e445a52e51cb9a1d") {
            self.b9.append_option(data.get(9).copied());
        } else {
            self.b9.append_option(None);
        }

        Ok(())
    }

    fn append_accounts_bloom(&mut self, block: &Block, accounts: &[AccountIndex]) -> anyhow::Result<()> {
        let mut bloom = BloomFilter::new(ACCOUNT_BLOOM_BYTES, ACCOUNT_BLOOM_NUM_HASHES);
        for account in accounts {
            bloom.insert(block.get_account(*account)?);
        }
        self.accounts_bloom.append(bloom.bytes());
        Ok(())
    }
}

/// Only the leading bytes feed the discriminator columns. A full base58 decode is quadratic in
/// the data length, so long data is not decoded in full: `bs58_prefix` finds the leading bytes
/// exactly, in time linear in the length for all but contrived inputs. Its worst case is of the
/// same order as a full decode. Every symbol is still validated.
pub(super) fn decode_discriminator_bytes(row: &Instruction) -> anyhow::Result<DiscriminatorBytes> {
    const MAX_LEN: usize = DiscriminatorBytes::MAX_LEN;
    let data = row.data.as_str();

    let decoded = if data.len() <= SHORT_DATA_SYMBOLS {
        decode_in_full(data)?
    } else {
        match bs58_prefix::first_bytes(data, data.len(), MAX_LEN) {
            Ok(Some(bytes)) => bytes,
            // Data shorter than `MAX_LEN` bytes. With the whole string given, `Ok(None)` does
            // not happen; both are cheap to decode in full.
            Ok(None) | Err(bs58_prefix::Error::OutOfRange { .. }) => decode_in_full(data)?,
            Err(err) => return Err(err).context("failed to decode instruction data")
        }
    };

    let len = decoded.len().min(MAX_LEN);
    let mut bytes = [0; MAX_LEN];
    bytes[..len].copy_from_slice(&decoded[..len]);
    Ok(DiscriminatorBytes { bytes, len })
}

/// Up to this many symbols a full decode is as cheap as the prefix search.
const SHORT_DATA_SYMBOLS: usize = 64;

fn decode_in_full(data: &str) -> anyhow::Result<Vec<u8>> {
    bs58::decode(data)
        .into_vec()
        .context("failed to decode instruction data")
}

/// A fixed-size copy, so a decoded batch does not keep each full decode buffer alive.
pub(super) struct DiscriminatorBytes {
    bytes: [u8; Self::MAX_LEN],
    len: usize
}

impl DiscriminatorBytes {
    const MAX_LEN: usize = 16;

    fn as_slice(&self) -> &[u8] {
        &self.bytes[..self.len]
    }
}
