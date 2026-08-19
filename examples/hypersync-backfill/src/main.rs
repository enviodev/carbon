//! Backfill benchmark: the identical Pump.fun decode pipeline over a fixed
//! slot range, with the upstream source selected at runtime, so datasources
//! can be compared like for like.
//!
//! ```sh
//! # HyperSync (server-side filtering)
//! HYPERSYNC_TOKEN=... FROM_SLOT=430000000 TO_SLOT=430000050 \
//!     cargo run --release -p hypersync-backfill-carbon-example
//!
//! # RPC block crawler (client-side filtering) over the same range
//! DATASOURCE=block-crawler RPC_URL=https://api.mainnet-beta.solana.com \
//!     FROM_SLOT=430000000 TO_SLOT=430000050 \
//!     cargo run --release -p hypersync-backfill-carbon-example
//! ```
//!
//! Both sources deliver only successful transactions (the block crawler skips
//! failed ones; the HyperSync archive does not store their instructions), so
//! decoded counts are directly comparable.
//!
//! Env: `DATASOURCE` = `hypersync` (default) | `block-crawler`; `FROM_SLOT`
//! (inclusive); `TO_SLOT` (exclusive); `PROGRAM` (base58, default Pump.fun);
//! `HYPERSYNC_URL`, `HYPERSYNC_TOKEN`, `RPC_URL`, `RPC_CONCURRENCY`.

use {
    carbon_core::datasource::Datasource,
    carbon_core::{
        error::CarbonResult, instruction::InstructionProcessorInputType, pipeline::Pipeline,
        processor::Processor,
    },
    carbon_hypersync_datasource::HyperSyncDatasource,
    carbon_jupiter_swap_decoder::JupiterSwapDecoder,
    carbon_pumpfun_decoder::PumpfunDecoder,
    carbon_rpc_block_crawler_datasource::RpcBlockCrawler,
    solana_client::rpc_config::RpcBlockConfig,
    solana_commitment_config::CommitmentConfig,
    solana_pubkey::Pubkey,
    solana_signature::Signature,
    solana_transaction_status::{TransactionDetails, UiTransactionEncoding},
    std::{
        collections::{HashMap, HashSet},
        env,
        str::FromStr,
        sync::{
            atomic::{AtomicU64, Ordering},
            Arc, Mutex,
        },
        time::Instant,
    },
};

#[derive(Default)]
struct Tally {
    decoded: AtomicU64,
    transactions: Mutex<HashSet<Signature>>,
    variants: Mutex<HashMap<String, u64>>,
}

struct TallyProcessor(Arc<Tally>);

impl<T: std::fmt::Debug + Send + Sync> Processor<InstructionProcessorInputType<'_, T>>
    for TallyProcessor
{
    async fn process(&mut self, input: &InstructionProcessorInputType<'_, T>) -> CarbonResult<()> {
        self.0.decoded.fetch_add(1, Ordering::Relaxed);
        self.0
            .transactions
            .lock()
            .unwrap()
            .insert(input.metadata.transaction_metadata.signature);
        let debug = format!("{:?}", input.decoded_instruction);
        let variant: String = debug
            .chars()
            .take_while(|c| c.is_ascii_alphanumeric())
            .collect();
        *self.0.variants.lock().unwrap().entry(variant).or_insert(0) += 1;
        Ok(())
    }
}

fn envu(key: &str) -> u64 {
    env::var(key)
        .unwrap_or_else(|_| panic!("{key} must be set"))
        .parse()
        .unwrap_or_else(|_| panic!("{key} must be a slot number"))
}

/// One pipeline, generic over the upstream source and the decoder, so every
/// (datasource, decoder) combination runs identical plumbing.
async fn run_pipeline<D, Dec, T>(
    datasource: D,
    decoder: Dec,
    processor: TallyProcessor,
) -> CarbonResult<()>
where
    D: Datasource + Send + Sync + 'static,
    Dec: for<'a> carbon_core::instruction::InstructionDecoder<'a, InstructionType = T>
        + Send
        + Sync
        + 'static,
    T: Send + Sync + std::fmt::Debug + 'static,
{
    Pipeline::builder()
        .datasource(datasource)
        .instruction(decoder, processor)
        .build()?
        .run()
        .await
}

#[tokio::main]
async fn main() -> CarbonResult<()> {
    env_logger::Builder::from_env(env_logger::Env::default().default_filter_or("info")).init();

    let variant = env::var("DATASOURCE").unwrap_or_else(|_| "hypersync".into());
    let decoder = env::var("DECODER").unwrap_or_else(|_| "pumpfun".into());
    let from_slot = envu("FROM_SLOT");
    let to_slot = envu("TO_SLOT");
    let default_program = match decoder.as_str() {
        "pumpfun" => carbon_pumpfun_decoder::PROGRAM_ID,
        "jupiter-swap" => carbon_jupiter_swap_decoder::PROGRAM_ID,
        other => panic!("unknown DECODER {other:?} (pumpfun | jupiter-swap)"),
    };
    let program = env::var("PROGRAM")
        .map(|p| Pubkey::from_str(&p).expect("PROGRAM must be base58"))
        .unwrap_or(default_program);

    let tally = Arc::new(Tally::default());
    let processor = TallyProcessor(Arc::clone(&tally));
    let started = Instant::now();
    let mut hypersync_stats = None;

    match variant.as_str() {
        "hypersync" => {
            let mut datasource = HyperSyncDatasource::new(
                env::var("HYPERSYNC_URL").unwrap_or_else(|_| {
                    carbon_hypersync_datasource::MAINNET_HISTORY_URL.to_string()
                }),
                env::var("HYPERSYNC_TOKEN").ok(),
                from_slot,
                to_slot,
                vec![program],
            );
            if let Some(workers) = env::var("HYPERSYNC_CONCURRENCY")
                .ok()
                .and_then(|v| v.parse().ok())
            {
                datasource.concurrency = workers;
            }
            hypersync_stats = Some(datasource.stats());
            match decoder.as_str() {
                "pumpfun" => run_pipeline(datasource, PumpfunDecoder, processor).await?,
                _ => run_pipeline(datasource, JupiterSwapDecoder, processor).await?,
            }
        }
        "block-crawler" => {
            let rpc_url = env::var("RPC_URL")
                .unwrap_or_else(|_| "https://api.mainnet-beta.solana.com".to_string());
            let concurrency = env::var("RPC_CONCURRENCY")
                .ok()
                .and_then(|v| v.parse().ok())
                .unwrap_or(4usize);
            let datasource = RpcBlockCrawler::new(
                rpc_url,
                from_slot,
                Some(to_slot.saturating_sub(1)), // crawler end is inclusive
                None,
                RpcBlockConfig {
                    encoding: Some(UiTransactionEncoding::Base64),
                    transaction_details: Some(TransactionDetails::Full),
                    rewards: Some(false),
                    commitment: Some(CommitmentConfig::finalized()),
                    max_supported_transaction_version: Some(0),
                },
                Some(concurrency),
                None,
            );
            match decoder.as_str() {
                "pumpfun" => run_pipeline(datasource, PumpfunDecoder, processor).await?,
                _ => run_pipeline(datasource, JupiterSwapDecoder, processor).await?,
            }
        }
        other => panic!("unknown DATASOURCE {other:?} (hypersync | block-crawler)"),
    }

    let elapsed = started.elapsed().as_secs_f64();
    let slots = to_slot - from_slot;
    let decoded = tally.decoded.load(Ordering::Relaxed);
    let transactions = tally.transactions.lock().unwrap().len();

    println!("--- {variant} / {decoder} ---");
    println!("range                : {from_slot}..{to_slot} ({slots} slots)");
    println!(
        "wall clock           : {elapsed:.2} s ({:.1} slots/s)",
        slots as f64 / elapsed
    );
    println!("txs with >=1 decode  : {transactions}");
    println!("instructions decoded : {decoded}");
    // Slots/s answers "how long to backfill N months"; decoded/s is the
    // work rate, comparable across programs of different density and directly
    // against carbon-core's consumer ceiling.
    println!("decoded/s            : {:.0}", decoded as f64 / elapsed);
    let mut variants: Vec<_> = tally
        .variants
        .lock()
        .unwrap()
        .iter()
        .map(|(k, v)| (k.clone(), *v))
        .collect();
    variants.sort_by(|a, b| b.1.cmp(&a.1));
    for (name, count) in variants {
        println!("  {name:<24} {count}");
    }
    if let Some(stats) = hypersync_stats {
        let bytes = stats.response_bytes.load(Ordering::Relaxed);
        let rows = stats.instructions.load(Ordering::Relaxed);
        println!(
            "hypersync            : {} requests, {} pages, {:.2} MB downloaded, {} txs, {} instruction rows",
            stats.requests.load(Ordering::Relaxed),
            stats.pages.load(Ordering::Relaxed),
            bytes as f64 / 1e6,
            stats.transactions.load(Ordering::Relaxed),
            rows,
        );
        println!(
            "hypersync rates      : {:.0} rows/s delivered, {:.2} MB/s",
            rows as f64 / elapsed,
            bytes as f64 / 1e6 / elapsed,
        );
    }
    Ok(())
}
