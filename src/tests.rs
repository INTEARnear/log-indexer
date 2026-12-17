use std::{
    collections::{HashMap, HashSet},
    path::PathBuf,
};

use async_trait::async_trait;
use inindexer::{
    near_indexer_primitives::types::AccountId, near_indexer_primitives::types::BlockHeight,
    near_indexer_primitives::CryptoHash, neardata::NeardataProvider, run_indexer, BlockRange,
    IndexerOptions, MessageStreamer, StreamerMessage,
};
use intear_events::events::log::{log_nep297::LogNep297Event, log_text::LogTextEvent};
use log_indexer::{LogEventHandler, LogIndexer};
use tokio::{sync::mpsc, task::JoinHandle};

/// The trees also read the blocks just before the range, which have the transactions of the
/// receipts at its start.
const WARM_UP_BLOCKS: BlockHeight = 50;

const RECORD_ENV_VAR: &str = "RECORD_FIXTURES";

/// Streams mainnet blocks saved in `fixtures/blocks`, so that tests work offline and don't break
/// when block providers stop serving old blocks. Run tests with `RECORD_FIXTURES=1` to download
/// the missing ones from neardata.
pub struct FixtureBlocks;

#[async_trait]
impl MessageStreamer for FixtureBlocks {
    type Error = std::convert::Infallible;

    async fn stream(
        self,
        first_block_inclusive: BlockHeight,
        last_block_exclusive: Option<BlockHeight>,
    ) -> Result<
        (
            JoinHandle<Result<(), Self::Error>>,
            mpsc::Receiver<StreamerMessage>,
        ),
        Self::Error,
    > {
        let last_block_exclusive =
            last_block_exclusive.expect("Block fixtures need a range with an end");
        let path = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join(format!(
            "fixtures/blocks/{first_block_inclusive}-{last_block_exclusive}.json.zst"
        ));
        let blocks: Vec<StreamerMessage> = if path.exists() {
            let compressed = std::fs::read(&path).unwrap();
            serde_json::from_slice(&zstd::decode_all(compressed.as_slice()).unwrap()).unwrap()
        } else if std::env::var_os(RECORD_ENV_VAR).is_some() {
            let mut blocks =
                download_from_neardata(first_block_inclusive, last_block_exclusive).await;
            strip_unused_warm_up_data(&mut blocks, first_block_inclusive + WARM_UP_BLOCKS);
            let json = serde_json::to_vec(&blocks).unwrap();
            std::fs::create_dir_all(path.parent().unwrap()).unwrap();
            std::fs::write(&path, zstd::encode_all(json.as_slice(), 19).unwrap()).unwrap();
            blocks
        } else {
            panic!(
                "No block fixture {}, run the test with {RECORD_ENV_VAR}=1 to download it",
                path.display()
            );
        };

        let (sender, receiver) = mpsc::channel(blocks.len());
        for block in blocks {
            sender.try_send(block).unwrap();
        }
        Ok((tokio::spawn(async { Ok(()) }), receiver))
    }
}

async fn download_from_neardata(
    first_block_inclusive: BlockHeight,
    last_block_exclusive: BlockHeight,
) -> Vec<StreamerMessage> {
    let (handle, mut receiver) = NeardataProvider::mainnet()
        .stream(first_block_inclusive, Some(last_block_exclusive))
        .await
        .unwrap();
    let mut blocks = Vec::new();
    while let Some(block) = receiver.recv().await {
        blocks.push(block);
    }
    handle.await.unwrap().unwrap();
    blocks
}

/// Warm-up blocks only fill the transaction trees, so they only need the transactions and
/// receipts of the trees that the tested blocks use. The rest is most of the fixture size.
fn strip_unused_warm_up_data(blocks: &mut [StreamerMessage], first_tested_block: BlockHeight) {
    let first_tested_block_index =
        blocks.partition_point(|block| block.block.header.height < first_tested_block);
    let (warm_up_blocks, tested_blocks) = blocks.split_at_mut(first_tested_block_index);
    let used_transactions: HashSet<CryptoHash> = tested_blocks
        .iter()
        .flat_map(|block| &block.shards)
        .flat_map(|shard| &shard.receipt_execution_outcomes)
        .map(|receipt| receipt.tx_hash)
        .collect();
    for shard in warm_up_blocks
        .iter_mut()
        .flat_map(|block| &mut block.shards)
    {
        shard
            .receipt_execution_outcomes
            .retain(|receipt| used_transactions.contains(&receipt.tx_hash));
        shard.state_changes.clear();
        if let Some(chunk) = &mut shard.chunk {
            chunk.transactions.retain(|transaction| {
                used_transactions.contains(&transaction.outcome.execution_outcome.id)
            });
            chunk.receipts.clear();
            chunk.local_receipts.clear();
            chunk.instant_receipts.clear();
        }
    }
}

#[derive(Default)]
struct TestIndexer {
    text_logs: HashMap<AccountId, Vec<LogTextEvent>>,
    nep297_logs: HashMap<AccountId, Vec<LogNep297Event>>,
}

#[async_trait]
impl LogEventHandler for TestIndexer {
    async fn handle_text(&mut self, event: LogTextEvent) {
        self.text_logs
            .entry(event.account_id.clone())
            .or_default()
            .push(event);
    }

    async fn handle_nep297(&mut self, event: LogNep297Event) {
        self.nep297_logs
            .entry(event.account_id.clone())
            .or_default()
            .push(event);
    }

    async fn flush_events(&mut self, _block_height: BlockHeight) {}
}

#[tokio::test]
async fn handles_nep297_events() {
    let mut indexer = LogIndexer(TestIndexer::default());

    run_indexer(
        &mut indexer,
        FixtureBlocks,
        IndexerOptions {
            warm_up_blocks: WARM_UP_BLOCKS,
            ..IndexerOptions::default_with_range(BlockRange::Range {
                start_inclusive: 124099140,
                end_exclusive: Some(124099142),
            })
        },
    )
    .await
    .unwrap();

    assert_eq!(
        indexer
            .0
            .text_logs
            .get(&"sbt.honeybot.near".parse::<AccountId>().unwrap())
            .unwrap()
            .iter()
            .map(|event| event.log_text.clone())
            .collect::<Vec<_>>(),
        vec!["EVENT_JSON:{\"standard\":\"nep171\",\"version\":\"1.2.0\",\"event\":\"nft_mint\",\"data\":[{\"owner_id\":\"thickpuma7542.near\",\"token_ids\":[\"thickpuma7542.near\"],\"memo\":\"\"}]}".to_string()]
    );
    assert_eq!(
        indexer
            .0
            .nep297_logs
            .get(&"sbt.honeybot.near".parse::<AccountId>().unwrap())
            .unwrap()
            .iter()
            .map(|event| (
                event.event_standard.clone(),
                event.event_version.clone(),
                event.event_event.clone(),
                event.event_data.clone()
            ))
            .collect::<Vec<_>>(),
        vec![(
            "nep171".to_string(),
            "1.2.0".to_string(),
            "nft_mint".to_string(),
            Some(
                serde_json::json!([{"owner_id":"thickpuma7542.near","token_ids":["thickpuma7542.near"],"memo":""}])
            )
        )]
    )
}

#[tokio::test]
async fn handles_text_events() {
    let mut indexer = LogIndexer(TestIndexer::default());

    run_indexer(
        &mut indexer,
        FixtureBlocks,
        IndexerOptions {
            warm_up_blocks: WARM_UP_BLOCKS,
            ..IndexerOptions::default_with_range(BlockRange::Range {
                start_inclusive: 124105249,
                end_exclusive: Some(124105254),
            })
        },
    )
    .await
    .unwrap();

    assert_eq!(
        indexer
            .0
            .text_logs
            .get(&"intel.tkn.near".parse::<AccountId>().unwrap())
            .unwrap()
            .iter()
            .map(|event| event.log_text.clone())
            .collect::<Vec<_>>(),
        vec!["Transfer 107135422747761180476 from shit.0xshitzu.near to kahbib.tg".to_string()]
    );
    assert!(!indexer
        .0
        .nep297_logs
        .contains_key(&"intel.tkn.near".parse::<AccountId>().unwrap()))
}
