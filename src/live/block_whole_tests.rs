//! Tests of a block whose logs the provider refuses as too big (SYNC.md 2.3, "A block refused as too big"; 10.4): the
//! per-block fetch's answer from the receipts of all its transactions is the one its logs give.

use super::*;

/// The block's answer from a provider that refuses what `too_big` says, the book's deployment block `book_start`; and
/// the provider's chain.
async fn read(
    logs: Vec<ChainLog>,
    too_big: Option<TooBig>,
    book_start: u64,
) -> (Result<Answer, Attempt>, Arc<Chain>) {
    let mut chain = Chain::new(logs);
    chain.too_big = too_big;
    let chain = Arc::new(chain);
    let config = config();
    let pool = pool(&chain);
    let fetcher = Fetcher {
        pool: &pool,
        config: &config,
        book_start,
        logs_bloom: None,
    };
    let provider = Provider::new(0, Scripted(Arc::clone(&chain)));
    let request = request(&chain, Some(chain.hash));
    let answer = fetcher.reading().answer(&provider, &request).await;
    (answer, chain)
}

/// Spec: SYNC 2.3 ("A block refused as too big"), 10.4 (the logs of both steps, the creations and the senders taken
/// from the receipts by the same rules: the answer is the one the logs give), 3.5 (the same bytes)
#[tokio::test]
async fn a_block_read_by_its_receipts_gives_the_answer_its_logs_give() {
    let created = vec![
        log(CLONE, vec![topics::CLONE_INITIALIZED, word(WALLET)], 0, 1),
        log(
            FACTORY,
            vec![topics::BROKER_CREATED, word(WALLET), word(CLONE)],
            1,
            1,
        ),
        // a transaction only the new clone's log names, with a transfer into the book
        log(CLONE, vec![topics::PAUSED_SET], 2, 2),
        log(TOKEN, vec![topics::TRANSFER, word(CLONE), word(BOOK)], 3, 2),
    ];
    let others = vec![
        log(FACTORY, vec![B256::repeat_byte(0x5e)], 0, 1),
        log(BOOK, vec![topics::DEPOSIT], 1, 1),
    ];
    let blocks = [
        (transfers(), vec![0, 1, 2, 3]),
        (created, vec![0, 1, 2, 3]),
        (others, vec![1]),
        (Vec::new(), Vec::new()),
    ];
    for (logs, expected) in blocks {
        let (by_logs, _) = read(logs.clone(), None, 1).await;
        let (by_receipts, chain) = read(logs, Some(TooBig::Logs), 1).await;
        let (by_logs, by_receipts) = (by_logs.unwrap(), by_receipts.unwrap());
        assert_eq!(indices(&by_receipts.logs), expected);
        assert_eq!(by_receipts, by_logs);
        assert_eq!(by_receipts.normalized(), by_logs.normalized());
        assert_eq!(chain.asked("eth_getTransactionReceipt"), 3, "every one");
    }
}

/// Spec: SYNC 10.4 step 2 (the receipt's `from` is the transaction's sender), 2.4 (the book's first log's sender), 2.3
/// ("A block refused as too big")
#[tokio::test]
async fn a_block_read_by_its_receipts_has_the_senders() {
    let logs = vec![log(BOOK, vec![topics::FEE_RECIPIENT_SET], 0, 1)];
    let (answer, _) = read(logs, Some(TooBig::Logs), 100).await;
    let senders = BTreeMap::from([(B256::repeat_byte(1), WALLET)]);
    assert_eq!(answer.unwrap().senders, senders);
}

/// Spec: SYNC 2.3 ("A block refused as too big": the block read whole MUST be the one the read names; the request names
/// no hash, so the header is read, then the logs by its hash, and the provider's chain moves after they are refused)
#[tokio::test]
async fn another_block_of_the_number_fails_the_answer() {
    let mut chain = Chain::new(transfers());
    chain.too_big = Some(TooBig::LogsThenMoved);
    let answer = answer(&Arc::new(chain), None).await;
    assert!(matches!(answer, Err(Attempt::Failed { .. })), "{answer:?}");
}

/// Spec: SYNC 2.3 ("A block refused as too big": a receipt refused too leaves the provider no way to answer), 3.6 (the
/// block too big for the deployment's providers)
#[tokio::test(start_paused = true)]
async fn a_block_refused_in_every_way_is_too_big() {
    let (answer, chain) = read(transfers(), Some(TooBig::LogsAndReceipts), 1).await;
    assert!(
        matches!(answer, Err(Attempt::TooBig { block: 100, .. })),
        "{answer:?}"
    );
    let config = config();
    let pool = pool(&chain);
    let fetcher = Fetcher {
        pool: &pool,
        config: &config,
        book_start: 1,
        logs_bloom: None,
    };
    let hedge = Hedge::new(watch::channel(HeadsView::default()).1, 0);
    let fetched = fetcher
        .hedged(
            &request(&chain, None),
            (0, B256::ZERO),
            Reason::Fetched,
            &hedge,
        )
        .await;
    assert!(
        matches!(
            fetched,
            Err(FetchError::Agree(AgreeError::TooBig { block: 100 }))
        ),
        "{fetched:?}"
    );
}
