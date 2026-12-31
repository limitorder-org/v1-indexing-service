//! Tests of what a read touches, by the latest `Fz` as it begins (SYNC.md 3.6, 3.3 step 5), whichever way it is agreed.

use super::*;

/// The hash byte every provider's block has, but provider 1's from 100 on.
fn all_but_one(number: u64) -> u8 {
    if number >= 100 { 2 } else { 1 }
}

/// Three providers, two of them to agree, 1 on another branch from block 100 on, `Fz` at 99; the step asks each
/// function for block 100, `Fz` moving to 100 as the answers come.
fn at_the_head(third: fn(u64) -> u8) -> Arc<Pool<Scripted>> {
    let providers = vec![
        chain(200, 1_000, 99, |_| 1),
        chain(200, 1_000, 99, all_but_one),
        chain(200, 1_000, 99, third),
    ];
    let (pool, _) = pool_of(providers, settings(2));
    pool.never_back((99, B256::repeat_byte(1)));
    Arc::new(pool)
}

/// The three ways to agree on the header of block 100: [`Pool::agree`], [`Pool::agree_hedged`], [`Pool::agree_each`].
async fn asked_as_fz_moves(
    pool: &Arc<Pool<Scripted>>,
    way: usize,
) -> Result<Option<Header>, AgreeError> {
    let read = Read::at("block 100", 100);
    let answer = |provider: &Provider<Scripted>| {
        let (pool, index) = (Arc::clone(pool), provider.index());
        Box::pin(async move {
            let provider = &pool.slots[index].provider;
            let header = provider.header(BlockTag::Number(100)).await.unwrap();
            pool.never_back((100, B256::repeat_byte(1)));
            Ok((header, normalize::headers(&[header])))
        })
    };
    match way {
        0 => pool
            .agree(read, |p| answer(p))
            .await
            .map(|agreed| agreed.value),
        1 => {
            let hedging = hedged::Hedging {
                view: tokio::sync::watch::channel(()).1,
                named: |(): &(), _| true,
                delay: None,
                counted: false,
            };
            (pool.agree_hedged(read, |p, _| answer(p), hedging).await).map(|agreed| agreed.value)
        }
        _ => {
            let read = each::Joint {
                name: "block 100".to_owned(),
                lowest: Some(100),
                calls: vec![("eth_getBlockByNumber", json!(["0x64", false]))],
            };
            let decode = |_: usize, values: Vec<Value>| {
                pool.never_back((100, B256::repeat_byte(1)));
                let header: Option<Header> = serde_json::from_value(values[0].clone()).unwrap();
                Ok((header, normalize::headers(&[header])))
            };
            let agreed = pool.agree_each(&[read], &decode, None).await?;
            Ok(agreed[0].value)
        }
    }
}

/// Spec: SYNC 3.3 step 5, 3.6 (whether a read touches a finalized block goes by the latest `Fz` as it began: one that
/// moves to the read's block meanwhile quarantines no outvoted provider, and makes no disagreement one about a
/// finalized block; a read begun after it does)
#[tokio::test]
async fn a_read_goes_by_the_fz_it_began_with() {
    for way in 0..3 {
        let pool = at_the_head(|_| 1);
        let agreed = asked_as_fz_moves(&pool, way).await.unwrap();
        assert_eq!(agreed.unwrap().hash, B256::repeat_byte(1), "{way}");
        assert_eq!(pool.healthy(), vec![0, 1, 2], "{way}: outvoted at the head");
        asked_as_fz_moves(&pool, way).await.unwrap();
        assert_eq!(pool.healthy(), vec![0, 2], "{way}: on a finalized block");

        let pool = at_the_head(|_| 3);
        for finalized in [false, true] {
            let read = "block 100".to_owned();
            let error = Err(AgreeError::Disagreement { read, finalized });
            assert_eq!(asked_as_fz_moves(&pool, way).await, error, "{way}");
        }
    }
    // a read whose blocks are not known, pinned by a hash, says nothing of finality to those who asked it
    let pool = at_the_head(|_| 3);
    let header = |provider: &Provider<Scripted>| {
        let (pool, index) = (Arc::clone(&pool), provider.index());
        Box::pin(async move {
            let provider = &pool.slots[index].provider;
            let header = provider.header(BlockTag::Number(100)).await.unwrap();
            Ok((header, normalize::headers(&[header])))
        }) as BoxFuture<'_, _>
    };
    let read = pool.agree(Read::finalized("a balance"), |p| header(p));
    let at_the_head = matches!(
        read.await,
        Err(AgreeError::Disagreement {
            finalized: false,
            ..
        })
    );
    assert!(at_the_head);
}
