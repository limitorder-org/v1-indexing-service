//! Account reads from the state (API.md 6.1, 6.5): an owner's balances, its book accounts' rows read with the response's
//! view (`book_accounts`: the served state holds the pairs, never the balances the writer read) and its claimable,
//! locked and flip-pending amounts from the olobook-core derived layer at the served state (ALGORITHMS.md 7), each
//! account's claimable the sum of what the core says a claim of each of its records would pay (7.1); its Broker clones
//! with their strategies and delegates. `{owner}` includes its clones (EVENTS.md 1.4).

use alloy_primitives::{Address, U256};
use axum::extract::{Path, Query, State};
use axum::http::StatusCode;
use axum::response::Response;
use olobook_core::derived::balances::{balances as derived_balances, flip_pending, owner_accounts};
use olobook_core::derived::error::DerivedError;
use olobook_core::derived::owed::{live_order, owed};
use olobook_core::protocol::amount::held_add;
use olobook_core::protocol::ids::TokenId;
use olobook_core::state::types::FlipStrategy;
use olobook_core::state::{DeploymentState, OrderKey};
use serde_json::{Value, json};
use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use super::error::ApiError;
use super::meta::{Attempts, Needs, at_one_view, at_view, consistent};
use super::params::Params;
use super::server::json_response;
use super::state::{ApiState, Served};
use super::stream::served;

/// API.md 6.1: the balances' parameters.
pub const BALANCES_PARAMS: &[&str] = &["tokens"];
/// API.md 6.5: the brokers take none.
pub const BROKERS_PARAMS: &[&str] = &[];

/// A book account's row as `/balances` reads it (SCHEMA.md 3.7).
struct AccountRow {
    owner: Address,
    token_id: TokenId,
    balance: Option<U256>,
    read_block: Option<u64>,
    touched_block: u64,
}

impl AccountRow {
    /// SCHEMA.md 3.7: current when `read_block ≥ touched_block`.
    fn current(&self) -> bool {
        self.read_block
            .is_some_and(|read| read >= self.touched_block)
    }
}

async fn account_rows(
    conn: &mut sqlx::PgConnection,
    dep: i16,
    owners: &[Address],
) -> Result<Vec<AccountRow>, ApiError> {
    let owners: Vec<Vec<u8>> = owners.iter().map(|o| o.to_vec()).collect();
    let rows = sqlx::query!(
        r#"SELECT owner, token_id, balance::text AS balance, read_block, touched_block
             FROM book_accounts WHERE dep = $1 AND owner = ANY($2) ORDER BY token_id, owner"#,
        dep,
        &owners,
    )
    .fetch_all(&mut *conn)
    .await
    .map_err(|e| ApiError::internal(e.to_string()))?;
    rows.into_iter()
        .map(|r| {
            let bad = |what: &str| ApiError::internal(format!("book_accounts.{what}"));
            Ok(AccountRow {
                owner: Address::try_from(r.owner.as_slice()).map_err(|_| bad("owner"))?,
                token_id: TokenId(u32::try_from(r.token_id).map_err(|_| bad("token_id"))?),
                balance: r
                    .balance
                    .map(|b| b.parse::<U256>().map_err(|_| bad("balance")))
                    .transpose()?,
                read_block: r
                    .read_block
                    .map(|b| u64::try_from(b).map_err(|_| bad("read_block")))
                    .transpose()?,
                touched_block: u64::try_from(r.touched_block).map_err(|_| bad("touched_block"))?,
            })
        })
        .collect()
}

pub(super) fn owner_param(owner: &str) -> Result<Address, ApiError> {
    owner
        .parse()
        .map_err(|_| ApiError::bad_request("owner", "owner must be an address"))
}

/// The token ids of `tokens` (a comma list), none for every token.
fn tokens_param(params: &Params) -> Result<Option<BTreeSet<u32>>, ApiError> {
    params
        .text("tokens")
        .map(|text| {
            text.split(',')
                .map(|t| {
                    t.parse::<u32>()
                        .map_err(|_| ApiError::bad_request("tokens", "tokens must be token ids"))
                })
                .collect()
        })
        .transpose()
}

/// Each account's claimable (ALGORITHMS.md 7.1), by account and token: over the owner's live records with fills unpaid
/// that are not flip-pending (7.3), what the core says a claim of each would pay, its proceeds in the token they are
/// paid in and its maker part in quote, added to the account that holds the record (its `maker`).
fn account_claimables(
    state: &DeploymentState,
    owner: Address,
) -> Result<BTreeMap<(Address, TokenId), U256>, DerivedError> {
    let mut out: BTreeMap<(Address, TokenId), U256> = BTreeMap::new();
    for key in state.owned(owner) {
        let Some(order) = live_order(state, *key) else {
            continue;
        };
        if order.unclaimed.is_zero() {
            continue;
        }
        if let OrderKey::Pool(position) = order.key
            && flip_pending(state, position)?.is_some()
        {
            continue;
        }
        let market = state
            .book()
            .market(order.market)
            .ok_or(DerivedError::UnknownMarket(order.market))?;
        let paid = owed(state, &order)?;
        let proceeds = if order.is_bid {
            market.base_id
        } else {
            market.quote_id
        };
        for (token, amount) in [(proceeds, paid.proceeds), (market.quote_id, paid.part)] {
            add_held(&mut out, (order.maker, token), amount);
        }
    }
    Ok(out)
}

/// Adds `amount` to the sum of `key`, held at `2^256 − 1` past it, as every part of a balance is (ALGORITHMS.md 7;
/// EVENTS.md 1.5).
fn add_held<K: Ord>(sums: &mut BTreeMap<K, U256>, key: K, amount: U256) {
    let sum = sums.entry(key).or_default();
    *sum = held_add(*sum, amount);
}

/// API.md 6.1 `accounts` of one token: the owner's and each clone's book account row of it, each with its claimable,
/// 0 for a row without one. A record's maker has a row of both tokens of its market (EVENTS.md 4.6, 4.10, 4.12), so
/// no claimable is left out of the rows.
fn account_entries(
    rows: &[&AccountRow],
    claimables: &BTreeMap<(Address, TokenId), U256>,
    token: TokenId,
) -> Vec<Value> {
    rows.iter()
        .map(|r| {
            let claimable = claimables
                .get(&(r.owner, token))
                .copied()
                .unwrap_or_default();
            json!({
                "address": format!("{:#x}", r.owner),
                "balance": r.balance.filter(|_| r.current()).map(|b| b.to_string()),
                "readBlock": r.read_block,
                "touchedBlock": r.touched_block,
                "current": r.current(),
                "claimable": claimable.to_string(),
            })
        })
        .collect()
}

/// One token's Balance (API.md 6.1).
fn balance_json(
    state: &DeploymentState,
    balance: &olobook_core::derived::balances::Balance,
    (rows, claimables): (&[&AccountRow], &BTreeMap<(Address, TokenId), U256>),
    accounts: &[Address],
) -> Result<Value, ApiError> {
    // the owner's and its clones' rows; an account without a row holds 0 (ALGORITHMS.md 7.1)
    let mut book = Some(U256::ZERO);
    for account in accounts {
        let held = match rows.iter().find(|r| r.owner == *account) {
            None => Some(U256::ZERO),
            Some(row) if row.current() => row.balance,
            Some(_) => None,
        };
        // held at 2^256 − 1 past it, as every part of a balance is (ALGORITHMS.md 7; EVENTS.md 1.5)
        book = book.zip(held).map(|(sum, held)| held_add(sum, held));
    }
    let internal = book.map(|b| held_add(b, balance.claimable));
    let token = state
        .book()
        .token(balance.token)
        .map(|t| format!("{:#x}", t.address));
    let rows = account_entries(rows, claimables, balance.token);
    Ok(json!({
        "tokenId": balance.token.0,
        "token": token,
        "book": book.map(|b| b.to_string()),
        "claimable": balance.claimable.to_string(),
        "internal": internal.map(|i| i.to_string()),
        "locked": balance.locked.to_string(),
        "flipPending": balance.flip_pending.to_string(),
        "accounts": rows,
    }))
}

/// `GET /v1/{chain}/accounts/{owner}/balances` (API.md 6.1).
pub async fn balances(
    State(state): State<Arc<ApiState>>,
    Path((chain, owner)): Path<(String, String)>,
    Query(pairs): Query<Vec<(String, String)>>,
) -> Result<Response, ApiError> {
    let served = served(&state, &chain)?;
    let owner = owner_param(&owner)?;
    let params = Params::new(pairs, BALANCES_PARAMS)?;
    let only = tokens_param(&params)?;
    let min_block = params.min_block()?;
    let request = (only.as_ref(), min_block);
    at_one_view(|attempts| balances_at((&state, &served), owner, request, attempts)).await
}

/// One attempt at an owner's balances (API.md 6.1), every value from its view (1.3).
async fn balances_at(
    (state, served): (&ApiState, &Served),
    owner: Address,
    (only, min_block): (Option<&BTreeSet<u32>>, Option<u64>),
    attempts: Attempts,
) -> Result<Response, ApiError> {
    let view = || served.publisher.view();
    let (meta, mut tx) = consistent(
        &state.pool,
        served.target,
        view,
        Needs::Live,
        min_block,
        &attempts,
    )
    .await?;
    let (figures, claimables, accounts) = at_view(&served.publisher, &meta, |s| {
        let figures = derived_balances(s, owner)?;
        let claimables = account_claimables(s, owner)?;
        Ok::<_, DerivedError>((figures, claimables, owner_accounts(s, owner)))
    })?
    .map_err(|e| ApiError::internal(e.to_string()))?;
    let rows = account_rows(&mut tx, served.target.dep, &accounts).await?;
    drop(tx);
    let mut by_token: BTreeMap<TokenId, Vec<&AccountRow>> = BTreeMap::new();
    for row in &rows {
        by_token.entry(row.token_id).or_default().push(row);
    }
    let balances = at_view(&served.publisher, &meta, |s| {
        figures
            .iter()
            .filter(|b| only.as_ref().is_none_or(|only| only.contains(&b.token.0)))
            .map(|b| {
                let rows = by_token.get(&b.token).map_or(&[][..], Vec::as_slice);
                balance_json(s, b, (rows, &claimables), &accounts)
            })
            .collect::<Result<Vec<_>, _>>()
    })??;
    let body = json!({ "meta": meta, "balances": balances });
    Ok(json_response(StatusCode::OK, &body))
}

/// A strategy as its clone lists it, with its policy (API.md 6.5).
pub(super) fn strategy_json(strategy: &FlipStrategy) -> Value {
    json!({
        "address": format!("{:#x}", strategy.strategy),
        "factory": format!("{:#x}", strategy.factory),
        "policy": {
            "enabled": strategy.enabled,
            "minEligibleFilled": strategy.min_eligible_filled.to_string(),
        },
    })
}

/// The owner's clones as Broker objects (API.md 6.5).
pub fn brokers_of(state: &DeploymentState, owner: Address) -> Vec<Value> {
    let book = state.book();
    book.brokers()
        .filter(|(_, broker)| broker.owner == owner)
        .map(|(clone, broker)| {
            let strategies: Vec<Value> = state.strategies_of(*clone).map(strategy_json).collect();
            let delegates: Vec<Value> = book
                .delegates()
                .filter(|((of, _), _)| of == clone)
                .map(|((_, who), d)| {
                    let permissions: BTreeMap<String, bool> = d
                        .market_permissions
                        .iter()
                        .map(|(m, allowed)| (m.0.to_string(), *allowed))
                        .collect();
                    json!({
                        "who": format!("{who:#x}"),
                        "generation": d.generation,
                        "expiry": d.expiry,
                        "actions": d.actions,
                        "allMarkets": d.all_markets,
                        "retired": d.retired,
                        "marketPermissions": permissions,
                    })
                })
                .collect();
            json!({
                "clone": format!("{clone:#x}"),
                "factory": format!("{:#x}", broker.factory),
                "paused": broker.paused,
                "createdBlock": broker.created_block,
                "createdTime": broker.created_time,
                "homeMarketId": broker.home_market_id.map(|m| m.0),
                "strategies": strategies,
                "delegates": delegates,
            })
        })
        .collect()
}

/// `GET /v1/{chain}/accounts/{owner}/brokers` (API.md 6.5).
pub async fn brokers(
    State(state): State<Arc<ApiState>>,
    Path((chain, owner)): Path<(String, String)>,
    Query(pairs): Query<Vec<(String, String)>>,
) -> Result<Response, ApiError> {
    let served = served(&state, &chain)?;
    let owner = owner_param(&owner)?;
    let params = Params::new(pairs, BROKERS_PARAMS)?;
    let min_block = params.min_block()?;
    at_one_view(|attempts| brokers_at((&state, &served), owner, min_block, attempts)).await
}

/// One attempt at an owner's brokers (API.md 6.5), every value from its view (1.3).
async fn brokers_at(
    (state, served): (&ApiState, &Served),
    owner: Address,
    min_block: Option<u64>,
    attempts: Attempts,
) -> Result<Response, ApiError> {
    let view = || served.publisher.view();
    let (meta, tx) = consistent(
        &state.pool,
        served.target,
        view,
        Needs::Live,
        min_block,
        &attempts,
    )
    .await?;
    drop(tx);
    let brokers = at_view(&served.publisher, &meta, |s| brokers_of(s, owner))?;
    Ok(json_response(
        StatusCode::OK,
        &json!({ "meta": meta, "brokers": brokers }),
    ))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn row(owner: u8, token: u32, balance: Option<u64>, read: Option<u64>) -> AccountRow {
        AccountRow {
            owner: Address::repeat_byte(owner),
            token_id: TokenId(token),
            balance: balance.map(U256::from),
            read_block: read,
            touched_block: 5,
        }
    }

    /// Spec: API 6.1 (`accounts`: the owner's and each clone's row of the token, each with its account's own
    /// `claimable`, 0 for a row without one; an account's claimable in another token names no row of this one)
    #[test]
    fn each_row_of_the_token_has_its_accounts_claimable() {
        let rows = [
            row(0x22, 2, Some(7), Some(6)),
            row(0x44, 2, Some(9), Some(4)),
        ];
        let rows: Vec<&AccountRow> = rows.iter().collect();
        let claimables = BTreeMap::from([
            ((Address::repeat_byte(0x44), TokenId(2)), U256::from(3)),
            ((Address::repeat_byte(0x22), TokenId(3)), U256::from(13)),
        ]);
        let entries = account_entries(&rows, &claimables, TokenId(2));
        let address = |b: u8| format!("{:#x}", Address::repeat_byte(b));
        assert_eq!(
            entries,
            vec![
                json!({ "address": address(0x22), "balance": "7", "readBlock": 6, "touchedBlock": 5,
                        "current": true, "claimable": "0" }),
                json!({ "address": address(0x44), "balance": null, "readBlock": 4, "touchedBlock": 5,
                        "current": false, "claimable": "3" }),
            ]
        );
    }

    /// Spec: ALGORITHMS 7 (each part of an owner's balance in a token, the book balance over its accounts and the internal
    /// balance among them, a sum held at 2^256 − 1 past it), 7.2 (unknown unless every row is current), EVENTS 1.5
    #[test]
    fn a_balance_past_256_bits_is_held() {
        let max = U256::MAX;
        let wide = |owner: u8| AccountRow {
            balance: Some(max),
            ..row(owner, 2, None, Some(6))
        };
        let rows = [wide(0x22), wide(0x44)];
        let rows: Vec<&AccountRow> = rows.iter().collect();
        let cursor = olobook_core::state::types::Cursor {
            block: 9,
            hash: alloy_primitives::B256::ZERO,
            time: 1,
            finalized_block: 9,
            finalized_hash: alloy_primitives::B256::ZERO,
        };
        let config = olobook_core::state::DeploymentConfig {
            chain_id: 1,
            book: Address::repeat_byte(0xb0),
        };
        let state = DeploymentState::new(
            config,
            olobook_core::state::Sources::default(),
            Address::repeat_byte(0xd0),
            cursor,
        );
        let balance = olobook_core::derived::balances::Balance {
            token: TokenId(2),
            book: None,
            claimable: U256::from(5),
            internal: None,
            locked: U256::ZERO,
            flip_pending: U256::ZERO,
        };
        let accounts = [Address::repeat_byte(0x22), Address::repeat_byte(0x44)];
        let json = balance_json(&state, &balance, (&rows, &BTreeMap::new()), &accounts).unwrap();
        assert_eq!(json["book"], max.to_string());
        assert_eq!(json["internal"], max.to_string());
        // one row read before its touch: the book balance is unknown, and so is the internal one
        let stale = [wide(0x22), row(0x44, 2, Some(1), Some(4))];
        let stale: Vec<&AccountRow> = stale.iter().collect();
        let json = balance_json(&state, &balance, (&stale, &BTreeMap::new()), &accounts).unwrap();
        assert_eq!(
            (json["book"].clone(), json["internal"].clone()),
            (Value::Null, Value::Null)
        );
        // a book balance that fits, and the claimable beside it past 2^256: the internal balance held
        let one = [row(0x22, 2, Some(7), Some(6))];
        let one: Vec<&AccountRow> = one.iter().collect();
        let much = olobook_core::derived::balances::Balance {
            claimable: max,
            ..balance
        };
        let json = balance_json(&state, &much, (&one, &BTreeMap::new()), &accounts[..1]).unwrap();
        assert_eq!(json["book"], "7");
        assert_eq!(json["internal"], max.to_string());
        // an account's claimable over its records, each a claim's proceeds or part
        let mut claimables = BTreeMap::new();
        for amount in [max, U256::from(3), max] {
            add_held(
                &mut claimables,
                (Address::repeat_byte(0x22), TokenId(2)),
                amount,
            );
        }
        add_held(
            &mut claimables,
            (Address::repeat_byte(0x22), TokenId(3)),
            U256::from(4),
        );
        assert_eq!(
            claimables,
            BTreeMap::from([
                ((Address::repeat_byte(0x22), TokenId(2)), max),
                ((Address::repeat_byte(0x22), TokenId(3)), U256::from(4)),
            ])
        );
    }
}
