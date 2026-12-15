//! Account reads from the state (API.md 6.1, 6.5): an owner's balances, its book accounts' rows read with the response's
//! view (`book_accounts`: the served state holds the pairs, never the balances the writer read) and its claimable,
//! locked and flip-pending amounts from the olobook-core derived layer at the served state (ALGORITHMS.md 7); its
//! Broker clones with their strategies and delegates. `{owner}` includes its clones (EVENTS.md 1.4).

use alloy_primitives::{Address, U256};
use axum::extract::{Path, Query, State};
use axum::http::StatusCode;
use axum::response::Response;
use olobook_core::derived::balances::{balances as derived_balances, owner_accounts};
use olobook_core::protocol::ids::TokenId;
use olobook_core::state::DeploymentState;
use olobook_core::state::types::FlipStrategy;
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

/// One token's Balance (API.md 6.1).
fn balance_json(
    state: &DeploymentState,
    balance: &olobook_core::derived::balances::Balance,
    rows: &[&AccountRow],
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
        book = book.zip(held).and_then(|(sum, held)| sum.checked_add(held));
    }
    let internal = book.and_then(|b| b.checked_add(balance.claimable));
    let token = state
        .book()
        .token(balance.token)
        .map(|t| format!("{:#x}", t.address));
    let rows: Vec<Value> = rows
        .iter()
        .map(|r| {
            json!({
                "address": format!("{:#x}", r.owner),
                "balance": r.balance.filter(|_| r.current()).map(|b| b.to_string()),
                "readBlock": r.read_block,
                "touchedBlock": r.touched_block,
                "current": r.current(),
            })
        })
        .collect();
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
    let (figures, accounts) = at_view(&served.publisher, &meta, |s| {
        derived_balances(s, owner).map(|figures| (figures, owner_accounts(s, owner)))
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
                balance_json(
                    s,
                    b,
                    by_token.get(&b.token).map_or(&[][..], Vec::as_slice),
                    &accounts,
                )
            })
            .collect::<Result<Vec<_>, _>>()
    })??;
    let body = json!({ "meta": meta, "balances": balances, "asOfBlock": meta.synced_block });
    Ok(json_response(StatusCode::OK, &body))
}

/// A strategy's policy (API.md 6.5).
pub(super) fn strategy_json(strategy: &FlipStrategy) -> Value {
    json!({
        "address": format!("{:#x}", strategy.strategy),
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
            let strategy = broker
                .strategy
                .and_then(|s| book.strategy(s))
                .map(strategy_json);
            let delegates: Vec<Value> = book
                .delegates()
                .filter(|((of, _), _)| of == clone)
                .map(|((_, who), d)| {
                    let permissions: BTreeMap<String, bool> = d
                        .market_permissions
                        .iter()
                        .map(|(m, allowed)| (m.0.to_string(), *allowed))
                        .collect();
                    let inflow: BTreeMap<String, Value> = d
                        .inflow
                        .iter()
                        .map(|(token, i)| {
                            (
                                format!("{token:#x}"),
                                json!({ "remaining": i.remaining.to_string(), "set": i.set }),
                            )
                        })
                        .collect();
                    json!({
                        "who": format!("{who:#x}"),
                        "generation": d.generation,
                        "expiry": d.expiry,
                        "actions": d.actions,
                        "allMarkets": d.all_markets,
                        "retired": d.retired,
                        "marketPermissions": permissions,
                        "inflow": inflow,
                    })
                })
                .collect();
            json!({
                "clone": format!("{clone:#x}"),
                "paused": broker.paused,
                "createdBlock": broker.created_block,
                "createdTime": broker.created_time,
                "homeMarketId": broker.home_market_id.map(|m| m.0),
                "strategy": strategy,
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
