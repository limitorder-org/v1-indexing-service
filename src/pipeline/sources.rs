//! What a deployment's routers, BrokerFactories and FlipStrategyFactories are to become (SYNC.md 7.9). A deployment
//! goes by the lists of its state; the configuration says what they are to become, and the writer compares the two
//! once, as the deployment's pipeline starts. Equal, nothing is read. Otherwise [`fate`] says of each configured entry
//! that the state has it, or that it is added, or refused and why; one batch (`ask`) reads what that rests on, at one
//! block. A first start takes the configuration's lists whole, once its current contracts answer as such
//! ([`check_current`], 7.1).

use alloy_primitives::Address;
use olobook_core::state::{DeploymentState, FlipFactory, Sources};
use std::collections::BTreeSet;

use crate::rpc::RpcTransport;
use crate::rpc::agree::{AgreeError, Pool};

mod ask;

use ask::{Roles, ask};

/// An entry of the lists. The same address in another list, or with another BrokerFactory, is another entry.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Entry {
    Router(Address),
    BrokerFactory(Address),
    FlipFactory(FlipFactory),
}

impl Entry {
    fn address(&self) -> Address {
        match self {
            Self::Router(address) | Self::BrokerFactory(address) => *address,
            Self::FlipFactory(factory) => factory.address,
        }
    }
}

/// What becomes of a configured entry (SYNC.md 7.9).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Fate {
    /// The state has it.
    Known,
    /// It is added.
    Added,
    /// It stays out.
    Refused(Refusal),
}

/// Why a configured entry stays out (SYNC.md 7.9).
#[derive(Clone, Copy, Debug, PartialEq, Eq, thiserror::Error)]
enum Refusal {
    #[error("the state lists its address otherwise, which stays")]
    ListedOtherwise,
    #[error("its address has code, so its past was not read")]
    HasCode,
    #[error("the BrokerFactory it serves is refused")]
    BrokerFactoryRefused,
}

/// What becomes of the configured `entry` beside the entries `present` of the state, the contracts `deployed` having code
/// (SYNC.md 7.9). A FlipStrategyFactory's BrokerFactory is configured with it (CONFIG.md 3.4) and shares its refusal.
fn fate(entry: &Entry, present: &[Entry], deployed: &BTreeSet<Address>) -> Fate {
    if present.contains(entry) {
        return Fate::Known;
    }
    if present
        .iter()
        .any(|listed| listed.address() == entry.address())
    {
        return Fate::Refused(Refusal::ListedOtherwise);
    }
    if deployed.contains(&entry.address()) {
        return Fate::Refused(Refusal::HasCode);
    }
    if let Entry::FlipFactory(factory) = entry
        && let serves = Entry::BrokerFactory(factory.broker_factory)
        && let Fate::Refused(_) = fate(&serves, present, deployed)
    {
        return Fate::Refused(Refusal::BrokerFactoryRefused);
    }
    Fate::Added
}

/// SYNC.md 7.9: what `configured` makes of the lists of `state`, asked at the agreed head, or at the cursor when that
/// is higher; nothing is asked when nothing is new. An entry refused and a contract that does not become a current one
/// are logged, and the refused counted in `olobook_sources_missing` (9).
pub async fn settle<T: RpcTransport>(
    rpc: &Pool<T>,
    state: &DeploymentState,
    configured: &Sources,
) -> Result<Sources, AgreeError> {
    let now = state.book().sources();
    let (present, configured) = (entries(now), entries(configured));
    let fated = |deployed: &BTreeSet<Address>| -> Vec<(Entry, Fate)> {
        let fate = |entry: &Entry| (*entry, fate(entry, &present, deployed));
        configured.iter().map(fate).collect()
    };
    let chosen = |fated: &[(Entry, Fate)], fates: &[Fate]| -> Vec<Entry> {
        let chosen = fated.iter().filter(|(_, fate)| fates.contains(fate));
        chosen.map(|(entry, _)| *entry).collect()
    };

    // before any answer, no address new to the state has code; a current contract of the lists with nothing added is
    // asked for its role when it is not the state's
    let asked = fated(&BTreeSet::new());
    let new: Vec<Address> = (chosen(&asked, &[Fate::Added]).iter())
        .map(Entry::address)
        .collect();
    let known = lists(&merged(&present, &chosen(&asked, &[Fate::Known])));
    let mut roles = Roles::of(state.config().book, &known, now);
    let mut deployed = BTreeSet::new();
    if !new.is_empty() || !roles.is_empty() {
        let at = rpc.head().await?.max(state.book().cursor().block);
        deployed = ask(rpc, (&new, &mut roles), at).await?;
    }

    let answered = fated(&deployed);
    let wanted = merged(&present, &chosen(&answered, &[Fate::Known, Fate::Added]));
    let unproven = unproven(&lists(&wanted), now, &roles);
    let settled = lists(&if unproven.is_empty() {
        wanted
    } else {
        // the state's order, what is added in front
        merged(&wanted, &present)
    });
    report(rpc.label(), &answered, (&unproven, &roles));
    if settled != *now {
        tracing::info!(chain = rpc.label(), sources = ?settled, "the routers and factories change with the next block");
    }
    Ok(settled)
}

/// The entries refused, and the contracts that do not become current ones, each logged with why (SYNC.md 7.9, 9).
fn report(chain: &str, configured: &[(Entry, Fate)], (unproven, roles): (&[Address], &Roles)) {
    let mut refused = 0_usize;
    for (entry, fate) in configured {
        if let Fate::Refused(why) = fate {
            refused = refused.saturating_add(1); // a count of the configuration's entries
            tracing::error!(chain, ?entry, %why, "a configured router or factory refused");
        }
    }
    crate::metrics::sources_missing(chain, refused);
    for contract in unproven {
        let answered = roles.answered(*contract);
        tracing::error!(
            chain,
            %contract,
            answered,
            "a router or factory does not answer as a current one must: the lists keep their order"
        );
    }
}

/// The contracts that `becoming` makes current and `now` does not, without those proven by their `roles`. A new address
/// has no code, so none proves it; where `now` has no current one there is none to keep, and a new one becomes it
/// (SYNC.md 7.9).
fn unproven(becoming: &Sources, now: &Sources, roles: &Roles) -> Vec<Address> {
    let changed = currents(becoming).into_iter().zip(currents(now));
    changed
        .filter(|(becomes, is)| becomes != is)
        .filter_map(|(becomes, is)| {
            let becomes = becomes?;
            let first = is.is_none() && !roles.ask_of(becomes);
            (!first && !roles.prove(becomes)).then_some(becomes)
        })
        .collect()
}

/// SYNC.md 7.1: the first of the current router, BrokerFactory and FlipStrategyFactory of `configured` that does not
/// answer, at the agreed head, as 7.9 asks of one that is to become current, and what it answered; none when each does.
pub async fn check_current<T: RpcTransport>(
    rpc: &Pool<T>,
    book: Address,
    configured: &Sources,
) -> Result<Option<(Address, String)>, AgreeError> {
    let mut roles = Roles::of(book, configured, &Sources::default());
    if roles.is_empty() {
        return Ok(None);
    }
    let head = rpc.head().await?;
    ask(rpc, (&[], &mut roles), head).await?;
    let wrong = (currents(configured).into_iter().flatten()).find(|current| !roles.prove(*current));
    Ok(wrong.map(|contract| (contract, roles.answered(contract))))
}

/// The entries of `sources`, each list in its order.
fn entries(sources: &Sources) -> Vec<Entry> {
    (sources.routers.iter().copied().map(Entry::Router))
        .chain(
            sources
                .broker_factories
                .iter()
                .copied()
                .map(Entry::BrokerFactory),
        )
        .chain(
            sources
                .flip_factories
                .iter()
                .copied()
                .map(Entry::FlipFactory),
        )
        .collect()
}

/// The lists that `entries` make, each in their order.
fn lists(entries: &[Entry]) -> Sources {
    let mut sources = Sources::default();
    for entry in entries {
        match *entry {
            Entry::Router(address) => sources.routers.push(address),
            Entry::BrokerFactory(address) => sources.broker_factories.push(address),
            Entry::FlipFactory(factory) => sources.flip_factories.push(factory),
        }
    }
    sources
}

/// The entries of `first` that `then` does not have, then those of `then` (SYNC.md 7.9, "The lists").
fn merged(first: &[Entry], then: &[Entry]) -> Vec<Entry> {
    let stay = first.iter().filter(|entry| !then.contains(entry));
    stay.chain(then).copied().collect()
}

/// The current router, BrokerFactory and FlipStrategyFactory (CONFIG.md 5).
fn currents(sources: &Sources) -> [Option<Address>; 3] {
    [
        sources.current_router(),
        sources.current_broker_factory(),
        sources.current_flip_factory(),
    ]
}

#[cfg(test)]
mod tests;
