//! The OLO transactions the live tests send to a chain of the pinned contracts (VERIFICATION.md 6, 8; ACCEPTANCE.md 1):
//! calldata written by olobook-core's encoders where the core has the entry (the book's, a clone's and the router's,
//! OLO_INDEXING 3), and by the ABI's rules for the rest (the book extension's listing, the BrokerFactory's `createWith`,
//! an ERC-20's `approve` and `mint`); and the creation code of a new token, which runs an existing token's runtime
//! code with a name and a symbol of its own.

use alloy_primitives::{Address, U256, address, keccak256};
use olobook_core::protocol::calls::{
    BookCall, BrokerCall, Call, RouterCall, Settlement, encode_call,
};
use olobook_core::protocol::market_op::MarketOp;
use serde_json::{Value, json};

/// A transaction's gas limit (as the acceptance steps', tools/chain/replay.py): nothing is estimated.
const GAS: u64 = 5_000_000;

/// The deterministic deployment proxy, at one address on every chain; anvil has it too.
pub(crate) const PROXY: Address = address!("0x4e59b44847b379578588920cA78FbF26C0B4956C");

/// The gas limit of a deployment through the proxy: a factory's, which creates its implementation too, can take more
/// than `GAS` (on a mainnet, where it costs more than on the acceptance chain).
const DEPLOY_GAS: u64 = 12_000_000;

/// One transaction: its sender, its target (none for a creation), its calldata, and what it is.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct Tx {
    pub(crate) from: Address,
    pub(crate) to: Option<Address>,
    pub(crate) data: Vec<u8>,
    pub(crate) what: &'static str,
}

impl Tx {
    /// The `eth_sendTransaction` object.
    pub(crate) fn json(&self) -> Value {
        let gas = if self.to == Some(PROXY) {
            DEPLOY_GAS
        } else {
            GAS
        };
        let mut tx = json!({
            "from": format!("{:#x}", self.from),
            "data": format!("0x{}", alloy_primitives::hex::encode(&self.data)),
            "gas": format!("{gas:#x}"),
        });
        if let Some(to) = self.to {
            tx["to"] = json!(format!("{to:#x}"));
        }
        tx
    }
}

/// An ABI value (the Solidity ABI's encoding: a word, `bytes`, a dynamic array, a tuple).
pub(crate) enum Abi {
    Word(U256),
    Bytes(Vec<u8>),
    Array(Vec<Abi>),
    Tuple(Vec<Abi>),
}

impl Abi {
    pub(crate) fn address(address: Address) -> Abi {
        Abi::Word(U256::from_be_slice(address.as_slice()))
    }

    pub(crate) fn uint(value: u64) -> Abi {
        Abi::Word(U256::from(value))
    }

    fn dynamic(&self) -> bool {
        match self {
            Abi::Word(_) => false,
            Abi::Bytes(_) | Abi::Array(_) => true,
            Abi::Tuple(items) => items.iter().any(Abi::dynamic),
        }
    }

    /// The size of a static value's encoding.
    fn size(&self) -> usize {
        match self {
            Abi::Tuple(items) => items.iter().map(Abi::size).sum(),
            Abi::Word(_) | Abi::Bytes(_) | Abi::Array(_) => 32,
        }
    }

    fn encode(&self) -> Vec<u8> {
        match self {
            Abi::Word(word) => word.to_be_bytes::<32>().to_vec(),
            Abi::Bytes(bytes) => {
                let mut out = U256::from(bytes.len()).to_be_bytes::<32>().to_vec();
                out.extend_from_slice(bytes);
                out.resize(32 + bytes.len().div_ceil(32) * 32, 0);
                out
            }
            Abi::Array(items) => {
                let mut out = U256::from(items.len()).to_be_bytes::<32>().to_vec();
                out.extend(sequence(items));
                out
            }
            Abi::Tuple(items) => sequence(items),
        }
    }
}

/// A sequence's heads, then its dynamic values' tails.
fn sequence(items: &[Abi]) -> Vec<u8> {
    let heads: usize = (items.iter())
        .map(|item| if item.dynamic() { 32 } else { item.size() })
        .sum();
    let (mut head, mut tail) = (Vec::new(), Vec::new());
    for item in items {
        if item.dynamic() {
            head.extend(U256::from(heads + tail.len()).to_be_bytes::<32>());
            tail.extend(item.encode());
        } else {
            head.extend(item.encode());
        }
    }
    head.extend(tail);
    head
}

/// The calldata of `signature` with `args`.
pub(crate) fn abi_call(signature: &str, args: Vec<Abi>) -> Vec<u8> {
    let mut data = keccak256(signature.as_bytes())[..4].to_vec();
    data.extend(sequence(&args));
    data
}

fn core(from: Address, to: Address, call: &Call, what: &'static str) -> Tx {
    Tx {
        from,
        to: Some(to),
        data: encode_call(call).unwrap(),
        what,
    }
}

/// A book entry's operation (place, modify, cancel, claim, take), sent by `from` to `book`.
pub(crate) fn book_op(from: Address, book: Address, op: MarketOp, what: &'static str) -> Tx {
    core(from, book, &Call::Book(BookCall::Op(op)), what)
}

/// Another book call (a deposit, a withdrawal).
pub(crate) fn book_call(from: Address, book: Address, call: BookCall, what: &'static str) -> Tx {
    core(from, book, &Call::Book(call), what)
}

/// A clone's operation by its owner: `place`, `amend` and `take` with no settlement, `cancel` and `claim` settled in
/// the book (IBROKER).
pub(crate) fn clone_op(owner: Address, clone: Address, op: MarketOp, what: &'static str) -> Tx {
    let settlement = match op {
        MarketOp::Cancel { .. } | MarketOp::Claim { .. } | MarketOp::Batch { .. } => {
            Some(Settlement::Internal)
        }
        MarketOp::Place { .. }
        | MarketOp::Modify { .. }
        | MarketOp::Take { .. }
        | MarketOp::TakeThenRest { .. } => None,
    };
    core(
        owner,
        clone,
        &Call::Broker(BrokerCall::Op { op, settlement }),
        what,
    )
}

/// Another clone call (`depositToBook`, `withdraw`).
pub(crate) fn clone_call(
    owner: Address,
    clone: Address,
    call: BrokerCall,
    what: &'static str,
) -> Tx {
    core(owner, clone, &Call::Broker(call), what)
}

/// A router call.
pub(crate) fn router_call(
    from: Address,
    router: Address,
    call: RouterCall,
    what: &'static str,
) -> Tx {
    core(from, router, &Call::Router(call), what)
}

/// An ERC-20 `approve` of `spender` for every amount.
pub(crate) fn approve(from: Address, token: Address, spender: Address) -> Tx {
    let data = abi_call(
        "approve(address,uint256)",
        vec![Abi::address(spender), Abi::Word(U256::MAX)],
    );
    Tx {
        from,
        to: Some(token),
        data,
        what: "approve",
    }
}

/// The acceptance tokens' `mint`, open to anyone (tools/chain/Acceptance.s.sol `AcceptanceToken`).
pub(crate) fn mint(from: Address, token: Address, to: Address, amount: U256) -> Tx {
    let data = abi_call(
        "mint(address,uint256)",
        vec![Abi::address(to), Abi::Word(amount)],
    );
    Tx {
        from,
        to: Some(token),
        data,
        what: "mint",
    }
}

/// The book owner's listing of `base`/`quote` through the book's extension (`IOloBookExt.listMarketQuote`): it
/// registers either token the book has not registered yet.
pub(crate) fn list_market(
    owner: Address,
    book: Address,
    (base, quote): (Address, Address),
    market: &Value,
) -> Tx {
    let field = |name: &str| {
        U256::from(
            market[name]
                .as_u64()
                .unwrap_or_else(|| market[name].as_str().unwrap().parse().unwrap()),
        )
    };
    let data = abi_call(
        "listMarketQuote(address,address,uint24,uint8,uint96,uint16)",
        vec![
            Abi::address(base),
            Abi::address(quote),
            Abi::Word(field("feePpm")),
            Abi::Word(field("sigFigs")),
            Abi::Word(field("minQuote")),
            Abi::Word(field("positionsToWarm")),
        ],
    );
    Tx {
        from: owner,
        to: Some(book),
        data,
        what: "list a market",
    }
}

/// `BrokerFactory.createWith(delegates, modules)`: a clone for `owner`, and with `strategy` a FlipStrategy module
/// from `flip_factory` for every market and every action (as A2's, ACCEPTANCE.md 2).
pub(crate) fn create_clone(
    owner: Address,
    factory: Address,
    strategy: Option<(Address, u64)>,
) -> Tx {
    let modules: Vec<Abi> = strategy
        .map(|(flip_factory, expiry)| {
            Abi::Tuple(vec![
                Abi::address(flip_factory),
                Abi::Bytes(Vec::new()),
                Abi::uint(0_u64),
                Abi::uint(expiry),
                Abi::uint(1_u64),
                Abi::uint(15_u64),
            ])
        })
        .into_iter()
        .collect();
    let data = abi_call(
        "createWith((address,uint64,bool,uint16)[],(address,bytes,uint256,uint64,bool,uint16)[])",
        vec![Abi::Array(Vec::new()), Abi::Array(modules)],
    );
    Tx {
        from: owner,
        to: Some(factory),
        data,
        what: if strategy.is_some() {
            "create a clone and its strategy"
        } else {
            "create a clone"
        },
    }
}

/// A Solidity short string's storage word: its bytes from the left, its length times two in the last byte.
fn short_string(text: &str) -> [u8; 32] {
    let bytes = text.as_bytes();
    assert!(bytes.len() < 32, "{text} is no short string");
    let mut word = [0; 32];
    word[..bytes.len()].copy_from_slice(bytes);
    word[31] = u8::try_from(bytes.len() * 2).unwrap();
    word
}

/// The creation of a token that runs `runtime` (an acceptance token's code, its decimals immutable in it) with
/// `name` and `symbol` in its first two storage slots, where `AcceptanceToken` keeps them.
pub(crate) fn create_token(from: Address, runtime: &[u8], (name, symbol): (&str, &str)) -> Tx {
    let mut code = Vec::new();
    for (slot, text) in [(0_u8, name), (1, symbol)] {
        // PUSH32 word, PUSH1 slot, SSTORE
        code.push(0x7f);
        code.extend(short_string(text));
        code.extend([0x60, slot, 0x55]);
    }
    let length = u16::try_from(runtime.len()).unwrap();
    // the copy's offset: the 72 bytes above and the 13 below
    let offset = u16::try_from(code.len() + 13).unwrap();
    // PUSH2 length, DUP1, PUSH2 offset, PUSH1 0, CODECOPY, PUSH1 0, RETURN
    code.push(0x61);
    code.extend(length.to_be_bytes());
    code.push(0x80);
    code.push(0x61);
    code.extend(offset.to_be_bytes());
    code.extend([0x60, 0x00, 0x39, 0x60, 0x00, 0xf3]);
    code.extend_from_slice(runtime);
    Tx {
        from,
        to: None,
        data: code,
        what: "create a token",
    }
}

/// The address `CREATE` gives: the last 20 bytes of keccak256(rlp([creator, nonce])).
pub(crate) fn created(creator: Address, nonce: u64) -> Address {
    let mut nonce_rlp = Vec::new();
    match nonce {
        0 => nonce_rlp.push(0x80),
        1..0x80 => nonce_rlp.push(u8::try_from(nonce).unwrap()),
        _ => {
            let bytes = nonce.to_be_bytes();
            let first = bytes.iter().position(|b| *b != 0).unwrap();
            nonce_rlp.push(0x80 + u8::try_from(8 - first).unwrap());
            nonce_rlp.extend_from_slice(&bytes[first..]);
        }
    }
    let mut list = vec![0xc0 + u8::try_from(21 + nonce_rlp.len()).unwrap(), 0x94];
    list.extend_from_slice(creator.as_slice());
    list.extend(nonce_rlp);
    Address::from_slice(&keccak256(&list)[12..])
}
