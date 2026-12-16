// SPDX-License-Identifier: MIT
pragma solidity 0.8.38;

// The Sequencer of the attribution harness (docs/VERIFICATION.md 2, "Setup"): one transaction that runs a list of calls
// of several actors, as a smart wallet or an aggregator would. Every actor is an EOA whose code is a delegation
// (EIP-7702) to `Actor`, set on the frozen chain by tools/attribution/generate.sh: the actor sends a transaction of its
// own as any EOA does, and acts in the Sequencer's transactions through `exec`, as itself (msg.sender at the target).

interface IHarnessERC20 {
    function transfer(address to, uint256 amount) external returns (bool);
}

/// The hooks an actor runs, set by the actor itself (`setHooks`) and kept in its own storage at a fixed slot, as its
/// EOA's code has no constructor: `before` of `sends` sent to the book from a `SenderHookToken` (`sender`) hook before
/// another moves its tokens there, and `received` of `sends` when a token with recipients' hooks (`recipientToken`)
/// pays it.
struct Hooks {
    address sender;
    uint256 before;
    address sends;
    address recipientToken;
    uint256 received;
}

/// What an actor's EOA runs: `exec` for the Sequencer and for itself, the book's pay callback for its own book calls
/// sent with CALLBACK, the hooks of the tokens that call it (S8: the owner's own code sending the owner's tokens to the
/// book inside another's settle), and the native currency it is paid.
contract Actor {
    address public immutable sequencer;
    address public immutable book;
    /// keccak256("olobook.attribution.actor.hooks") - 1
    bytes32 private constant HOOKS = 0xdcb6e6d899ad1aa843048aa305c79afeb4ab72a921d81b44d4041fafc56be179;

    constructor(address sequencer_, address book_) {
        sequencer = sequencer_;
        book = book_;
    }

    function _hooks() private pure returns (Hooks storage h) {
        bytes32 slot = HOOKS;
        assembly ("memory-safe") {
            h.slot := slot
        }
    }

    /// Calls `target` with `value` and `data` as this actor, and bubbles up its revert.
    function exec(address target, uint256 value, bytes calldata data) external payable returns (bytes memory ret) {
        require(msg.sender == sequencer || msg.sender == address(this), "Actor: not the sequencer");
        bool ok;
        (ok, ret) = target.call{value: value}(data);
        if (!ok) {
            assembly ("memory-safe") {
                revert(add(ret, 32), mload(ret))
            }
        }
    }

    /// Sets this actor's hooks (above); only the actor itself, through `exec`.
    function setHooks(Hooks calldata h) external {
        require(msg.sender == address(this), "Actor: not itself");
        Hooks storage s = _hooks();
        s.sender = h.sender;
        s.before = h.before;
        s.sends = h.sends;
        s.recipientToken = h.recipientToken;
        s.received = h.received;
    }

    /// The book's pay callback (IOloPayCallback): first a book call, which the book refuses under the lock of the
    /// entry that called back (A4; read from the call tree), then `amount` of `token` paid to the book.
    function oloPayCallback(address token, uint256 amount) external {
        require(msg.sender == book, "Actor: not the book");
        (bool ok,) = book.call(abi.encodeWithSignature("withdraw(address,uint256)", token, 0));
        ok;
        require(IHarnessERC20(token).transfer(book, amount), "Actor: payment refused");
    }

    /// A `SenderHookToken`'s hook before another moves this actor's tokens into the book: `before` of `sends` sent to
    /// the book first. The book takes a pull only when its balance of the token grows by exactly the amount, so inside
    /// a pull of a token only another token can be sent.
    function tokensToSend(uint256) external {
        Hooks storage h = _hooks();
        if (msg.sender != h.sender || h.before == 0) return;
        IHarnessERC20(h.sends).transfer(book, h.before);
    }

    /// A token with recipients' hooks paying this actor (as ERC-777's `tokensReceived`): `received` of `sends` sent to
    /// the book.
    function tokensReceived(address, uint256) external {
        Hooks storage h = _hooks();
        if (msg.sender != h.recipientToken || h.received == 0) return;
        IHarnessERC20(h.sends).transfer(book, h.received);
    }

    receive() external payable {}
}

/// Runs a list of calls in one transaction, each as its actor (`Actor.exec`), which pays a call's native value from its
/// own balance. A call that reverts is undone alone, so the others still run; `ok` says which did.
contract Sequencer {
    struct Call {
        address actor;
        address target;
        uint256 value;
        bytes data;
    }

    function run(Call[] calldata calls) external returns (bool[] memory ok) {
        ok = new bool[](calls.length);
        for (uint256 i; i < calls.length; ++i) {
            Call calldata c = calls[i];
            (ok[i],) = c.actor.call(abi.encodeCall(Actor.exec, (c.target, c.value, c.data)));
        }
    }
}
