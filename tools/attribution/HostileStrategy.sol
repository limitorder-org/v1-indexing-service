// SPDX-License-Identifier: MIT
pragma solidity 0.8.38;

import {HarnessToken} from "./HarnessTokens.sol";

// A strategy that is no FlipStrategy (docs/VERIFICATION.md 1, A7 and A8: a call of any contract in the middle of a bulk
// or a route): a bulk's Flip operation or a route's FLIPS hop may name it, and its `flip` then acts as itself while the
// book is unlocked, between the bulk's or the route's book calls.

/// `flip` sends the amount its order word's position (bits 0-31) and its `restPos` (bits 32-63) name, when it is not 0,
/// of its own TKB, or of its TKA when `probes` is 1, to the book's address in a plain transfer: a route's FLIPS hop or a
/// bulk's Flip naming it places a transfer of an amount and a token the caller chose between two book calls (S5's
/// corpus cases: a hop's `paid` of its input, another amount, another token). With an amount of 0 it deposits `amount`
/// of its own TKB into its own book account, then sends as much to the book's address. Either while it holds enough; it
/// returns nothing that names a rest, so the take after it goes on as given.
contract HostileStrategy {
    address public immutable book;
    HarnessToken public immutable token;
    HarnessToken public immutable other;
    uint256 public immutable amount;

    constructor(address book_, HarnessToken token_, HarnessToken other_, uint256 amount_) {
        book = book_;
        token = token_;
        other = other_;
        amount = amount_;
        token_.approve(book_, type(uint256).max);
    }

    function flip(uint256, uint256 order, uint32 restPos, uint8 probes) external returns (uint256 rest, uint256 stored) {
        uint256 named = uint256(uint32(order)) | uint256(restPos) << 32;
        if (named != 0) {
            HarnessToken sent = probes == 1 ? other : token;
            if (sent.balanceOf(address(this)) >= named) sent.transfer(book, named);
            return (rest, stored);
        }
        if (token.balanceOf(address(this)) >= 2 * amount) {
            (bool ok,) = book.call(abi.encodeWithSignature("deposit(address,uint256)", address(token), amount));
            ok;
            token.transfer(book, amount);
        }
        return (rest, stored);
    }
}
