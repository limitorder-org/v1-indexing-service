// SPDX-License-Identifier: MIT
pragma solidity 0.8.38;

interface IToken {
    function transfer(address to, uint256 amount) external returns (bool);
}

interface IRouter {
    function pull(address to, uint256 amount) external;
}

/// What the sender paid, and what was given for it (v1-periphery's IOloRules).
struct Sides {
    uint256 paid;
    uint256 given;
}

/// The two kinds of contract that a trade through a router may name (v1-periphery docs/OLO_ROUTER.md, "Rules" and "An
/// executor"), in one: each does what the trade's own bytes tell it. ACCEPTANCE.md 8 and VERIFICATION.md 2 use it for what
/// no shipping contract does on demand. `tools/chain/placed.sh` builds it and the tests place its runtime code.
contract Told {
    /// Rules: the take's output waits in the router's account.
    function prepare(uint256, uint256, bytes calldata, bytes calldata) external pure returns (bool, bytes memory) {
        return (true, "");
    }

    /// Rules: of the output that waited, `data`'s one word stays with the router, or all of it when that is more.
    function keep(uint256, Sides calldata, Sides calldata, bytes calldata data) external pure returns (uint256) {
        return uint256(bytes32(data));
    }

    /// An executor: `plan` is `(uint256 asks, uint256 gives, bytes says)`. It has the router pay it `asks` of the input, pays
    /// the router `gives` of the output that it holds, and answers `says`, whatever that is.
    function execute(address, address tokenOut, uint256, uint256, bytes calldata plan)
        external
        returns (bytes memory)
    {
        (uint256 asks, uint256 gives, bytes memory says) = abi.decode(plan, (uint256, uint256, bytes));
        IRouter(msg.sender).pull(address(this), asks);
        require(IToken(tokenOut).transfer(msg.sender, gives), "not paid");
        return says;
    }
}
