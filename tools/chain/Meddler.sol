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

/// Rules and an executor of whoever trades with them (v1-periphery docs/OLO_ROUTER.md, "Rules" and "An executor"): each makes
/// the calls that the trade tells it, of the book, of another router or of a token, from itself. ACCEPTANCE.md 8 uses it for
/// what a trade can do on purpose to what is read of it and of others. `tools/chain/placed.sh` builds it and the tests place
/// its runtime code.
contract Meddler {
    struct Call {
        address target;
        bytes data;
    }

    /// The router whose executor this runs as; none otherwise.
    address private router;

    /// Makes `calls` in order; the first that fails reverts them all with its reason.
    function run(Call[] calldata calls) external {
        _run(calls);
    }

    /// Rules: `data` is `(bool hold, Call[] calls)`. The take's output waits when `hold` says so.
    function prepare(uint256, uint256, bytes calldata, bytes calldata data) external returns (bool, bytes memory) {
        (bool hold, Call[] memory calls) = abi.decode(data, (bool, Call[]));
        _run(calls);
        return (hold, "");
    }

    /// Rules: nothing stays.
    function keep(uint256, Sides calldata, Sides calldata, bytes calldata) external pure returns (uint256) {
        return 0;
    }

    /// An executor: `plan` is `(Call[] calls, uint256 says)`, and it answers `says` zero bytes.
    function execute(address, address, uint256, uint256, bytes calldata plan) external returns (bytes memory) {
        (Call[] memory calls, uint256 says) = abi.decode(plan, (Call[], uint256));
        router = msg.sender;
        _run(calls);
        router = address(0);
        return new bytes(says);
    }

    /// The book's callback for what a call of its own pays: the trade's sender does while it runs as an executor, else it does.
    function oloPayCallback(address token, uint256 amount) external {
        if (router != address(0)) IRouter(router).pull(msg.sender, amount);
        else require(IToken(token).transfer(msg.sender, amount), "not paid");
    }

    function _run(Call[] memory calls) private {
        for (uint256 i; i < calls.length; ++i) {
            (bool success, bytes memory answer) = calls[i].target.call(calls[i].data);
            if (!success) {
                assembly {
                    revert(add(answer, 32), mload(answer))
                }
            }
        }
    }
}
