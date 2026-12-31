// SPDX-License-Identifier: MIT
pragma solidity 0.8.38;

/// The contract `Z` of ACCEPTANCE.md 8: it makes each call it is given from itself, in order, with the call's value,
/// so that one transaction goes through two routers; the first call that fails reverts them all with its reason.
/// `tools/chain/placed.sh` builds it and the tests place its runtime code at an address of their own.
contract Calls {
    struct Call {
        address target;
        uint256 value;
        bytes data;
    }

    /// A router sends back the native currency a swap did not spend.
    receive() external payable {}

    function run(Call[] calldata calls) external payable {
        for (uint256 i; i < calls.length; ++i) {
            (bool success, bytes memory answer) = calls[i].target.call{value: calls[i].value}(calls[i].data);
            if (!success) {
                assembly {
                    revert(add(answer, 32), mload(answer))
                }
            }
        }
    }
}
