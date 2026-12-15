// SPDX-License-Identifier: MIT
pragma solidity 0.8.38;

/// Multicall3's `aggregate3`, the one function the indexing service calls on it (SYNC.md 5.1), for the acceptance
/// chain, which has no Multicall3: `tools/chain/aggregate3.sh` builds it and the tests place its runtime code at
/// Multicall3's address (`0xcA11bde05977b3631167028862bE2a173976CA11`) after loading the fixture. Same ABI and
/// semantics: each call made in order, a failure allowed when its call says so, each result's success and return data.
contract Aggregate3 {
    struct Call3 {
        address target;
        bool allowFailure;
        bytes callData;
    }

    struct Result {
        bool success;
        bytes returnData;
    }

    function aggregate3(Call3[] calldata calls) external payable returns (Result[] memory returnData) {
        uint256 length = calls.length;
        returnData = new Result[](length);
        for (uint256 i = 0; i < length; ++i) {
            Call3 calldata call = calls[i];
            (bool success, bytes memory data) = call.target.call(call.callData);
            require(success || call.allowFailure, "Multicall3: call failed");
            returnData[i] = Result(success, data);
        }
    }
}
