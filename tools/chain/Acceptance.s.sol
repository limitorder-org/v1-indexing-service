// SPDX-License-Identifier: MIT
pragma solidity 0.8.38;

// The acceptance chain of docs/ACCEPTANCE.md, built from tests/acceptance/fixtures/params.json alone: every actor,
// token, market, tick, amount, position, policy and the deployment's order are read from it. tools/chain/generate.sh
// copies this file into a build of the periphery and the core it pins (the commit generate.sh builds from) at
// script/acceptance/ and runs it twice on a fresh anvil:
//
// - `deploy()`, broadcast: params.json's `prologue`, one transaction a block, in its order: the deployment as on
//   mainnet (ACCEPTANCE.md 1) with the shipping artifacts, then the actors' tokens, allowances and deposits. Writes the
//   addresses to deployments/acceptance/deployment.json.
// - `steps()`, simulated only: every transaction of the scenarios, run in order on the deployed chain to check that it
//   passes, and printed as `STEP <label> <from> <to> <calldata>`, with what the scenario makes (A2's strategy, A1's
//   market id) as `MADE <name> <value>`. The variants (B's block X and its replacement X') run on a snapshot and are
//   undone. generate.sh writes them to tests/acceptance/fixtures/steps.json, which the acceptance tests replay with
//   eth_sendTransaction.
//
// Every actor is one of anvil's default accounts. No transaction depends on the block's time: deadlines and expiries
// are params.json's farTime.

import {Script} from "forge-std/Script.sol";
import {console2} from "forge-std/console2.sol";
import {IOloBook, IOloBookCore} from "olobook/src/v2/interfaces/IOloBook.sol";
import {IOloBookExt} from "olobook/src/v2/interfaces/IOloBookExt.sol";
import {MarketLib, MarketWord} from "olobook/src/v2/types/Market.sol";
import {OloMath} from "olobook/src/v2/libraries/OloMath.sol";
import {OloOps} from "olobook/test/v2/OloOps.sol";
import {Artifacts} from "../olo/Artifacts.sol";
import {DelegateInit, IBroker, Settlement} from "../../src/broker/IBroker.sol";
import {IBrokerFactory, ModuleSetup} from "../../src/broker/IBrokerFactory.sol";
import {FlipPolicy, IFlipStrategy} from "../../src/hosting/IFlipStrategy.sol";
import {IOloRouter} from "../../src/router/IOloRouter.sol";

using MarketLib for MarketWord;

/// A standard ERC-20 that logs every Transfer (the epilogue's attribution reads them: EVENTS.md 7.3, 7.4). Anyone mints.
contract AcceptanceToken {
    event Transfer(address indexed from, address indexed to, uint256 value);
    event Approval(address indexed owner, address indexed spender, uint256 value);

    string public name;
    string public symbol;
    uint8 public immutable decimals;
    uint256 public totalSupply;
    mapping(address => uint256) public balanceOf;
    mapping(address => mapping(address => uint256)) public allowance;

    constructor(string memory name_, string memory symbol_, uint8 decimals_) {
        name = name_;
        symbol = symbol_;
        decimals = decimals_;
    }

    function mint(address to, uint256 amount) external {
        totalSupply += amount;
        balanceOf[to] += amount;
        emit Transfer(address(0), to, amount);
    }

    function approve(address spender, uint256 amount) external returns (bool) {
        allowance[msg.sender][spender] = amount;
        emit Approval(msg.sender, spender, amount);
        return true;
    }

    function transfer(address to, uint256 amount) external returns (bool) {
        return _move(msg.sender, to, amount);
    }

    function transferFrom(address from, address to, uint256 amount) external returns (bool) {
        uint256 allowed = allowance[from][msg.sender];
        if (allowed != type(uint256).max) allowance[from][msg.sender] = allowed - amount;
        return _move(from, to, amount);
    }

    function _move(address from, address to, uint256 amount) internal returns (bool) {
        balanceOf[from] -= amount;
        balanceOf[to] += amount;
        emit Transfer(from, to, amount);
        return true;
    }
}

/// WETH9 as deployed on mainnet, events included: `deposit` (a plain payment too, and a call to a function it
/// lacks) wraps and logs Deposit, `withdraw` unwraps with `transfer` (2,300 gas to the receiver) and logs
/// Withdrawal, `approve` logs Approval and every transfer logs Transfer, as WETH9 does (the epilogue's attribution
/// reads the Transfers: EVENTS.md 7.3, 7.4). The periphery's script/olo/MockWETH.sol logs no Transfer and no
/// Approval, unlike any chain's WETH.
contract AcceptanceWETH {
    event Transfer(address indexed src, address indexed dst, uint256 wad);
    event Approval(address indexed src, address indexed guy, uint256 wad);
    event Deposit(address indexed dst, uint256 wad);
    event Withdrawal(address indexed src, uint256 wad);

    string public name = "Wrapped Ether";
    string public symbol = "WETH";
    uint8 public decimals = 18;
    mapping(address => uint256) public balanceOf;
    mapping(address => mapping(address => uint256)) public allowance;

    fallback() external payable {
        deposit();
    }

    receive() external payable {
        deposit();
    }

    function deposit() public payable {
        balanceOf[msg.sender] += msg.value;
        emit Deposit(msg.sender, msg.value);
    }

    function withdraw(uint256 wad) external {
        require(balanceOf[msg.sender] >= wad);
        balanceOf[msg.sender] -= wad;
        payable(msg.sender).transfer(wad);
        emit Withdrawal(msg.sender, wad);
    }

    function totalSupply() external view returns (uint256) {
        return address(this).balance;
    }

    function approve(address guy, uint256 wad) external returns (bool) {
        allowance[msg.sender][guy] = wad;
        emit Approval(msg.sender, guy, wad);
        return true;
    }

    function transfer(address dst, uint256 wad) external returns (bool) {
        return transferFrom(msg.sender, dst, wad);
    }

    function transferFrom(address src, address dst, uint256 wad) public returns (bool) {
        require(balanceOf[src] >= wad);
        if (src != msg.sender && allowance[src][msg.sender] != type(uint256).max) {
            require(allowance[src][msg.sender] >= wad);
            allowance[src][msg.sender] -= wad;
        }
        balanceOf[src] -= wad;
        balanceOf[dst] += wad;
        emit Transfer(src, dst, wad);
        return true;
    }
}

contract Acceptance is Script {
    string internal constant PARAMS = "deployments/acceptance/params.json";
    string internal constant DEPLOYMENT = "deployments/acceptance/deployment.json";

    /// The actors, by their index here; their anvil accounts are params.json's `actors`.
    uint256 internal constant D = 0;
    uint256 internal constant O = 1;
    uint256 internal constant W1 = 2;
    uint256 internal constant W2 = 3;

    /// A route hop's take bits (OloRouter): FROM_PAYER, TO_RECIPIENT, FLIPS.
    uint256 internal constant HOP_FROM_PAYER = 1 << 198;
    uint256 internal constant HOP_TO_RECIPIENT = 1 << 199;
    uint256 internal constant HOP_FLIPS = 1 << 200;
    /// A flip's entry: the byte offset of a pool list's first entry (kind u8 | length u16, OloOps.poolList).
    uint16 internal constant FIRST_ENTRY = 3;
    /// A multicall's settlement through the caller's wallet (core SettleFlags.WALLET), and a Broker Stream's AUTO (bit
    /// 7 of its header byte) on OpKind.Stream (7).
    uint8 internal constant SETTLE_WALLET = 0x02;
    uint8 internal constant STREAM_AUTO = 0x80 | 7;
    /// The pair A15 hosts: the strategy's first (`nextPairId` from 0).
    uint32 internal constant PAIR = 0;

    string internal params;
    uint256[4] internal keys;
    address[4] internal who;
    string internal bookArt;
    string internal extArt;

    // the deployment
    address internal ext;
    IOloBook internal book;
    address internal weth;
    address internal base;
    address internal quote;
    address internal router;
    address internal brokerFactory;
    address internal flipFactory;
    address internal nextClone;

    // the scenario's market and contracts: c its current version's C (version 2 from A22a on), v1 its first's
    MarketWord internal c;
    MarketWord internal v1;
    MarketWord internal k;
    address internal clone;
    address internal strategy;

    function _actors() internal {
        params = vm.readFile(PARAMS);
        string memory mnemonic = vm.parseJsonString(params, ".anvil.mnemonic");
        string[4] memory names = ["D", "O", "W1", "W2"];
        for (uint256 i; i < 4; ++i) {
            uint256 index = vm.parseJsonUint(params, string.concat(".actors.", names[i]));
            keys[i] = vm.deriveKey(mnemonic, uint32(index));
            who[i] = vm.addr(keys[i]);
        }
    }

    function _uint(string memory path) internal view returns (uint256) {
        return vm.parseJsonUint(params, path);
    }

    function _string(string memory path) internal view returns (string memory) {
        return vm.parseJsonString(params, path);
    }

    function _bool(string memory path) internal view returns (bool) {
        return vm.parseJsonBool(params, path);
    }

    function _is(string memory a, string memory b) internal pure returns (bool) {
        return keccak256(bytes(a)) == keccak256(bytes(b));
    }

    function _actor(string memory name) internal pure returns (uint256) {
        if (_is(name, "D")) return D;
        if (_is(name, "O")) return O;
        if (_is(name, "W1")) return W1;
        if (_is(name, "W2")) return W2;
        revert(string.concat("acceptance: no actor ", name));
    }

    function _token(string memory name) internal view returns (address) {
        if (_is(name, "WETH")) return weth;
        if (_is(name, "BASE")) return base;
        if (_is(name, "QUOTE")) return quote;
        revert(string.concat("acceptance: no token ", name));
    }

    // ------------------------------------------------------------------ deploy

    function deploy() external {
        _actors();
        (bookArt, extArt) = Artifacts.requireBook(Artifacts.CORE_OUT);
        Artifacts.requireRouter(Artifacts.ROUTER_ART);
        Artifacts.requireFactories();
        for (uint256 i; vm.keyExistsJson(params, string.concat(".prologue[", vm.toString(i), "]")); ++i) {
            string memory e = string.concat(".prologue[", vm.toString(i), "].");
            // deployCode creates one level down: a one-call broadcast would not reach it
            vm.startBroadcast(keys[_actor(_string(string.concat(e, "from")))]);
            _prologueCall(_string(string.concat(e, "call")), e);
            vm.stopBroadcast();
        }
        _writeDeployment();
    }

    /// One transaction of the prologue: `e` is its entry's path in params.json.
    function _prologueCall(string memory call, string memory e) internal {
        if (_is(call, "deployExt")) {
            ext = vm.deployCode(extArt);
        } else if (_is(call, "deployBook")) {
            address recipient = who[_actor(_string(".book.feeRecipient"))];
            book = IOloBook(vm.deployCode(bookArt, abi.encode(recipient, ext, _uint(".book.globalFeeFloorPpm"))));
        } else if (_is(call, "deployWeth")) {
            weth = address(new AcceptanceWETH());
        } else if (_is(call, "deployToken")) {
            string memory t = string.concat(".tokens.", _string(string.concat(e, "token")), ".");
            address made = address(
                new AcceptanceToken(
                    _string(string.concat(t, "name")), _string(string.concat(t, "symbol")),
                    uint8(_uint(string.concat(t, "decimals")))
                )
            );
            if (_is(_string(string.concat(e, "token")), "BASE")) base = made;
            else quote = made;
        } else if (_is(call, "setGlobalMakerShare")) {
            IOloBookExt(address(book)).setGlobalMakerShare(uint24(_uint(".book.globalMakerBps")));
        } else if (_is(call, "listMarket")) {
            string memory m = string.concat(".prologueMarkets[", vm.toString(_uint(string.concat(e, "market"))), "].");
            IOloBookExt(address(book)).listMarketQuote{value: book.listingFeeCurrent()}(
                _token(_string(string.concat(m, "base"))),
                _token(_string(string.concat(m, "quote"))),
                uint24(_uint(string.concat(m, "feePpm"))),
                uint8(_uint(string.concat(m, "sigFigs"))),
                uint96(_uint(string.concat(m, "minQuote"))),
                0
            );
        } else {
            _prologueCall2(call, e);
        }
    }

    function _prologueCall2(string memory call, string memory e) internal {
        if (_is(call, "deployRouter")) {
            router = vm.deployCode(Artifacts.ROUTER_ART, abi.encode(address(book), weth));
        } else if (_is(call, "deployBrokerFactory")) {
            brokerFactory = vm.deployCode(Artifacts.BROKER_FACTORY_ART, abi.encode(address(book)));
        } else if (_is(call, "deployFlipFactory")) {
            // a FlipStrategyFactory serves its own BrokerFactory's clones alone
            flipFactory = vm.deployCode(Artifacts.FLIP_FACTORY_ART, abi.encode(address(book), brokerFactory));
        } else if (_is(call, "mint")) {
            AcceptanceToken(_token(_string(string.concat(e, "token")))).mint(
                who[_actor(_string(string.concat(e, "to")))], _uint(string.concat(e, "amount"))
            );
        } else if (_is(call, "approve")) {
            AcceptanceToken(_token(_string(string.concat(e, "token")))).approve(
                _spender(_string(string.concat(e, "spender"))), type(uint256).max
            );
        } else if (_is(call, "deposit")) {
            book.deposit(_token(_string(string.concat(e, "token"))), _uint(string.concat(e, "amount")));
        } else {
            revert(string.concat("acceptance: no prologue call ", call));
        }
    }

    function _spender(string memory name) internal returns (address) {
        if (_is(name, "book")) return address(book);
        if (_is(name, "router")) return router;
        if (_is(name, "clone")) {
            // the clone A2 makes is the BrokerFactory's next CREATE
            nextClone = vm.computeCreateAddress(brokerFactory, vm.getNonce(brokerFactory));
            return nextClone;
        }
        revert(string.concat("acceptance: no spender ", name));
    }

    function _writeDeployment() internal {
        require(nextClone != address(0), "acceptance: the prologue allows no clone");
        string memory json = string.concat(
            '{"book":"',
            vm.toString(address(book)),
            '","ext":"',
            vm.toString(ext),
            '","weth":"',
            vm.toString(weth),
            '","base":"',
            vm.toString(base),
            '","quote":"',
            vm.toString(quote),
            '","router":"',
            vm.toString(router)
        );
        json = string.concat(
            json,
            '","brokerFactory":"',
            vm.toString(brokerFactory),
            '","flipFactory":"',
            vm.toString(flipFactory),
            '","clone":"',
            vm.toString(nextClone),
            '"}'
        );
        vm.writeFile(DEPLOYMENT, json);
    }

    // ------------------------------------------------------------------ steps

    function _load() internal {
        string memory dep = vm.readFile(DEPLOYMENT);
        book = IOloBook(vm.parseJsonAddress(dep, ".book"));
        weth = vm.parseJsonAddress(dep, ".weth");
        base = vm.parseJsonAddress(dep, ".base");
        quote = vm.parseJsonAddress(dep, ".quote");
        router = vm.parseJsonAddress(dep, ".router");
        brokerFactory = vm.parseJsonAddress(dep, ".brokerFactory");
        flipFactory = vm.parseJsonAddress(dep, ".flipFactory");
        clone = vm.parseJsonAddress(dep, ".clone");
    }

    /// One transaction of a scenario: run as `actor` (msg.sender and tx.origin), required to pass, and printed.
    function _step(string memory label, uint256 actor, address to, bytes memory data) internal returns (bytes memory ret) {
        vm.prank(who[actor], who[actor]);
        bool ok;
        (ok, ret) = to.call(data);
        if (!ok) {
            console2.log(string.concat("acceptance: step ", label, " reverted"));
            console2.logBytes(ret);
            revert(string.concat("acceptance: step ", label, " reverted"));
        }
        console2.log(
            string.concat("STEP ", label, " ", vm.toString(who[actor]), " ", vm.toString(to), " ", vm.toString(data))
        );
    }

    function _take(bytes memory list, bool buy, uint256 amount) internal view returns (bytes memory) {
        return abi.encodeCall(IOloBookCore.take, (k, list, OloOps.tagW(c, OloOps.takeW(buy, amount, 0))));
    }

    function _place(uint256 actor, string memory label, string memory step, uint256 tick, uint256 amount, uint32 pos)
        internal
    {
        bool bid = _bool(string.concat(".steps.", step, ".isBid"));
        _step(label, actor, address(book), abi.encodeCall(IOloBookCore.place, (k, OloOps.placeW(bid, tick, amount, pos, 0))));
    }

    /// A batch post's orders from params.json's `orders` (each its tick, amount and side), the sides (bit i set for a
    /// bid) and the mask of the indices it names.
    function _orders(string memory step) internal view returns (uint256[4] memory orders, uint8 sides, uint8 mask) {
        for (uint256 i; i < 4; ++i) {
            string memory o = string.concat(".steps.", step, ".orders[", vm.toString(i), "].");
            if (!vm.keyExistsJson(params, string.concat(o, "tick"))) break;
            orders[i] = OloOps.sub(_uint(string.concat(o, "tick")), _uint(string.concat(o, "amount")));
            if (_bool(string.concat(o, "isBid"))) sides |= uint8(1 << i);
            mask |= uint8(1 << i);
        }
    }

    /// A mask from params.json's list of sub-order indices.
    function _indices(string memory path) internal view returns (uint8 mask) {
        uint256[] memory list = vm.parseJsonUintArray(params, path);
        for (uint256 i; i < list.length; ++i) {
            mask |= uint8(1 << list[i]);
        }
    }

    function steps() external {
        _actors();
        _load();
        _a1ToA2();
        _a3ToA7();
        _variantB();
        _a8ToA10();
        _a11ToA13();
        _a14ToA16();
        _a17ToA20();
        _a21ToA23();
        _a24ToA26();
        _a27();
        // D: a block whose only logs are a clone's (DelegateAdded)
        _step(
            "D1",
            O,
            clone,
            abi.encodeCall(
                IBroker.addDelegate,
                (who[W1], _bool(".steps.D1.allMarkets"), uint16(_uint(".steps.D1.actions")), uint64(_uint(".farTime")))
            )
        );
        _c1ToC2();
    }

    function _a1ToA2() internal {
        bytes memory ret = _step(
            "A1",
            D,
            address(book),
            abi.encodeCall(
                IOloBookExt.listMarketQuote,
                (
                    base,
                    quote,
                    uint24(_uint(".market.feePpm")),
                    uint8(_uint(".market.sigFigs")),
                    uint96(_uint(".market.minQuote")),
                    uint16(_uint(".market.positionsToWarm"))
                )
            )
        );
        c = book.configOf(abi.decode(ret, (uint32)));
        k = OloOps.key(c);
        ModuleSetup[] memory modules = new ModuleSetup[](1);
        modules[0] = ModuleSetup({
            factory: flipFactory,
            init: "",
            value: 0,
            expiry: uint64(_uint(".farTime")),
            allMarkets: _bool(".steps.A2.allMarkets"),
            actions: uint16(_uint(".steps.A2.actions"))
        });
        ret = _step(
            "A2", O, brokerFactory, abi.encodeCall(IBrokerFactory.createWith, (new DelegateInit[](0), modules))
        );
        address[] memory made;
        address made0;
        (made0, made) = abi.decode(ret, (address, address[]));
        require(made0 == clone, "acceptance: A2's clone is not the one O allowed");
        strategy = made[0];
        console2.log(string.concat("MADE strategy ", vm.toString(strategy)));
        console2.log(string.concat("MADE marketId ", vm.toString(c.marketId())));
    }

    function _a3ToA7() internal {
        uint32 pos = uint32(_uint(".steps.A3.pos"));
        uint256 tick = _uint(".steps.A3.tick");
        bool bid = _bool(".steps.A3.isBid");
        _place(W1, "A3", "A3", tick, _uint(".steps.A3.amount"), pos);
        bytes memory list = OloOps.poolList(OloOps.poolEntry(pos, tick));
        _step("A4", W2, address(book), _take(list, !bid, _uint(".steps.A4.amount")));
        _step("A5", W1, address(book), abi.encodeCall(IOloBookCore.claim, (k, OloOps.tagW(c, OloOps.posW(pos, 0)))));
        _step("A6", W2, address(book), _take(list, !bid, _uint(".steps.A6.amount")));
        _step("A7", W1, address(book), abi.encodeCall(IOloBookCore.cancel, (k, OloOps.tagW(c, OloOps.posW(pos, 0)))));
    }

    /// B's block X (a' placed at p as A8 places it, and part of it taken) and its replacement X' (a'' at p), each on a
    /// snapshot of the chain after A7, undone after.
    function _variantB() internal {
        uint32 pos = uint32(_uint(".steps.A3.pos"));
        uint256 tick = _uint(".steps.A8.tick");
        uint256 snap = vm.snapshotState();
        _place(W1, "BX.place", "A8", tick, _uint(".steps.A8.amount"), pos);
        bytes memory list = OloOps.poolList(OloOps.poolEntry(pos, tick));
        _step("BX.take", W2, address(book), _take(list, !_bool(".steps.A8.isBid"), _uint(".steps.BX.takeAmount")));
        require(vm.revertToStateAndDelete(snap), "acceptance: revert after X");
        snap = vm.snapshotState();
        _place(W1, "BX2.place", "A8", _uint(".steps.BX2.tick"), _uint(".steps.BX2.amount"), pos);
        require(vm.revertToStateAndDelete(snap), "acceptance: revert after X'");
    }

    function _a8ToA10() internal {
        uint32 pos = uint32(_uint(".steps.A3.pos"));
        _place(W1, "A8", "A8", _uint(".steps.A8.tick"), _uint(".steps.A8.amount"), pos);
        uint256 word = OloOps.modifyW(pos, _uint(".steps.A9.tick"), _uint(".steps.A9.amount"), 0);
        _step("A9", W1, address(book), abi.encodeCall(IOloBookCore.modify, (k, OloOps.tagW(c, word))));
        _step("A10", O, clone, abi.encodeCall(IBroker.depositToBook, (quote, _uint(".steps.A10.amount"))));
    }

    function _a11ToA13() internal {
        uint16 slot = uint16(_uint(".steps.A11.slot"));
        (uint256[4] memory orders, uint8 sides,) = _orders("A11");
        uint256[3] memory w = OloOps.withSides(OloOps.batchW(OloOps.POST, false, slot, 0, 0, orders), sides);
        _step("A11", O, clone, abi.encodeCall(IBroker.manageBatch, (k, w[0], OloOps.wordsOf(w), Settlement.Internal)));
        // A12: W2 takes part of one sub-order (a sell into a bid, a buy from an ask)
        uint256 index = _uint(".steps.A12.index");
        string memory o = string.concat(".steps.A11.orders[", vm.toString(index), "].");
        uint256[4] memory ticks;
        ticks[index] = _uint(string.concat(o, "tick"));
        bytes memory list = OloOps.batchList(OloOps.slotGroup(clone, slot, uint8(1 << index), ticks));
        _step("A12", W2, address(book), _take(list, !_bool(string.concat(o, "isBid")), _uint(".steps.A12.amount")));
        // A13: a modify naming that sub-order only, to the side params.json gives it: a continued modify
        index = _uint(".steps.A13.index");
        uint256[4] memory changed;
        changed[index] = OloOps.sub(_uint(".steps.A13.tick"), _uint(".steps.A13.amount"));
        uint8 side = _bool(".steps.A13.isBid") ? uint8(1 << index) : 0;
        w = OloOps.withSides(OloOps.batchW(OloOps.MODIFY, false, slot, 0, uint8(1 << index), changed), side);
        _step(
            "A13",
            O,
            clone,
            abi.encodeCall(IBroker.manageBatch, (k, OloOps.tagW(c, w[0]), OloOps.wordsOf(w), Settlement.Internal))
        );
    }

    function _a14ToA16() internal {
        FlipPolicy memory policy = FlipPolicy({
            enabled: _bool(".steps.A14.policy.enabled"),
            minEligibleFilled: uint112(_uint(".steps.A14.policy.minEligibleFilled"))
        });
        _step("A14", O, strategy, abi.encodeCall(IFlipStrategy.setPolicy, (policy)));
        // A15a: S hosts pair P (its first), the bid leg funded and the ask leg too, from the clone's account
        uint32 bidPos = uint32(_uint(".steps.A15.pos"));
        uint256 bidTick = _uint(".steps.A15.tick");
        uint32 askPos = uint32(_uint(".steps.A15.askPos"));
        uint256 askTick = _uint(".steps.A15.askTick");
        bytes memory pair = abi.encodePacked(
            bidPos,
            uint32(bidTick),
            uint112(_uint(".steps.A15.amount")),
            askPos,
            uint32(askTick),
            uint112(_uint(".steps.A15.askAmount"))
        );
        _step("A15a", O, strategy, abi.encodeCall(IFlipStrategy.hostPairs, (c, pair, 0)));
        // A15b: W2 sells into the whole bid leg
        (, uint256 bidOpen,,,) = book.orderOf(c, bidPos);
        _step("A15b", W2, address(book), _take(OloOps.poolList(OloOps.poolEntry(bidPos, bidTick)), false, bidOpen));
        _a16(bidOpen, askPos, askTick);
    }

    /// A16: one FLIPS hop: P's flip grows its ask leg (resting) by the bid leg's fills, then W2 buys all of that leg,
    /// paid from its wallet and delivered to it.
    function _a16(uint256 bidFilled, uint32 askPos, uint256 askTick) internal {
        (, uint256 askOpen,,,) = book.orderOf(c, askPos);
        (uint256 q, uint256 units) = OloMath.toUnits(askOpen + bidFilled);
        uint256 grown = units * 10 ** q;
        bytes memory list = OloOps.poolList(OloOps.poolEntry(askPos, askTick));
        uint256 take = OloOps.fokW(true, grown, 0, 0) | HOP_FROM_PAYER | HOP_TO_RECIPIENT | HOP_FLIPS;
        // the flip: strategy 20 | pair id 4 | restPos 4 (not read) | probes 1 | entry 2 | the pair's version tag 7 (0:
        // the hop's version)
        bytes memory hop = abi.encodePacked(
            MarketWord.unwrap(c), take, uint112(0), uint16(list.length), list, uint8(1), strategy, PAIR, uint32(0)
        );
        hop = bytes.concat(hop, abi.encodePacked(uint8(_uint(".steps.A16.probes")), FIRST_ENTRY, uint56(0)));
        uint256 amounts = _uint(".steps.A16.amountIn") | (grown << 128);
        uint256 dest = uint256(uint160(who[W2])) | (_uint(".farTime") << 160);
        require(_is(_string(".steps.A16.caller"), "router"), "acceptance: A16 flips through the router");
        _step("A16", W2, router, abi.encodeCall(IOloRouter.swapRoute, (amounts, dest, hop)));
    }

    /// A21: anyone's flip of P: its ask leg's fills (A16's buy) go into its bid leg, empty since A16 claimed it, so the
    /// bid rests again (a round trip). A22: a fee change makes the market's version 2; W2 sells into P's bid leg in
    /// version 1; then W1's flip of P, named by its version's tag, moves it into version 2. A23: O cancels P.
    function _a21ToA23() internal {
        _step("A21", W1, strategy, abi.encodeCall(IFlipStrategy.flip, (c, uint256(PAIR), 0, 0)));
        v1 = c;
        _step(
            "A22a",
            D,
            address(book),
            abi.encodeCall(IOloBookExt.setMarketFee, (c.marketId(), uint24(_uint(".steps.A22.feePpm")), 0))
        );
        c = book.configOf(v1.marketId());
        require(MarketWord.unwrap(c) != MarketWord.unwrap(v1), "acceptance: A22a made no version");
        uint32 bidPos = uint32(_uint(".steps.A15.pos"));
        bytes memory list = OloOps.poolList(OloOps.poolEntry(bidPos, _uint(".steps.A15.tick")));
        _step(
            "A22b",
            W2,
            address(book),
            abi.encodeCall(IOloBookCore.take, (k, list, OloOps.tagW(v1, OloOps.takeW(false, _uint(".steps.A22.sell"), 0))))
        );
        uint256 tag = (MarketWord.unwrap(v1) >> 174) & ((1 << 50) - 1);
        _step(
            "A22c",
            W1,
            strategy,
            abi.encodeCall(
                IFlipStrategy.flip, (c, uint256(PAIR) | (tag << 206), 0, uint8(_uint(".steps.A22.probes")))
            )
        );
        uint32[] memory ids = new uint32[](1);
        ids[0] = PAIR;
        _step("A23", O, strategy, abi.encodeCall(IFlipStrategy.cancelPairs, (c, ids, Settlement.Internal)));
    }

    /// A24: W1's uncross of slot 1 (index 0's ask below index 3's bid, both in version 1): a multicall of two TAKE ops
    /// alone, through its wallet, which logs two Takes and no Ops. A25: W2's multicall in its account: a TAKE with REST
    /// over W1's ask a' (version 1), its rest a bid in version 2, then a PLACE of an ask in version 2. A26: the clone's
    /// Stream of one TAKE (AUTO): it buys from that ask, the account's shortfall pulled from O's wallet.
    function _a24ToA26() internal {
        uint16 slot = uint16(_uint(".steps.A18.slot"));
        uint256 amount = _uint(".steps.A24.amount");
        uint256[4] memory ticks;
        ticks[0] = _uint(".steps.A18.orders[0].tick");
        ticks[3] = _uint(".steps.A18.orders[3].tick");
        bytes memory buy = OloOps.batchList(OloOps.slotGroup(clone, slot, 1, ticks));
        bytes memory sell = OloOps.batchList(OloOps.slotGroup(clone, slot, 8, ticks));
        bytes memory data = bytes.concat(
            OloOps.header(v1), OloOps.takeOp(0, true, 0, amount, 0, buy), OloOps.takeOp(0, false, 0, amount, 0, sell)
        );
        _step("A24", W1, address(book), abi.encodeCall(IOloBookCore.multicall, (SETTLE_WALLET, data)));

        uint32 aPos = uint32(_uint(".steps.A3.pos"));
        bytes memory overA = OloOps.poolList(OloOps.poolEntry(aPos, _uint(".steps.A9.tick")));
        data = bytes.concat(
            abi.encodePacked(uint8(2), MarketWord.unwrap(v1), MarketWord.unwrap(c)),
            OloOps.takeRestOp(
                0,
                true,
                0,
                _uint(".steps.A25.amount"),
                _uint(".steps.A25.limitTick"),
                uint32(_uint(".steps.A25.restPos")),
                overA
            ),
            OloOps.place(
                1,
                _uint(".steps.A25.place.tick"),
                false,
                _uint(".steps.A25.place.amount"),
                uint32(_uint(".steps.A25.place.pos"))
            )
        );
        _step("A25", W2, address(book), abi.encodeCall(IOloBookCore.multicall, (0, data)));

        uint32 askPos = uint32(_uint(".steps.A25.place.pos"));
        bytes memory overAsk = OloOps.poolList(OloOps.poolEntry(askPos, _uint(".steps.A25.place.tick")));
        bytes memory stream =
            bytes.concat(OloOps.header(c), OloOps.takeOp(0, true, 0, _uint(".steps.A26.amount"), 0, overAsk));
        bytes memory ops = abi.encodePacked(STREAM_AUTO, uint24(stream.length), stream);
        uint256 before = AcceptanceToken(quote).balanceOf(who[O]);
        _step("A26", O, clone, abi.encodeCall(IBroker.runBulk, (Settlement.Internal, ops)));
        require(AcceptanceToken(quote).balanceOf(who[O]) < before, "acceptance: A26 pulled nothing from O's wallet");
    }

    /// A27: kept orders below minQuote (EVENTS.md 4.9). Two pool asks of W1 and a batch ask of C, each taken down to an
    /// open below minQuote, then each modified at its tick and open amount to settle its fills: a direct modify, a
    /// multicall MODIFY and a batch modify, each kept below minQuote.
    function _a27() internal {
        uint256 tick = _uint(".steps.A27.tick");
        uint32 p1 = uint32(_uint(".steps.A27.pos1"));
        uint32 p2 = uint32(_uint(".steps.A27.pos2"));
        uint256 placed = _uint(".steps.A27.amount");
        uint256 sold = _uint(".steps.A27.take");
        _step("A27a", W1, address(book), abi.encodeCall(IOloBookCore.place, (k, OloOps.placeW(false, tick, placed, p1, 0))));
        _step("A27b", W1, address(book), abi.encodeCall(IOloBookCore.place, (k, OloOps.placeW(false, tick, placed, p2, 0))));
        uint16 slot = uint16(_uint(".steps.A27.slot"));
        uint256[4] memory orders;
        orders[0] = OloOps.sub(tick, placed);
        uint256[3] memory w = OloOps.withSides(OloOps.batchW(OloOps.POST, false, slot, 0, 0, orders), 0);
        _step("A27c", O, clone, abi.encodeCall(IBroker.manageBatch, (k, w[0], OloOps.wordsOf(w), Settlement.Internal)));
        _step("A27d", W2, address(book), _take(OloOps.poolList(OloOps.poolEntry(p1, tick)), true, sold));
        _step("A27e", W2, address(book), _take(OloOps.poolList(OloOps.poolEntry(p2, tick)), true, sold));
        uint256[4] memory ticks;
        ticks[0] = tick;
        _step("A27f", W2, address(book), _take(OloOps.batchList(OloOps.slotGroup(clone, slot, 1, ticks)), true, sold));
        (, uint256 open1,,,) = book.orderOf(c, p1);
        _step(
            "A27g", W1, address(book), abi.encodeCall(IOloBookCore.modify, (k, OloOps.tagW(c, OloOps.modifyW(p1, tick, open1, 0))))
        );
        (, uint256 open2,,,) = book.orderOf(c, p2);
        _step(
            "A27h",
            W1,
            address(book),
            abi.encodeCall(IOloBookCore.multicall, (0, bytes.concat(OloOps.header(c), OloOps.modify(0, p2, tick, open2))))
        );
        // the batch ask kept as the take left it: placed less sold (params.json's amounts are whole stored units)
        orders[0] = OloOps.sub(tick, placed - sold);
        w = OloOps.withSides(OloOps.batchW(OloOps.MODIFY, false, slot, 0, 1, orders), 0);
        _step(
            "A27i",
            O,
            clone,
            abi.encodeCall(IBroker.manageBatch, (k, OloOps.tagW(c, w[0]), OloOps.wordsOf(w), Settlement.Internal))
        );
    }

    /// C, after S and D1 (ACCEPTANCE.md 4): W1 rests an ask, then W2 takes all of it through the router in one route
    /// hop, paid from its wallet and delivered to it, so the history after S has rows and the router is touched again.
    function _c1ToC2() internal {
        uint32 pos = uint32(_uint(".steps.C1.pos"));
        uint256 tick = _uint(".steps.C1.tick");
        bool bid = _bool(".steps.C1.isBid");
        _place(W1, "C1", "C1", tick, _uint(".steps.C1.amount"), pos);
        (, uint256 stored,,,) = book.orderOf(c, pos);
        bytes memory list = OloOps.poolList(OloOps.poolEntry(pos, tick));
        uint256 take = OloOps.fokW(!bid, stored, 0, 0) | HOP_FROM_PAYER | HOP_TO_RECIPIENT;
        bytes memory hop = abi.encodePacked(MarketWord.unwrap(c), take, uint112(0), uint16(list.length), list);
        uint256 amounts = _uint(".steps.C2.amountIn") | (stored << 128);
        uint256 dest = uint256(uint160(who[W2])) | (_uint(".farTime") << 160);
        require(_is(_string(".steps.C2.caller"), "router"), "acceptance: C2 takes through the router");
        _step("C2", W2, router, abi.encodeCall(IOloRouter.swapRoute, (amounts, dest, hop)));
    }

    function _a17ToA20() internal {
        _step(
            "A17",
            O,
            clone,
            abi.encodeCall(IBroker.withdraw, (_token(_string(".steps.A17.token")), _uint(".steps.A17.amount")))
        );
        uint16 slot = uint16(_uint(".steps.A18.slot"));
        (uint256[4] memory orders, uint8 sides,) = _orders("A18");
        uint256[3] memory w = OloOps.withSides(OloOps.batchW(OloOps.POST, false, slot, 0, 0, orders), sides);
        _step("A18", O, clone, abi.encodeCall(IBroker.manageBatch, (k, w[0], OloOps.wordsOf(w), Settlement.Internal)));
        // A19: W2 takes the sub-orders params.json names in one take (a sell into bids, a buy from asks, each bounded
        // by the order's tick)
        uint8 taken = _indices(".steps.A19.indices");
        uint256[4] memory ticks;
        for (uint256 i; i < 4; ++i) {
            ticks[i] = orders[i] & 0xffffffff;
        }
        bytes memory list = OloOps.batchList(OloOps.slotGroup(clone, slot, taken, ticks));
        _step("A19", W2, address(book), _take(list, (sides & taken) == 0, _uint(".steps.A19.amount")));
        // A20: C claims the sub-orders params.json names: their fills paid in one call
        w = OloOps.maskW(OloOps.CLAIM, slot, 0, _indices(".steps.A20.indices"));
        _step(
            "A20",
            O,
            clone,
            abi.encodeCall(IBroker.manageBatch, (k, OloOps.tagW(c, w[0]), OloOps.wordsOf(w), Settlement.Internal))
        );
    }
}
