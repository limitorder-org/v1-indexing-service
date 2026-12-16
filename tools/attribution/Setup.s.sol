// SPDX-License-Identifier: MIT
pragma solidity 0.8.38;

// The chain of the attribution harness (docs/VERIFICATION.md 2, "Setup"), before a run's first transaction. Run once
// by tools/attribution/generate.sh, broadcast on a fresh anvil, inside a build of v1-periphery (its lib/v1-core at
// 8ae05c4: the contracts of VERIFICATION.md 1), copied to script/attribution/:
//
// - the deployment as on mainnet, from the shipping artifacts: the book's extension and the book (the book's owner D its
//   fee recipient), the global maker share, WETH (WETH9, its events included), the router, the BrokerFactory and the
//   FlipStrategyFactory;
// - the harness's contracts: two standard tokens, the fee-on-transfer token (no fee yet), the callback token, the
//   hostile token, the token with recipients' hooks (with its hooked recipient) and the token with holders' hooks, a
//   strategy that is no FlipStrategy, the Sequencer and the actors' `Actor` code (each actor's EOA delegates to it:
//   generate.sh sets the delegation);
// - eight markets over those tokens and WETH;
// - each actor's tokens and allowances, and the owners' clones: some with a FlipStrategy (its flips enabled), some
//   with delegates.
//
// Every actor is one of anvil's default accounts (the mnemonic below). It writes every address the harness reads to
// deployments/attribution/deployment.json.

import {Script} from "forge-std/Script.sol";
import {IOloBook} from "olobook/src/interfaces/IOloBook.sol";
import {IOloBookExt} from "olobook/src/interfaces/IOloBookExt.sol";
import {Artifacts} from "../olo/Artifacts.sol";
import {DelegateInit} from "../../src/broker/IBroker.sol";
import {IBrokerFactory, ModuleSetup} from "../../src/broker/IBrokerFactory.sol";
import {FlipPolicy, IFlipStrategy} from "../../src/hosting/IFlipStrategy.sol";
import {
    FeeToken,
    HarnessToken,
    HarnessWETH,
    HookToken,
    HookedRecipient,
    HostileToken,
    ReceiverHookToken,
    SenderHookToken
} from "./HarnessTokens.sol";
import {HostileStrategy} from "./HostileStrategy.sol";
import {Actor, Sequencer} from "./Sequencer.sol";

contract Setup is Script {
    string internal constant MNEMONIC = "test test test test test test test test test test test junk";
    string internal constant DEPLOYMENT = "deployments/attribution/deployment.json";

    /// The actors, by their anvil account index: the book's owner, three owners, two wallets, a third party, and the
    /// driver that sends the Sequencer's transactions.
    uint256 internal constant D = 0;
    uint256 internal constant O1 = 1;
    uint256 internal constant O2 = 2;
    uint256 internal constant O3 = 3;
    uint256 internal constant W1 = 4;
    uint256 internal constant W2 = 5;
    uint256 internal constant T = 6;
    uint256 internal constant X = 7;
    uint256 internal constant ACTORS = 8;

    /// The book's fee floor and maker share, and each market's fee, grid and least order (as the acceptance chain's).
    uint256 internal constant FEE_FLOOR_PPM = 50;
    uint24 internal constant MAKER_BPS = 7500;
    uint24 internal constant MARKET_FEE_PPM = 500;
    uint8 internal constant SIG_FIGS = 4;
    uint96 internal constant MIN_QUOTE = 1000;
    /// A seat's expiry, far past any run.
    uint64 internal constant FAR = 4_000_000_000;
    /// What the hostile token sends to the book with each pull of it, and the hooked recipient with each payment to it:
    /// 1 TKB; and the TKB each holds for that: 10^6 TKB.
    uint256 internal constant BOUNCE = 1e6;
    uint256 internal constant HELD = 1e12;
    /// Each actor's tokens: 10^12 whole tokens, and 1,000 ETH wrapped.
    uint256 internal constant WHOLE = 1e12;
    uint256 internal constant WRAPPED = 1000 ether;

    uint256[ACTORS] internal keys;
    address[ACTORS] internal who;

    address internal ext;
    IOloBook internal book;
    address internal weth;
    address internal router;
    address internal brokerFactory;
    address internal flipFactory;
    address internal sequencer;
    address internal actorCode;
    HarnessToken internal tka;
    HarnessToken internal tkb;
    FeeToken internal fee;
    HookToken internal hook;
    HostileToken internal host;
    ReceiverHookToken internal rcpt;
    SenderHookToken internal shk;
    address internal recipient;
    address internal hostile;
    uint32[] internal markets;
    address[2][] internal marketTokens;
    string internal clonesJson;

    function deploy() external {
        for (uint256 i; i < ACTORS; ++i) {
            keys[i] = vm.deriveKey(MNEMONIC, uint32(i));
            who[i] = vm.addr(keys[i]);
        }
        (string memory bookArt, string memory extArt) = Artifacts.requireBook(Artifacts.CORE_OUT);
        Artifacts.requireRouter(Artifacts.ROUTER_ART);
        Artifacts.requireFactories();

        // deployCode creates one level down: each broadcast is one transaction of its own, one block each
        vm.startBroadcast(keys[D]);
        ext = vm.deployCode(extArt);
        book = IOloBook(vm.deployCode(bookArt, abi.encode(who[D], ext, FEE_FLOOR_PPM)));
        IOloBookExt(address(book)).setGlobalMakerShare(MAKER_BPS);
        weth = address(new HarnessWETH());
        tka = new HarnessToken("Token A", "TKA", 18);
        tkb = new HarnessToken("Token B", "TKB", 6);
        fee = new FeeToken("Fee Token", "FEE", 18, who[D]);
        hook = new HookToken("Hook Token", "HOOK", 18, address(book));
        host = new HostileToken("Hostile Token", "HOST", address(book), tkb, BOUNCE);
        rcpt = new ReceiverHookToken("Receiver Hook Token", "RCPT");
        shk = new SenderHookToken("Sender Hook Token", "SHK", address(book));
        recipient = address(new HookedRecipient(address(book), tkb, BOUNCE, rcpt));
        tkb.mint(address(host), HELD);
        tkb.mint(recipient, HELD);
        hostile = address(new HostileStrategy(address(book), tkb, tka, BOUNCE));
        tkb.mint(hostile, HELD);
        tka.mint(hostile, HELD * 1e12);
        // the listings first: the router reads WETH's registry id when it is built
        _list(address(tka), address(tkb));
        _list(weth, address(tkb));
        _list(address(tka), weth);
        _list(address(fee), address(tkb));
        _list(address(hook), address(tkb));
        _list(address(host), address(tkb));
        _list(address(rcpt), address(tkb));
        _list(address(shk), address(tkb));
        router = vm.deployCode(Artifacts.ROUTER_ART, abi.encode(address(book), weth));
        brokerFactory = vm.deployCode(Artifacts.BROKER_FACTORY_ART, abi.encode(address(book)));
        flipFactory = vm.deployCode(Artifacts.FLIP_FACTORY_ART, abi.encode(address(book), brokerFactory));
        sequencer = address(new Sequencer());
        actorCode = address(new Actor(sequencer, address(book)));
        for (uint256 i = O1; i <= T; ++i) {
            _mintTo(who[i]);
        }
        vm.stopBroadcast();

        for (uint256 i = O1; i <= T; ++i) {
            vm.startBroadcast(keys[i]);
            HarnessWETH(payable(weth)).deposit{value: WRAPPED}();
            _approveAll(router);
            _approveAll(address(book));
            // the hooks of the tokens that call holders and recipients: each actor's `Actor` code runs them, doing
            // nothing until the actor sets its hooks (Sequencer.sol); the owners are paid by swaps they pay (S8)
            shk.register();
            if (i <= O3) rcpt.register();
            vm.stopBroadcast();
        }
        _clones();
        _write();
    }

    function _list(address base, address quote) internal {
        marketTokens.push([base, quote]);
        markets.push(
            IOloBookExt(address(book)).listMarketQuote{value: book.listingFeeCurrent()}(
                base, quote, MARKET_FEE_PPM, SIG_FIGS, MIN_QUOTE, 0
            )
        );
    }

    function _mintTo(address to) internal {
        tka.mint(to, WHOLE * 1e18);
        tkb.mint(to, WHOLE * 1e6);
        fee.mint(to, WHOLE * 1e18);
        hook.mint(to, WHOLE * 1e18);
        host.mint(to, WHOLE * 1e18);
        rcpt.mint(to, WHOLE * 1e18);
        shk.mint(to, WHOLE * 1e18);
    }

    function _approveAll(address spender) internal {
        tka.approve(spender, type(uint256).max);
        tkb.approve(spender, type(uint256).max);
        fee.approve(spender, type(uint256).max);
        hook.approve(spender, type(uint256).max);
        host.approve(spender, type(uint256).max);
        rcpt.approve(spender, type(uint256).max);
        shk.approve(spender, type(uint256).max);
        HarnessWETH(payable(weth)).approve(spender, type(uint256).max);
    }

    /// The owners' clones: O1 one plain clone; O2 one with a FlipStrategy and W1 as delegate, and a plain one; O3 one
    /// with a FlipStrategy and W2 as delegate, one with T as delegate, and one with a FlipStrategy alone. Each owner
    /// allows its clones every token.
    function _clones() internal {
        _clone(O1, false, D);
        _clone(O2, true, W1);
        _clone(O2, false, D);
        _clone(O3, true, W2);
        _clone(O3, false, T);
        _clone(O3, true, D);
    }

    /// A clone of `owner`, with a FlipStrategy when `hosted`, and `delegate` seated with every action on every market
    /// (none when it is D).
    function _clone(uint256 owner, bool hosted, uint256 delegate) internal {
        DelegateInit[] memory delegates = new DelegateInit[](delegate == D ? 0 : 1);
        if (delegate != D) {
            delegates[0] = DelegateInit({who: who[delegate], expiry: FAR, allMarkets: true, actions: 0});
        }
        ModuleSetup[] memory modules = new ModuleSetup[](hosted ? 1 : 0);
        if (hosted) {
            modules[0] = ModuleSetup({factory: flipFactory, init: "", value: 0, expiry: FAR, allMarkets: true, actions: 0});
        }
        vm.startBroadcast(keys[owner]);
        (address clone, address[] memory made) = IBrokerFactory(brokerFactory).createWith(delegates, modules);
        _approveAll(clone);
        // flips run only under a policy that enables them (IFlipStrategy `FlipPolicy`), any fill eligible
        if (hosted) IFlipStrategy(made[0]).setPolicy(FlipPolicy({enabled: true, minEligibleFilled: 0}));
        vm.stopBroadcast();
        string memory entry = string.concat(
            '{"owner":"',
            vm.toString(who[owner]),
            '","clone":"',
            vm.toString(clone),
            '","strategy":"',
            vm.toString(hosted ? made[0] : address(0)),
            '","delegate":"',
            vm.toString(delegate == D ? address(0) : who[delegate]),
            '"}'
        );
        clonesJson = bytes(clonesJson).length == 0 ? entry : string.concat(clonesJson, ",", entry);
    }

    function _write() internal {
        string memory json = string.concat(
            '{"book":"',
            vm.toString(address(book)),
            '","ext":"',
            vm.toString(ext),
            '","weth":"',
            vm.toString(weth),
            '","router":"',
            vm.toString(router),
            '","brokerFactory":"',
            vm.toString(brokerFactory),
            '","flipFactory":"',
            vm.toString(flipFactory),
            '","sequencer":"',
            vm.toString(sequencer),
            '","actorCode":"',
            vm.toString(actorCode),
            '","recipient":"',
            vm.toString(recipient),
            '","hostileStrategy":"',
            vm.toString(hostile)
        );
        json = string.concat(
            json,
            '","tokens":{"TKA":"',
            vm.toString(address(tka)),
            '","TKB":"',
            vm.toString(address(tkb)),
            '","WETH":"',
            vm.toString(weth),
            '","FEE":"',
            vm.toString(address(fee)),
            '","HOOK":"',
            vm.toString(address(hook)),
            '","HOST":"',
            vm.toString(address(host)),
            '","RCPT":"',
            vm.toString(address(rcpt)),
            '","SHK":"',
            vm.toString(address(shk)),
            '"},"markets":[',
            _markets(),
            '],"clones":[',
            clonesJson,
            "]}"
        );
        vm.writeFile(DEPLOYMENT, json);
    }

    function _markets() internal view returns (string memory out) {
        for (uint256 i; i < markets.length; ++i) {
            out = string.concat(
                out,
                i == 0 ? "" : ",",
                '{"id":',
                vm.toString(uint256(markets[i])),
                ',"base":"',
                vm.toString(marketTokens[i][0]),
                '","quote":"',
                vm.toString(marketTokens[i][1]),
                '"}'
            );
        }
    }
}
