// SPDX-License-Identifier: MIT
pragma solidity 0.8.38;

// The tokens of the attribution harness (docs/VERIFICATION.md 2, "Setup"): a standard ERC-20 that logs every Transfer,
// a fee-on-transfer token whose fee its owner turns on during a run (P4, S6), a token whose transfers call back into
// the book (A4), and tokens whose transfers run their holders' or recipients' hooks (S8, counterexamples the
// attribution rules, EVENTS.md 7.4, must hold against). Test-only: anyone mints.

/// A standard ERC-20 that logs every Transfer at its amount.
contract HarnessToken {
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
        _move(msg.sender, to, amount);
        return true;
    }

    function transferFrom(address from, address to, uint256 amount) external returns (bool) {
        uint256 allowed = allowance[from][msg.sender];
        if (allowed != type(uint256).max) allowance[from][msg.sender] = allowed - amount;
        _move(from, to, amount);
        return true;
    }

    function _move(address from, address to, uint256 amount) internal virtual {
        balanceOf[from] -= amount;
        balanceOf[to] += amount;
        emit Transfer(from, to, amount);
    }
}

/// A token that takes a fee on every transfer once its owner sets one, as USDT can: the fee goes to the owner, logged as
/// a Transfer of its own before the rest. The book refuses its pulls while the fee is on (A5: FeeOnTransfer); its pushes
/// log less than the book moved (S6).
contract FeeToken is HarnessToken {
    /// The fee's denominator.
    uint256 private constant BPS = 10_000;

    address public immutable owner;
    uint256 public feeBps;

    constructor(string memory name_, string memory symbol_, uint8 decimals_, address owner_)
        HarnessToken(name_, symbol_, decimals_)
    {
        owner = owner_;
    }

    function setFee(uint256 bps) external {
        require(msg.sender == owner, "FeeToken: not the owner");
        require(bps < BPS, "FeeToken: fee too high");
        feeBps = bps;
    }

    function _move(address from, address to, uint256 amount) internal override {
        uint256 fee = amount * feeBps / BPS;
        if (fee == 0) {
            super._move(from, to, amount);
            return;
        }
        balanceOf[from] -= amount;
        balanceOf[owner] += fee;
        balanceOf[to] += amount - fee;
        emit Transfer(from, owner, fee);
        emit Transfer(from, to, amount - fee);
    }
}

/// A token whose transfers made by the book call back into it: each tries `withdraw(this, 0)`, which the book refuses
/// while an entry that settles holds its lock (A4). The token ignores the refusal, so the book's own transfer goes on;
/// the call tree shows the refused frame. A transfer the book does not make (a pay callback's, a wallet's) calls nothing.
contract HookToken is HarnessToken {
    address public immutable book;

    constructor(string memory name_, string memory symbol_, uint8 decimals_, address book_)
        HarnessToken(name_, symbol_, decimals_)
    {
        book = book_;
    }

    function _move(address from, address to, uint256 amount) internal override {
        super._move(from, to, amount);
        if (msg.sender == book) {
            // A4: expected to revert (Locked); the outcome is read from the call tree, not here
            (bool ok,) = book.call(abi.encodeWithSignature("withdraw(address,uint256)", address(this), 0));
            ok;
        }
    }
}

/// WETH9 as deployed on mainnet, events included: `deposit` (and a plain payment) wraps and logs Deposit,
/// `withdraw` unwraps with `transfer` and logs Withdrawal, and every transfer logs Transfer, as WETH9's does. (The
/// periphery's MockWETH logs no Transfer, which no chain's WETH does.)
contract HarnessWETH {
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

/// A hostile token: each transfer of it into the book also sends `bounce` of another token, which it holds, to the book,
/// from inside the pull (a counterexample the attribution rules, EVENTS.md 7.4, must hold against: a clone's two-token
/// batch).
contract HostileToken is HarnessToken {
    address public immutable book;
    HarnessToken public immutable other;
    uint256 public immutable bounce;

    constructor(string memory name_, string memory symbol_, address book_, HarnessToken other_, uint256 bounce_)
        HarnessToken(name_, symbol_, 18)
    {
        book = book_;
        other = other_;
        bounce = bounce_;
    }

    function _move(address from, address to, uint256 amount) internal override {
        super._move(from, to, amount);
        if (to == book && amount != 0 && other.balanceOf(address(this)) >= bounce) {
            other.transfer(book, bounce);
        }
    }
}

/// What a recipient registered with a `ReceiverHookToken` runs when it is sent some, as an ERC-777 `tokensReceived`.
interface ITokensRecipient {
    function tokensReceived(address from, uint256 amount) external;
}

/// A token that calls a registered recipient's hook after each transfer to it, as ERC-777 does.
contract ReceiverHookToken is HarnessToken {
    mapping(address => bool) public registered;

    constructor(string memory name_, string memory symbol_) HarnessToken(name_, symbol_, 18) {}

    function register() external {
        registered[msg.sender] = true;
    }

    function _move(address from, address to, uint256 amount) internal override {
        super._move(from, to, amount);
        if (registered[to]) ITokensRecipient(to).tokensReceived(from, amount);
    }
}

/// A recipient registered with a `ReceiverHookToken` whose hook sends `amount` of another token, which it holds, to the
/// book (a counterexample the attribution rules, EVENTS.md 7.4, must hold against: a router take's recipient that pays
/// the input token in).
contract HookedRecipient is ITokensRecipient {
    address public immutable book;
    HarnessToken public immutable paid;
    uint256 public immutable amount;

    constructor(address book_, HarnessToken paid_, uint256 amount_, ReceiverHookToken hooked) {
        book = book_;
        paid = paid_;
        amount = amount_;
        hooked.register();
    }

    function tokensReceived(address, uint256) external {
        if (paid.balanceOf(address(this)) >= amount) paid.transfer(book, amount);
    }
}

/// What a holder registered with a `SenderHookToken` runs when someone else moves its tokens into the book, as ERC-777's
/// `tokensToSend`, before the move.
interface ITokensSender {
    function tokensToSend(uint256 amount) external;
}

/// A token that calls a registered holder's hook when another than the holder (the book, a clone's pay callback) moves
/// the holder's tokens into the book, before the move, as ERC-777 calls `tokensToSend` (S8: the owner's own code sending
/// the owner's tokens to the book inside another's settle). The holder's own transfers run no hook.
contract SenderHookToken is HarnessToken {
    address public immutable book;
    mapping(address => bool) public registered;

    constructor(string memory name_, string memory symbol_, address book_) HarnessToken(name_, symbol_, 18) {
        book = book_;
    }

    function register() external {
        registered[msg.sender] = true;
    }

    function _move(address from, address to, uint256 amount) internal override {
        bool hooked = to == book && msg.sender != from && registered[from];
        if (hooked) ITokensSender(from).tokensToSend(amount);
        super._move(from, to, amount);
    }
}
