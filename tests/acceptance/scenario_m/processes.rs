//! The processes of scenario M's runs (ACCEPTANCE.md 8, "Runs"): the three configurations, a writer or follower with a
//! subscriber of its stream, the stage every run goes by (the reference, the database of `P1`, the script's steps held
//! to what each process says), and what the runs read of a process.

use alloy_primitives::{Address, B256};
use olobook_core::state::{FlipFactory, Sources};
use serde_json::Value;
use std::path::{Path, PathBuf};
use std::process::Command;
use std::time::Duration;

use super::script::{Clones, PAIRS, Script, Y};
use super::{agree, one_flip_gets_the_fills, traded};
use crate::reads;
use crate::scenario_a::{assert_equal, outcome};
use crate::scenario_h::claim_read;
use crate::support::anvil::{Anvil, Fixture};
use crate::support::client::{Client, Seen};
use crate::support::contracts;
use crate::support::metrics::series;
use crate::support::pg::TestDb;
use crate::support::recorder::{Heard, Recorder};
use crate::support::service::{
    self, Options, Process, database_url, get, scratch, serve_files, wait_for_finalized,
    wait_for_role, wait_for_synced,
};
use crate::support::tcp_hold::TcpHold;

const CHAIN: u64 = 31_337;

/// The daily export's time (CONFIG.md `snapshots.export.at`); Mc queues its export itself.
pub(super) const EXPORT_AT: &str = "09:00Z";

/// The configurations of ACCEPTANCE.md 8.
#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum Configuration {
    /// Set 1 alone.
    One,
    /// Set 2 listed before set 1, which stays the current one.
    Two,
    /// Set 2 last: its router and factories are the current ones.
    Three,
}

pub(super) fn lists(
    fixture: &Fixture,
    script: &Script<'_>,
    configuration: Configuration,
) -> Sources {
    let (one, two, r3) = (script.set1, script.set2, script.parts.r3);
    let flip = |address, broker_factory| FlipFactory {
        address,
        broker_factory,
    };
    let f1 = flip(one.flip_factory, one.broker_factory);
    let f2 = flip(two.flip_factory, one.broker_factory);
    let f3 = flip(script.flip3, two.broker_factory);
    match configuration {
        Configuration::One => contracts::sources(&fixture.deployment),
        Configuration::Two => Sources {
            routers: vec![two.router, r3, one.router],
            broker_factories: vec![two.broker_factory, one.broker_factory],
            flip_factories: vec![f2, f3, f1],
        },
        Configuration::Three => Sources {
            routers: vec![one.router, two.router, r3],
            broker_factories: vec![one.broker_factory, two.broker_factory],
            flip_factories: vec![f1, f2, f3],
        },
    }
}

/// A process's config on `db` listing `sources`, with anvil's WebSocket and its metrics, and what `options` adds.
pub(super) fn config(
    (fixture, anvil, db): (&Fixture, &Anvil, &TestDb),
    sources: Sources,
    options: Options,
) -> service::Config {
    let options = Options {
        ws: Some(anvil.ws_url()),
        metrics: true,
        sources: Some(sources),
        ..options
    };
    service::config(fixture, (&anvil.url, &database_url(db)), &options)
}

/// A process of a run, with a subscriber of its stream from its start on.
pub(super) struct Member {
    pub(super) process: Process,
    pub(super) recorder: Recorder,
}

impl Member {
    /// Starts a process that serves `head` once it does: a writer, or a follower of the database's writer.
    pub(super) async fn start(config: &service::Config, log: &Path, head: u64) -> Member {
        let process = Process::start(config, &[], log).await;
        wait_for_synced(&process.base, head).await;
        let recorder = Recorder::start(&process.base, CHAIN);
        recorder.loaded().await;
        Member { process, recorder }
    }

    pub(super) async fn follower(config: &service::Config, log: &Path, head: u64) -> Member {
        let member = Member::start(config, log, head).await;
        wait_for_role(&member.process.base, "follower").await;
        member
    }

    pub(super) fn base(&self) -> &str {
        &self.process.base
    }

    pub(super) async fn metrics(&self) -> String {
        let url = self.process.metrics.as_ref().unwrap();
        reqwest::get(url).await.unwrap().text().await.unwrap()
    }

    /// Waits until its subscriber holds the message of block `number`.
    pub(super) async fn heard(&self, number: u64) -> Value {
        for _ in 0..1_200 {
            if let Some(message) = self.recorder.standing().remove(&number) {
                return message;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        let heard: Vec<u64> = self.recorder.standing().into_keys().collect();
        let closes = agree::closes(&self.recorder);
        panic!(
            "{}: no message of block {number}; it holds {heard:?}, closes {closes:?}",
            self.base()
        );
    }

    /// Waits until its subscriber was told of a rollback below block `number` and then of the new block at it.
    pub(super) async fn replaced(&self, number: u64) {
        for _ in 0..1_200 {
            let heard = self.recorder.heard();
            let rolled = |h: &Heard| matches!(h, Heard::Rollback { to } if *to == number - 1);
            if let Some(at) = heard.iter().position(rolled)
                && (heard[at..].iter())
                    .any(|h| matches!(h, Heard::Block { number: n, .. } if *n == number))
            {
                return;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        panic!("block {number} never replaced: {:?}", self.recorder.heard());
    }
}

/// What every run goes by: the reference under configuration 2 and the database of `P1`, the writer under configuration
/// 1, with market M listed; `front` is the address a thick client reaches the writer at.
pub(super) struct Stage<'a> {
    pub(super) fixture: &'a Fixture,
    pub(super) anvil: &'a Anvil,
    pub(super) script: Script<'a>,
    pub(super) dir: PathBuf,
    pub(super) db: TestDb,
    pub(super) reference_db: TestDb,
    pub(super) reference: Member,
    pub(super) front: TcpHold,
    /// The head the processes started at.
    pub(super) start: u64,
}

impl<'a> Stage<'a> {
    /// The stage and `P1`, both processes live.
    pub(super) async fn new(
        name: &str,
        fixture: &'a Fixture,
        anvil: &'a Anvil,
    ) -> Option<(Stage<'a>, Member)> {
        let (db, reference_db) = (TestDb::new().await?, TestDb::new().await?);
        let dir = scratch(&format!("scenario-{name}"));
        let mut script = Script::new(anvil, fixture).await;
        let start = anvil.head().await;
        let two = lists(fixture, &script, Configuration::Two);
        let reference_config = config((fixture, anvil, &reference_db), two, Options::default());
        let reference = Member::start(&reference_config, &dir.join("reference.log"), start).await;
        let one = lists(fixture, &script, Configuration::One);
        let p1_config = config((fixture, anvil, &db), one, Options::default());
        let p1 = Member::start(&p1_config, &dir.join("p1.log"), start).await;
        let front = TcpHold::start().await;
        front.forward_to(p1.base());
        script.chain.follow(&[reference.base(), p1.base()]);
        script.list_market().await;
        script.chain.caught_up().await;
        let stage = Stage {
            fixture,
            anvil,
            script,
            dir,
            db,
            reference_db,
            reference,
            front,
            start,
        };
        Some((stage, p1))
    }

    /// A follower of `P1`'s database under `configuration`.
    pub(super) async fn follower(
        &self,
        name: &str,
        configuration: Configuration,
        options: Options,
    ) -> Member {
        let sources = lists(self.fixture, &self.script, configuration);
        let config = config((self.fixture, self.anvil, &self.db), sources, options);
        let log = self.dir.join(format!("{name}.log"));
        Member::follower(&config, &log, self.anvil.head().await).await
    }

    /// A thick client of the writer behind `front`, with no source in its configuration.
    pub(super) async fn client(&self, front: &TcpHold) -> Client {
        let client = Client::moving(&front.url, &front.url, reads::config(self.fixture));
        client.until_at(self.anvil.head().await).await;
        client
    }

    /// `SIGTERM` to `from`, which hands over to the follower `to` as in scenario H: `to` takes over in the live mode. A
    /// claim the writer read too late is given back, for the run to be made again.
    pub(super) async fn hand_over(&self, from: &mut Process, to: &Member) -> Result<(), String> {
        let epoch: i64 = sqlx::query_scalar("SELECT epoch FROM instance_writer")
            .fetch_one(&self.db.pool)
            .await
            .unwrap();
        self.front.forward_to(to.base());
        from.signal_term();
        claim_read(&self.db, from, epoch).await?;
        let status = from.exited(Duration::from_secs(60)).await;
        assert!(status.expect("the old writer stops").success());
        wait_for_role(to.base(), "writer").await;
        // counted before the pipeline applies its first block
        for _ in 0..1_200 {
            let taken = series(&to.metrics().await, "olobook_takeovers_total", &["path"]);
            if !taken.is_empty() {
                assert_eq!(
                    taken.into_iter().collect::<Vec<_>>(),
                    [("live".to_owned(), 1)]
                );
                return Ok(());
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        panic!("{} never counted its takeover", to.base());
    }

    /// Mines until block `number` is final for the reference and `writer`.
    pub(super) async fn finalize(&self, writer: &Member, number: u64) {
        let lag = self.fixture.params["anvil"]["finalLag"].as_u64().unwrap();
        self.script.chain.mine(lag + 1).await;
        self.script.chain.caught_up().await;
        let finalized = self.anvil.finalized().await;
        assert!(
            finalized >= number,
            "block {number} is not final at {finalized}"
        );
        for base in [self.reference.base(), writer.base()] {
            wait_for_finalized(base, finalized).await;
        }
    }

    /// "The first block it applies lists set 2": a block, then until it is final; its number.
    pub(super) async fn list_set_2(&self, writer: &Member) -> u64 {
        self.script.chain.mine(1).await;
        self.script.chain.caught_up().await;
        let listing = self.anvil.head().await;
        self.finalize(writer, listing).await;
        listing
    }

    /// M1 to M6 with `writer` the writer, each step's end held to the chain and to "Expected"; `x_first` for M6a, else
    /// M6b.
    pub(super) async fn play(&self, writer: &Member, x_first: bool) -> Clones {
        let script = &self.script;
        let (o, base) = (script.o, writer.base());
        let caught_up = async || script.chain.caught_up().await;
        script.m1().await;
        let clones = script.m2().await;
        caught_up().await;
        let [s1, s2, s3] = clones.strategies;
        agree::registered(base, o, registration(script, &clones)).await;
        agree::chain_agrees(&self.db, self.anvil, script, &clones.strategies).await;

        script.m3(&clones).await;
        caught_up().await;
        let pairs = vec![(clones.c1, s1, 0), (clones.c1, s2, 0), (clones.c2, s3, 0)];
        agree::pairs_listed(base, o, pairs).await;
        agree::chain_agrees(&self.db, self.anvil, script, &clones.strategies).await;

        let receipts = script.m4().await;
        caught_up().await;
        agree::swaps_of_m4(base, self.fixture, script, &receipts).await;
        // each router's `BASE`, `QUOTE` and `WETH` at their first touch, then `BASE` and `QUOTE` twice and `BASE` once
        agree::reconciled(&writer.metrics().await, 6, 6);
        agree::chain_agrees(&self.db, self.anvil, script, &clones.strategies).await;

        let sent = script.m4b(&clones).await;
        caught_up().await;
        traded::as_the_router_returned(base, script, &sent).await;
        // T7's flip, the last so far, was called by the trade's rules
        let flips = agree::flip_rows(base, o).await;
        let caller = agree::address(&flips.last().unwrap()["flip"]["caller"]);
        assert_eq!(caller, script.parts.flip_rules);
        // each block's pairs of a router with a take there: T1 `BASE` and `QUOTE` and T2 `WETH` at `R3`'s first touch;
        // then T2 one, T4 three, T10 two of each of the three routers, T8 none, and every other trade two
        agree::reconciled(&writer.metrics().await, 36, 9);
        agree::chain_agrees(&self.db, self.anvil, script, &clones.strategies).await;

        script.m5(&clones).await;
        caught_up().await;
        let by_y = (s2, 1, Y.ask);
        agree::flip_pending_once((base, &self.db), self.fixture, script, &clones, by_y).await;
        agree::chain_agrees(&self.db, self.anvil, script, &clones.strategies).await;

        let before = agree::flip_rows(base, o).await.len();
        let (x, y) = ((s1, 0), (s2, 1));
        let (first, second) = if x_first { (x, y) } else { (y, x) };
        let grows = if x_first { PAIRS[0].ask.0 } else { Y.ask.0 };
        one_flip_gets_the_fills(script, (first.0, first.1, grows), second).await;
        caught_up().await;
        let rows = agree::flip_rows(base, o).await;
        assert_eq!(rows.len(), before + 1, "{rows:?}");
        let of = agree::flipped_pair(rows.last().unwrap());
        assert_eq!(of, (first.0, u64::from(first.1)));
        agree::order_is_of(base, o, Y.bid.0, (s2, 1)).await;
        agree::chain_agrees(&self.db, self.anvil, script, &clones.strategies).await;

        let receipt = script.m6c(&clones).await;
        caught_up().await;
        agree::both_flips_grew_one_order(base, script, &clones, &receipt).await;
        agree::reconciled(&writer.metrics().await, 38, 9);
        agree::chain_agrees(&self.db, self.anvil, script, &clones.strategies).await;
        clones
    }

    /// An export that the writer makes, under its `options` for it, after block `listing`, and a writer of configuration
    /// 1 on an empty database of its own that imports it, checked with the key `pem`: the importer and its database.
    pub(super) async fn importer(
        &self,
        (options, pem): (Options, String),
        listing: u64,
    ) -> Option<(Member, TestDb)> {
        let (fixture, anvil) = (self.fixture, self.anvil);
        let two = lists(fixture, &self.script, Configuration::Two);
        let writers = config((fixture, anvil, &self.db), two, options);
        command(&writers, &["export-snapshot"]).await;
        let book = fixture.deployment["book"].as_str().unwrap();
        let manifest = format!("31337/{book}/stacks/s1/latest.json");
        let store = self.dir.join("store");
        let named = std::fs::read_to_string(store.join(&manifest)).unwrap();
        let named: Value = serde_json::from_str(&named).unwrap();
        let exported = named["block"].as_u64().unwrap();
        assert!(exported >= listing, "{named}");
        let files = serve_files(store).await;
        let import = Options {
            import: Some((format!("{files}/{manifest}"), pem)),
            ..Options::default()
        };
        let db = TestDb::new().await?;
        let one = lists(fixture, &self.script, Configuration::One);
        let config = config((fixture, anvil, &db), one, import);
        let log = self.dir.join("importer.log");
        let importer = Member::start(&config, &log, anvil.head().await).await;
        Some((importer, db))
    }

    /// From block `from` to the head, `member` published the reference's blocks, and never had its subscriber load again.
    pub(super) async fn published_as_the_reference(&self, member: &Member, from: u64) {
        let head = self.anvil.head().await;
        member.heard(head).await;
        self.reference.heard(head).await;
        let (theirs, ours) = (
            self.reference.recorder.standing(),
            member.recorder.standing(),
        );
        agree::same_blocks(&theirs, &ours, from, head);
        assert_eq!(agree::closes(&member.recorder), Vec::<u16>::new());
    }

    /// The writer `writer` on `P1`'s database ends as `reference` on `reference_db` ([`end_alike`]).
    pub(super) async fn ends_as(
        &self,
        writer: &Member,
        reference: (&Member, &TestDb),
        clones: &Clones,
        what: &str,
    ) {
        let on = (&self.script, self.fixture, clones);
        end_alike(on, (writer, &self.db), reference, what).await;
    }
}

/// `writer` and `reference`, each with its database, end alike: state, tables and answers ([`answer_alike`]).
pub(super) async fn end_alike(
    (script, fixture, clones): (&Script<'_>, &Fixture, &Clones),
    (writer, db): (&Member, &TestDb),
    (reference, reference_db): (&Member, &TestDb),
    what: &str,
) {
    answer_alike((script, clones), writer, reference, what).await;
    assert_equal(
        &outcome(db, fixture).await,
        &outcome(reference_db, fixture).await,
        what,
    );
}

/// `writer` and `reference` answer alike after one more block, at which a writer that replayed reads the balances the
/// replay left unread (SYNC.md 5.1).
pub(super) async fn answer_alike(
    (script, clones): (&Script<'_>, &Clones),
    writer: &Member,
    reference: &Member,
    what: &str,
) {
    script.chain.mine(1).await;
    let anvil = script.chain.anvil;
    let (head, finalized) = (anvil.head().await, anvil.finalized().await);
    for base in [writer.base(), reference.base()] {
        wait_for_synced(base, head).await;
        wait_for_finalized(base, finalized).await;
    }
    assert_eq!(
        agree::answers(writer.base(), script, clones).await,
        agree::answers(reference.base(), script, clones).await,
        "{what}: the answers"
    );
}

/// One writer on `db`, under configuration 2 from its start, and M1 to M4b sent; its files under the scratch folder `name`.
pub(super) async fn after_m4b<'a>(
    (fixture, anvil, db): (&Fixture, &'a Anvil, &TestDb),
    name: &str,
) -> (Script<'a>, Clones, Member) {
    let mut script = Script::new(anvil, fixture).await;
    let two = lists(fixture, &script, Configuration::Two);
    let config = config((fixture, anvil, db), two, Options::default());
    let log = scratch(name).join("writer.log");
    let writer = Member::start(&config, &log, anvil.head().await).await;
    script.chain.follow(&[writer.base()]);
    script.list_market().await;
    script.m1().await;
    let clones = script.m2().await;
    script.m3(&clones).await;
    script.m4().await;
    script.m4b(&clones).await;
    (script, clones, writer)
}

/// "Registration" of M2.
pub(super) fn registration(script: &Script<'_>, clones: &Clones) -> Vec<agree::Registered> {
    let [s1, s2, s3] = clones.strategies;
    let (one, two) = (script.set1, script.set2);
    vec![
        (
            clones.c1,
            one.broker_factory,
            vec![(s1, one.flip_factory), (s2, two.flip_factory)],
        ),
        (clones.c2, two.broker_factory, vec![(s3, script.flip3)]),
    ]
}

/// `client` loaded once, applied every block with its hashes, and from block `from` to `to` `reference`'s.
pub(super) async fn followed_as(client: &Client, reference: &Member, from: u64, to: u64) {
    client
        .until_at(reference.recorder.standing().into_keys().max().unwrap())
        .await;
    let seen = client.seen();
    let loads = seen.iter().filter(|s| matches!(s, Seen::Loaded { .. }));
    assert_eq!(loads.count(), 1, "no reload: {seen:?}");
    assert!(
        !seen.iter().any(|s| matches!(s, Seen::Mismatch { .. })),
        "{seen:?}"
    );
    let standing = reference.recorder.standing();
    let mut compared = 0;
    for event in &seen {
        if let Seen::Block { number, full, .. } = event
            && (from..=to).contains(number)
        {
            let theirs: B256 = standing[number]["fullHash"]
                .as_str()
                .unwrap()
                .parse()
                .unwrap();
            assert_eq!(*full, theirs, "block {number}");
            compared += 1;
        }
    }
    assert!(compared > 0, "no block of {from}..={to}: {seen:?}");
}

/// The value of `olobook_sources_missing` of the chain.
pub(super) async fn missing(member: &Member) -> u64 {
    let text = member.metrics().await;
    let series = "olobook_sources_missing{chain=\"31337\"} ";
    let value = text.lines().find_map(|line| line.strip_prefix(series));
    value
        .unwrap_or_else(|| panic!("no {series}in:\n{text}"))
        .trim()
        .parse()
        .unwrap()
}

/// The chain's object in `/v1/info`.
pub(super) async fn info(member: &Member) -> Value {
    let (status, info) = get(&format!("{}/v1/info", member.base())).await;
    assert_eq!(status, 200, "{info}");
    info["chains"][0].clone()
}

/// The current router, BrokerFactory and FlipStrategyFactory `member` serves.
pub(super) async fn current(member: &Member) -> [Address; 3] {
    let sources = info(member).await["sources"].clone();
    ["router", "brokerFactory", "flipFactory"]
        .map(|name| sources[name].as_str().unwrap().parse().unwrap())
}

/// `olobook-indexer <args>` with `config`, a command it queues for the writer and whose result it waits for, at most
/// its `--wait` (SYNC.md 7.4).
pub(super) async fn command(config: &service::Config, args: &[&str]) {
    let text = config.text.clone();
    let args: Vec<String> = (args.iter().chain(&["--chain", "31337", "--wait", "120"]))
        .map(|arg| (*arg).to_owned())
        .collect();
    let what = args.join(" ");
    let output = tokio::task::spawn_blocking(move || {
        Command::new(service::BINARY)
            .args(&args)
            .env("OLOBOOK_CONFIG", text)
            .output()
            .unwrap()
    })
    .await
    .unwrap();
    assert!(output.status.success(), "{what}: {output:?}");
}

/// Waits until `member` serves `head` with the chain live.
pub(super) async fn live_at(member: &Member, head: u64) {
    for _ in 0..2_400 {
        let chain = info(member).await;
        if chain["status"] == "live" && chain["syncedBlock"].as_u64() >= Some(head) {
            return;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    panic!("{} never live at {head}", member.base());
}
