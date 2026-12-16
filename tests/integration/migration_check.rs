//! The migration kinds check, `scripts/check/migrations.sh` (SCHEMA.md, opening section), run in a temporary git
//! repository built for each case, with git's own configuration only: a contract migration holds only drops of
//! tables and columns; one that `migrations/RELEASED` does not list is new, and the tree may not name what it drops
//! outside `migrations/` and `docs/`; with `--tags`, the release tags hold the list to the releases, a new one needs a
//! previous release, and that release may not name what it drops either.

use std::path::PathBuf;
use std::process::Command;
use std::sync::atomic::{AtomicU32, Ordering};

const SCRIPT: &str = concat!(env!("CARGO_MANIFEST_DIR"), "/scripts/check/migrations.sh");

static NEXT: AtomicU32 = AtomicU32::new(0);

const INITIAL: &str =
    "-- kind: rebuild\nCREATE TABLE t (id int, old_col int);\nCREATE TABLE gone (id int);\n";

/// A contract migration dropping `t.old_col` and the table `gone`, with comments and blank lines.
const CONTRACT: &str = "-- kind: contract\n-- Drops what no release names.\n\nALTER TABLE t\n  DROP COLUMN old_col;\n\
                        DROP TABLE gone;\n";

/// The check's output when it passes, of the tree alone and with the release tags.
const OK: &str = "migrations: ok (rebuild epoch 1)\n";
const OK_TAGS: &str = "migrations: ok with the release tags (rebuild epoch 1)\n";

/// A temporary git repository, removed when dropped.
struct Repo(PathBuf);

impl Repo {
    fn new() -> Repo {
        let dir = std::env::temp_dir().join(format!(
            "olobook-migration-check-{}-{}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        ));
        drop(std::fs::remove_dir_all(&dir));
        std::fs::create_dir_all(&dir).unwrap();
        let repo = Repo(dir);
        repo.git(&["init", "--quiet"]);
        repo
    }

    /// A repository whose release v0.0.1 holds migration 0001, a schema document that names `old_col`, and code that
    /// names it when `named`.
    fn released(named: bool) -> Repo {
        let repo = Repo::new();
        repo.write("migrations/0001_initial.sql", INITIAL);
        repo.write("docs/SCHEMA.md", "t.old_col and the table gone\n");
        let code = if named {
            "// reads old_col\n"
        } else {
            "// reads id\n"
        };
        repo.write("src/lib.rs", code);
        repo.commit("v0.0.1");
        repo.git(&["tag", "v0.0.1"]);
        repo
    }

    fn write(&self, path: &str, text: &str) {
        let path = self.0.join(path);
        std::fs::create_dir_all(path.parent().unwrap()).unwrap();
        std::fs::write(path, text).unwrap();
    }

    /// A command run in the repository, with git's global and system configuration off and git's repository variables
    /// removed.
    fn command(&self, program: &str) -> Command {
        let mut command = Command::new(program);
        command
            .current_dir(&self.0)
            .env("GIT_CONFIG_GLOBAL", "/dev/null")
            .env("GIT_CONFIG_NOSYSTEM", "1")
            .env_remove("GIT_DIR")
            .env_remove("GIT_WORK_TREE")
            .env_remove("GIT_INDEX_FILE");
        command
    }

    fn git(&self, args: &[&str]) {
        let status = self
            .command("git")
            .args(["-c", "user.name=test", "-c", "user.email=test@localhost"])
            .args([
                "-c",
                "init.defaultBranch=main",
                "-c",
                "commit.gpgsign=false",
            ])
            .args(args)
            .status()
            .unwrap();
        assert!(status.success(), "git {args:?}");
    }

    fn commit(&self, message: &str) {
        self.git(&["add", "-A"]);
        self.git(&["commit", "--quiet", "-m", message]);
    }

    /// The check of the tree alone: its exit status and its output, stdout then stderr.
    fn check(&self) -> (bool, String) {
        self.run(&[])
    }

    /// The check with the release tags (`--tags`): its exit status and its output, stdout then stderr.
    fn check_tags(&self) -> (bool, String) {
        self.run(&["--tags"])
    }

    fn run(&self, args: &[&str]) -> (bool, String) {
        let output = self
            .command("bash")
            .arg(SCRIPT)
            .args(args)
            .output()
            .unwrap();
        let text = format!(
            "{}{}",
            String::from_utf8(output.stdout).unwrap(),
            String::from_utf8(output.stderr).unwrap()
        );
        (output.status.success(), text)
    }
}

impl Drop for Repo {
    fn drop(&mut self) {
        drop(std::fs::remove_dir_all(&self.0));
    }
}

/// Spec: SCHEMA (opening section: a contract migration drops tables and columns that neither the previous release nor
/// this one names outside `migrations/` and `docs/`; it does not count toward the rebuild epoch)
#[test]
fn a_contract_migration_that_drops_what_no_release_names_passes() {
    let repo = Repo::released(false);
    repo.write("migrations/0002_drop.sql", CONTRACT);
    repo.write(
        "migrations/0003_add.sql",
        "-- kind: additive\nCREATE TABLE u (id int);\n",
    );
    repo.commit("drop");
    assert_eq!(repo.check(), (true, OK.to_owned()));
    assert_eq!(repo.check_tags(), (true, OK_TAGS.to_owned()));
}

/// Spec: SCHEMA (opening section: a contract migration holds only `DROP TABLE t` and `ALTER TABLE t DROP COLUMN c`, one
/// a statement, without `CASCADE` or `IF EXISTS`)
#[test]
fn a_contract_migration_holds_only_drops_of_tables_and_columns() {
    for statement in [
        "ALTER TABLE t DROP COLUMN old_col CASCADE",
        "DROP TABLE gone CASCADE",
        "DROP TABLE gone, t",
        "DROP TABLE IF EXISTS gone",
        "ALTER TABLE t DROP COLUMN old_col, DROP COLUMN id",
        "ALTER TABLE t ALTER COLUMN old_col DROP NOT NULL",
        "ALTER TABLE public.t DROP COLUMN old_col",
        "ALTER TABLE t DROP COLUMN \"Old\"",
        "UPDATE t SET old_col = NULL",
    ] {
        let repo = Repo::released(false);
        repo.write(
            "migrations/0002_drop.sql",
            &format!("-- kind: contract\n{statement};\n"),
        );
        repo.commit("drop");
        let (passed, output) = repo.check();
        assert!(!passed, "{statement}");
        assert!(
            output.contains(&format!("DROP TABLE <t>: not {statement}\n")),
            "{output}"
        );
    }
    let repo = Repo::released(false);
    repo.write(
        "migrations/0002_drop.sql",
        "-- kind: contract\n-- nothing\n",
    );
    repo.commit("drop");
    let (passed, output) = repo.check();
    assert!(!passed);
    assert!(
        output.contains("0002_drop.sql is a contract migration that drops nothing"),
        "{output}"
    );
}

/// Spec: SCHEMA (opening section: the release with a contract migration names nothing it drops outside `migrations/`
/// and `docs/`, in any case, which CI checks: code, queries' offline data, and files not yet added)
#[test]
fn a_contract_migration_whose_name_the_tree_still_uses_fails() {
    let repo = Repo::released(false);
    repo.write("migrations/0002_drop.sql", CONTRACT);
    repo.write(
        "src/query.rs",
        "const Q: &str = \"SELECT old_col FROM t\";\n",
    );
    repo.write(
        ".sqlx/query-1.json",
        "{\n  \"query\": \"SELECT id FROM gone\"\n}\n",
    );
    repo.commit("drop");
    repo.write("tests/new.rs", "// OLD_COL\n");
    let (passed, output) = repo.check();
    assert!(!passed);
    assert!(
        output.contains("drops old_col, which the tree still names:\n"),
        "{output}"
    );
    assert!(output.contains("  src/query.rs:1:"), "{output}");
    assert!(output.contains("  tests/new.rs:1:"), "{output}");
    assert!(
        output.contains("drops gone, which the tree still names:\n  .sqlx/query-1.json:2:"),
        "{output}"
    );
}

/// Spec: SCHEMA (opening section: a contract migration drops only what the previous release, the newest release tag
/// before it, no longer names), SYNC 7.7 ("Contract migrations")
#[test]
fn a_contract_migration_ships_only_after_a_release_that_no_longer_names_it() {
    let repo = Repo::released(true);
    repo.write("src/lib.rs", "// reads id\n");
    repo.commit("no longer reads old_col");
    repo.write("migrations/0002_drop.sql", CONTRACT);
    repo.commit("drop");
    let (passed, output) = repo.check_tags();
    assert!(!passed);
    assert!(
        output.contains("drops old_col, which the previous release v0.0.1 still names"),
        "{output}"
    );
    assert!(output.contains("  v0.0.1:src/lib.rs:1:"), "{output}");

    // a release of the commit that stopped naming it
    repo.git(&["tag", "v0.0.2", "HEAD~1"]);
    assert_eq!(repo.check_tags(), (true, OK_TAGS.to_owned()));
}

/// Spec: SCHEMA (opening section: a contract migration needs a previous release, which the release tags say; the tree
/// alone does not)
#[test]
fn a_contract_migration_needs_a_previous_release() {
    let repo = Repo::new();
    repo.write("migrations/0001_initial.sql", INITIAL);
    repo.write("migrations/0002_drop.sql", CONTRACT);
    repo.commit("drop");
    let (passed, output) = repo.check_tags();
    assert!(!passed);
    assert!(
        output.contains("0002_drop.sql is a contract migration, which needs a previous release"),
        "{output}"
    );
    assert_eq!(repo.check(), (true, OK.to_owned()));
}

/// Spec: SCHEMA (opening section: the names a contract migration drops are checked against the release before the
/// one that ships it, not again later: `migrations/RELEASED` lists it once a release shipped it)
#[test]
fn a_shipped_contract_migration_is_not_checked_again() {
    let repo = Repo::released(false);
    repo.write("migrations/0002_drop.sql", CONTRACT);
    repo.commit("drop");
    repo.git(&["tag", "v0.0.2"]);
    repo.write("migrations/RELEASED", "# shipped\n0002_drop.sql\n");
    repo.write(
        "migrations/0003_add.sql",
        "-- kind: additive\nALTER TABLE t ADD COLUMN old_col int NULL;\n",
    );
    repo.write("src/lib.rs", "// reads old_col again\n");
    repo.commit("a column of the same name");
    assert_eq!(repo.check(), (true, OK.to_owned()));
    assert_eq!(repo.check_tags(), (true, OK_TAGS.to_owned()));

    // unlisted, it is new to the tree, which names old_col again; and the release tags say it shipped
    repo.write("migrations/RELEASED", "# shipped\n");
    let (passed, output) = repo.check();
    assert!(!passed);
    assert!(
        output.contains("drops old_col, which the tree still names:\n"),
        "{output}"
    );
    let (passed, output) = repo.check_tags();
    assert!(!passed);
    assert!(
        output.contains(
            "0002_drop.sql is a contract migration that the release v0.0.2 shipped: list it in migrations/RELEASED\n"
        ),
        "{output}"
    );
}

/// Spec: SCHEMA (opening section: `migrations/RELEASED` lists the contract migrations a release shipped, each once, and
/// only those: one that no release before HEAD holds is new, and is checked)
#[test]
fn the_list_names_only_shipped_contract_migrations() {
    let repo = Repo::released(false);
    repo.write("migrations/0002_drop.sql", CONTRACT);
    repo.write(
        "migrations/0003_add.sql",
        "-- kind: additive\nCREATE TABLE u (id int);\n",
    );
    repo.write(
        "migrations/RELEASED",
        "0002_drop.sql  # shipped\n0003_add.sql\n0009_none.sql\n\n0002_drop.sql\n",
    );
    repo.commit("drop");
    let (passed, output) = repo.check();
    assert!(!passed);
    for line in [
        "migrations/RELEASED names 0003_add.sql, which is no contract migration of migrations/\n",
        "migrations/RELEASED names 0009_none.sql, which is no contract migration of migrations/\n",
        "migrations/RELEASED names 0002_drop.sql twice\n",
    ] {
        assert!(output.contains(line), "{output}");
    }

    // listed before any release shipped it
    repo.write("migrations/RELEASED", "0002_drop.sql\n");
    repo.commit("listed");
    assert_eq!(repo.check(), (true, OK.to_owned()));
    let (passed, output) = repo.check_tags();
    assert!(!passed);
    assert!(
        output.contains(
            "migrations/RELEASED names 0002_drop.sql, which no release before HEAD shipped\n"
        ),
        "{output}"
    );
}

/// Spec: SCHEMA (opening section: a dropped name is matched as a whole word)
#[test]
fn names_are_matched_as_whole_words() {
    let repo = Repo::released(false);
    repo.write(
        "src/lib.rs",
        "// reads old_col_away and the_old_col, of gone_by\n",
    );
    repo.write("migrations/0002_drop.sql", CONTRACT);
    repo.commit("drop");
    assert_eq!(repo.check(), (true, OK.to_owned()));
}

/// Spec: SCHEMA (opening section: the previous release is the newest release tag before the release, so the release's
/// own tag, which holds the migration, is not it)
#[test]
fn a_release_tag_on_head_that_holds_the_migration_is_not_the_previous_release() {
    let repo = Repo::released(false);
    repo.write("migrations/0002_drop.sql", CONTRACT);
    repo.commit("drop");
    repo.git(&["tag", "v0.0.2"]);
    assert_eq!(repo.check_tags(), (true, OK_TAGS.to_owned()));

    let repo = Repo::released(true);
    repo.write("src/lib.rs", "// reads id\n");
    repo.write("migrations/0002_drop.sql", CONTRACT);
    repo.commit("drop");
    repo.git(&["tag", "v0.0.2"]);
    let (passed, output) = repo.check_tags();
    assert!(!passed);
    assert!(
        output.contains("the previous release v0.0.1 still names"),
        "{output}"
    );
}

/// Spec: SCHEMA (opening section: the previous release is the newest release tag before the release, so a release tag
/// on HEAD is it while the migration is not committed yet, as when the gate runs before the commit)
#[test]
fn an_uncommitted_migration_on_a_release_tag_takes_that_release_as_the_previous_one() {
    let repo = Repo::released(true);
    repo.write("src/lib.rs", "// reads id\n");
    repo.commit("no longer reads old_col");
    repo.git(&["tag", "v0.0.2"]);
    repo.write("migrations/0002_drop.sql", CONTRACT);
    assert_eq!(repo.check_tags(), (true, OK_TAGS.to_owned()));

    let repo = Repo::released(false);
    repo.write("src/lib.rs", "// reads old_col\n");
    repo.commit("reads old_col");
    repo.git(&["tag", "v0.0.2"]);
    repo.write("src/lib.rs", "// reads id\n");
    repo.write("migrations/0002_drop.sql", CONTRACT);
    let (passed, output) = repo.check_tags();
    assert!(!passed);
    assert!(
        output.contains("the previous release v0.0.2 still names"),
        "{output}"
    );
}

/// Spec: SCHEMA (opening section: the previous release is a release tag `vX.Y.Z`; a pre-release tag is not a release),
/// SYNC 7.7 ("Contract migrations": the previous release runs on every environment first)
#[test]
fn pre_release_tags_are_not_releases() {
    // a pre-release that no longer names the column does not stand for the release before it, which does
    let repo = Repo::released(true);
    repo.write("src/lib.rs", "// reads id\n");
    repo.commit("no longer reads old_col");
    repo.git(&["tag", "v0.0.2-rc.1"]);
    repo.write("migrations/0002_drop.sql", CONTRACT);
    repo.commit("drop");
    let (passed, output) = repo.check_tags();
    assert!(!passed);
    assert!(
        output.contains("the previous release v0.0.1 still names"),
        "{output}"
    );

    // a release after its pre-release: the release is the previous one
    let repo = Repo::released(false);
    repo.write("src/lib.rs", "// reads old_col\n");
    repo.commit("reads old_col");
    repo.git(&["tag", "v0.0.2-rc.1"]);
    repo.write("src/lib.rs", "// reads id\n");
    repo.commit("no longer reads old_col");
    repo.git(&["tag", "v0.0.2"]);
    repo.write("migrations/0002_drop.sql", CONTRACT);
    repo.commit("drop");
    assert_eq!(repo.check_tags(), (true, OK_TAGS.to_owned()));
}

/// Spec: SCHEMA (opening section: every migration file starts with a line naming its kind, and is numbered
/// `NNNN_name.sql`)
#[test]
fn every_migration_names_its_kind_and_number() {
    let repo = Repo::released(false);
    repo.write("migrations/0002_later.sql", "CREATE TABLE u (id int);\n");
    repo.write(
        "migrations/2_short.sql",
        "-- kind: additive\nCREATE TABLE v (id int);\n",
    );
    repo.commit("bad");
    let (passed, output) = repo.check();
    assert!(!passed);
    assert!(
        output.contains("0002_later.sql does not start with -- kind: additive, -- kind: contract or -- kind: rebuild"),
        "{output}"
    );
    assert!(
        output.contains("2_short.sql is not named NNNN_name.sql"),
        "{output}"
    );
}
