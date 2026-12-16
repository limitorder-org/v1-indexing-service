//! A command's CLI (SYNC.md 7.4): it takes no lock, inserts the command (`ON CONFLICT DO NOTHING` on its idempotency
//! key, following an existing row of the same command and parameters) and waits for the result the writer writes back,
//! reading the row every second. A command still queued after 60 s while no writer is running (no `instance_writer`
//! row, or a heartbeat more than 30 s old by the database's clock) is cancelled (`no_writer`). Exit codes: 0 succeeded;
//! 1 failed; 2 cancelled or `no_writer`; 3 still queued or running at the end of `--wait`; 4 a refusal of the CLI itself
//! (`usage`, `unknown_deployment`, `named_deployment`, `idempotency_conflict`, `not_queued`). `retire-chain` names a
//! deployment the config does not name, always as `<chainId>:<book>`. Every answer is one JSON line on stdout.

use serde_json::{Value, json};
use sqlx::PgPool;
use std::time::Duration;

use super::names;
use crate::api::state::paths;
use crate::config::Config;
use crate::store::StoreError;
use crate::store::commands::{self, CommandRow, NewCommand, status};

/// Exit code 0: succeeded.
pub const SUCCEEDED: i32 = 0;
/// Exit code 1: failed.
pub const FAILED: i32 = 1;
/// Exit code 2: cancelled, or `no_writer`.
pub const CANCELLED: i32 = 2;
/// Exit code 3: still queued or running at the end of `--wait`.
pub const RUNNING: i32 = 3;
/// Exit code 4: a refusal of the CLI itself.
pub const REFUSED: i32 = 4;

/// What a CLI queues.
#[derive(Clone, Debug, PartialEq)]
pub struct Request {
    /// The command's name.
    pub command: &'static str,
    /// `--chain`: API.md 1.7's `{chain}`; none for `drop-history-month`.
    pub chain: Option<String>,
    /// The parameters.
    pub params: Value,
    /// `--wait` in seconds (0: return once queued).
    pub wait_secs: u64,
    /// `--idempotency-key`; none: a random one.
    pub key: Option<String>,
    /// `--by`; none: the user and host it runs as.
    pub by: Option<String>,
}

/// How long the CLI waits for its command to be claimed before it looks for a writer (SYNC.md 7.4: 60 s).
#[derive(Clone, Copy, Debug)]
pub struct Timing {
    /// Still queued after this, with no writer running: `no_writer`.
    pub no_writer_after: Duration,
    /// How often the row is read.
    pub poll: Duration,
}

impl Default for Timing {
    fn default() -> Self {
        Timing {
            no_writer_after: Duration::from_secs(60),
            poll: Duration::from_secs(1),
        }
    }
}

/// One JSON line on stdout; a closed stdout loses it.
fn say(value: &Value) {
    use std::io::Write;
    let mut out = std::io::stdout().lock();
    writeln!(out, "{value}").ok();
}

/// A refusal of the CLI's own (`usage`, ...): the line, and exit code 4.
pub fn refused(code: &str, message: &str) -> i32 {
    refuse(code, message)
}

fn refuse(code: &str, message: &str) -> i32 {
    say(&json!({ "error": code, "message": message }));
    REFUSED
}

/// A random idempotency key.
fn random_key() -> String {
    (0..4)
        .map(|_| format!("{:08x}", fastrand::u32(..)))
        .collect()
}

/// The user and host the CLI runs as.
fn default_by() -> String {
    let user = std::env::var("USER").unwrap_or_else(|_| "unknown".to_owned());
    let host = std::env::var("HOSTNAME").unwrap_or_else(|_| "unknown".to_owned());
    format!("{user}@{host}")
}

/// The deployment `<chain>` names in the config: `(chain_id, book)`.
fn target(config: &Config, chain: &str) -> Option<(i64, Vec<u8>)> {
    config
        .chains
        .iter()
        .zip(paths(&config.chains))
        .find(|(_, path)| path == chain)
        .and_then(|(c, _)| Some((i64::try_from(c.chain_id).ok()?, c.book.address.0.to_vec())))
}

/// `retire-chain`'s deployment (SYNC.md 7.4): always `<chainId>:<book>`, and one the config does not name; else the
/// refusal's code and message.
pub fn retired(
    config: &Config,
    chain: &str,
) -> Result<(i64, Vec<u8>), (&'static str, &'static str)> {
    let usage = (
        "usage",
        "retire-chain names a deployment as <chainId>:<book>",
    );
    let (id, book) = chain.split_once(':').ok_or(usage)?;
    if id.is_empty() || !id.bytes().all(|b| b.is_ascii_digit()) {
        return Err(usage);
    }
    let id: u64 = id.parse().map_err(|_| usage)?;
    let book: alloy_primitives::Address = book.parse().map_err(|_| usage)?;
    if config
        .chains
        .iter()
        .any(|c| c.chain_id == id && c.book.address.0 == book)
    {
        return Err((
            "named_deployment",
            "the config names the deployment: resync-chain rebuilds it",
        ));
    }
    Ok((i64::try_from(id).map_err(|_| usage)?, book.0.to_vec()))
}

fn row_json(row: &CommandRow) -> Value {
    json!({
        "id": row.id, "command": row.command, "status": row.status, "params": row.params,
        "progress": row.progress, "result": row.result, "requestedBy": row.requested_by,
        "epoch": row.epoch, "attempts": row.attempts, "released": row.released,
    })
}

/// Queues the command and waits for it (SYNC.md 7.4); the exit code.
pub async fn queue_and_wait(
    config: &Config,
    pool: &PgPool,
    request: &Request,
    timing: Timing,
) -> Result<i32, StoreError> {
    let target = match &request.chain {
        Some(chain) if request.command == names::RETIRE => match retired(config, chain) {
            Ok(target) => Some(target),
            Err((code, message)) => return Ok(refuse(code, message)),
        },
        Some(chain) => match target(config, chain) {
            Some(target) => Some(target),
            None => {
                return Ok(refuse(
                    "unknown_deployment",
                    "the config does not name the deployment",
                ));
            }
        },
        None => None,
    };
    let key = request.key.clone().unwrap_or_else(random_key);
    let by = request.by.clone().unwrap_or_else(default_by);
    let instance = config.service.instance.as_str();
    let new = NewCommand {
        instance,
        key: &key,
        command: request.command,
        target: target.clone(),
        params: request.params.clone(),
        by: &by,
    };
    let mut conn = pool.acquire().await?;
    let id = match commands::insert(&mut conn, &new).await? {
        Some(id) => id,
        None => match commands::by_key(&mut conn, instance, &key).await? {
            Some(row)
                if row.command == request.command
                    && row.params == request.params
                    && row.chain_id == target.as_ref().map(|t| t.0)
                    && row.book == target.as_ref().map(|t| t.1.clone()) =>
            {
                row.id
            }
            _ => {
                return Ok(refuse(
                    "idempotency_conflict",
                    "the key names another command",
                ));
            }
        },
    };
    drop(conn);
    say(&json!({ "id": id, "idempotencyKey": key }));
    if request.wait_secs == 0 {
        return Ok(RUNNING);
    }
    wait(
        pool,
        (instance, id),
        Duration::from_secs(request.wait_secs),
        timing,
    )
    .await
}

/// Waits for the command `id` to end, at most `wait`; the exit code.
pub async fn wait(
    pool: &PgPool,
    (instance, id): (&str, i64),
    wait: Duration,
    timing: Timing,
) -> Result<i32, StoreError> {
    let start = tokio::time::Instant::now();
    loop {
        let mut conn = pool.acquire().await?;
        let Some(row) = commands::get(&mut conn, id).await? else {
            return Ok(refuse("not_found", "no such command"));
        };
        match row.status {
            status::SUCCEEDED => {
                say(&row_json(&row));
                return Ok(SUCCEEDED);
            }
            status::FAILED => {
                say(&row_json(&row));
                return Ok(FAILED);
            }
            status::CANCELLED => {
                say(&row_json(&row));
                return Ok(CANCELLED);
            }
            status::QUEUED
                if start.elapsed() >= timing.no_writer_after
                    && !commands::writer_running(&mut conn, instance).await?
                    && commands::cancel(&mut conn, id).await? =>
            {
                say(
                    &json!({ "id": id, "error": "no_writer", "message": "no writer is running: the command was cancelled" }),
                );
                return Ok(CANCELLED);
            }
            _ => {}
        }
        drop(conn);
        if start.elapsed() >= wait {
            say(&row_json(&row));
            return Ok(RUNNING);
        }
        tokio::time::sleep(timing.poll).await;
    }
}

/// `command-status --id <n>`: the row; the exit code.
pub async fn command_status(pool: &PgPool, id: i64) -> Result<i32, StoreError> {
    let mut conn = pool.acquire().await?;
    Ok(match commands::get(&mut conn, id).await? {
        Some(row) => {
            say(&row_json(&row));
            SUCCEEDED
        }
        None => refuse("not_found", "no such command"),
    })
}

/// `cancel --id <n>`: cancels a command that is still queued, refuses any other (`not_queued`); the exit code.
pub async fn cancel(pool: &PgPool, id: i64) -> Result<i32, StoreError> {
    let mut conn = pool.acquire().await?;
    Ok(if commands::cancel(&mut conn, id).await? {
        say(&json!({ "id": id, "status": status::CANCELLED }));
        SUCCEEDED
    } else {
        refuse("not_queued", "only a queued command is cancelled")
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::BTreeMap;

    /// One chain, 56, whose book is 0x11...11.
    fn config() -> Config {
        let text = format!(
            "[database]\nurl = \"postgres://h/d\"\n[[chains]]\nchain_id = 56\nname = \"c\"\n\
             rpc_http = [\"http://x\"]\n[chains.book]\naddress = \"0x{}\"\nstart_block = 1\n",
            "11".repeat(20)
        );
        crate::config::parse(&text, &BTreeMap::new()).unwrap()
    }

    /// Spec: SYNC 7.4 (`retire-chain`: its `<chain>` is always `{chainId}:{book}`, queued as it is; the CLI refuses a
    /// bare chain id or any other form (`usage`) and a deployment the config names (`named_deployment`))
    #[test]
    fn retire_chain_names_an_unnamed_deployment_by_its_chain_and_book() {
        let config = config();
        let other = format!("56:0x{}", "22".repeat(20));
        assert_eq!(retired(&config, &other), Ok((56, vec![0x22; 20])));
        let upper = format!("1:0x{}", "AB".repeat(20));
        assert_eq!(retired(&config, &upper), Ok((1, vec![0xab; 20])));
        let named = format!("56:0x{}", "11".repeat(20));
        assert_eq!(
            retired(&config, &named).map_err(|e| e.0),
            Err("named_deployment")
        );
        for malformed in [
            "56".to_owned(),
            format!(":0x{}", "22".repeat(20)),
            format!("+56:0x{}", "22".repeat(20)),
            format!("0x38:0x{}", "22".repeat(20)),
            "56:0x22".to_owned(),
            format!("56:{}", "zz".repeat(20)),
        ] {
            assert_eq!(
                retired(&config, &malformed).map_err(|e| e.0),
                Err("usage"),
                "{malformed}"
            );
        }
    }
}
