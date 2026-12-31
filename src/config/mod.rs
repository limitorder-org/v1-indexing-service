//! The configuration (CONFIG.md): one TOML document from exactly one source, the file `--config` names or the
//! environment variable `OLOBOOK_CONFIG` (CONFIG.md 1, "Source"); environment references resolved (`env`); parsed
//! strictly into its keys (`keys`); checked against every range and rule (`validate`). A wrong key, type or value
//! refuses the start with the key's path.

mod env;
mod keys;
mod validate;

pub(crate) use validate::{parse_export_at, url_has_password};

use olobook_core::state::{DeploymentConfig, FlipFactory, Sources};
use std::path::PathBuf;

pub use env::{EnvError, Environment, ProcessEnvironment};
pub use keys::{
    BookConfig, ChainConfig, ChainDefaults, Config, ConfigAddress, DatabaseConfig, ExportConfig,
    FetchConfig, Finality, FinalityTag, FlipFactoryConfig, LiveConfig, LiveSettings, RpcWs,
    ServiceConfig, SnapshotsConfig,
};

/// The environment variable that may hold the whole document (CONFIG.md 1).
pub const CONFIG_VAR: &str = "OLOBOOK_CONFIG";

/// Where the document comes from.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ConfigSource {
    /// The file `--config` names.
    File(PathBuf),
    /// The text of `OLOBOOK_CONFIG`.
    Text(String),
}

/// Why the configuration refused the start.
#[derive(Debug, thiserror::Error)]
pub enum ConfigError {
    /// Both `--config` and `OLOBOOK_CONFIG` are given.
    #[error("both --config and OLOBOOK_CONFIG are set: give exactly one")]
    TwoSources,
    /// Neither is given.
    #[error("no configuration: pass --config <path> or set OLOBOOK_CONFIG")]
    NoSource,
    /// The file could not be read.
    #[error("cannot read {path}: {source}")]
    Read {
        /// The file.
        path: PathBuf,
        /// Why.
        source: std::io::Error,
    },
    /// The text is not TOML.
    #[error("not a TOML document: {0}")]
    Syntax(String),
    /// An environment reference failed.
    #[error(transparent)]
    Env(#[from] EnvError),
    /// An unknown key or a wrong type.
    #[error("{path}: {message}")]
    Key {
        /// The key's path.
        path: String,
        /// What is wrong.
        message: String,
    },
    /// A value outside its range, or a rule broken.
    #[error("{path}: {message}")]
    Invalid {
        /// The key's path.
        path: String,
        /// What is wrong.
        message: String,
    },
}

/// Picks the one source: `--config`'s path or `OLOBOOK_CONFIG`'s text (CONFIG.md 1).
pub fn source(flag: Option<PathBuf>, env: &dyn Environment) -> Result<ConfigSource, ConfigError> {
    match (flag, env.var(CONFIG_VAR)) {
        (Some(_), Some(_)) => Err(ConfigError::TwoSources),
        (Some(path), None) => Ok(ConfigSource::File(path)),
        (None, Some(text)) => Ok(ConfigSource::Text(text)),
        (None, None) => Err(ConfigError::NoSource),
    }
}

/// Reads, resolves, parses and checks the document.
pub fn load(source: &ConfigSource, env: &dyn Environment) -> Result<Config, ConfigError> {
    let text = match source {
        ConfigSource::File(path) => {
            std::fs::read_to_string(path).map_err(|source| ConfigError::Read {
                path: path.clone(),
                source,
            })?
        }
        ConfigSource::Text(text) => text.clone(),
    };
    parse(&text, env)
}

/// Resolves, parses and checks a document's text.
pub fn parse(text: &str, env: &dyn Environment) -> Result<Config, ConfigError> {
    // The parser's message may quote the text, which can hold a secret only as a `${NAME}`: never a value.
    let mut document: toml::Value =
        toml::from_str(text).map_err(|error| ConfigError::Syntax(error.message().to_owned()))?;
    env::resolve(&mut document, env)?;
    let config: Config =
        serde_path_to_error::deserialize(document).map_err(|error| ConfigError::Key {
            path: error.path().to_string(),
            message: error.into_inner().message().to_owned(),
        })?;
    validate::check(&config, env)?;
    Ok(config)
}

impl ChainConfig {
    /// The deployment as olobook-core names it: its chain and its book (EVENTS.md 1.1).
    pub fn core_config(&self) -> DeploymentConfig {
        DeploymentConfig {
            chain_id: self.chain_id,
            book: self.book.address.0,
        }
    }

    /// The routers and factories configured, as olobook-core lists them (EVENTS.md 1.1).
    pub fn sources(&self) -> Sources {
        let addresses = |list: &[ConfigAddress]| list.iter().map(|address| address.0).collect();
        Sources {
            routers: addresses(&self.routers),
            broker_factories: addresses(&self.broker_factories),
            flip_factories: (self.flip_strategy_factories.iter())
                .map(|factory| FlipFactory {
                    address: factory.address.0,
                    broker_factory: factory.broker_factory.0,
                })
                .collect(),
        }
    }
}

#[cfg(test)]
mod tests;
