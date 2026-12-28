// SPDX-License-Identifier: Apache-2.0

//! The `fraktor.*` keys of the example and the setups they stand for.

use std::{
  num::{NonZeroU32, NonZeroUsize},
  sync::Arc,
};

use fraktor_actor_kernel::kernel::{
  actor::{actor_system::configuration::LoggingSettings, logging::LogLevel, setup::ActorSystemSetup},
  dispatch::{DispatcherPrerequisites, Dispatchers, Throughput, DEFAULT_DISPATCHER_ID},
};
use fraktor_actor_port::{DispatcherExecutorFactory, WakeSignalFactory};
use fraktor_config_kernel::{Config, ConfigError};

const LOG_LEVEL: &str = "fraktor.loglevel";
const STDOUT_LOG_LEVEL: &str = "fraktor.stdout-loglevel";
const THROUGHPUT: &str = "fraktor.actor.default-dispatcher.throughput";
const POOL_SIZE: &str = "fraktor.actor.default-dispatcher.thread-pool-executor.fixed-pool-size";

/// The settings of the actor system that the example reads from its configuration.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct HoconSettings {
  /// `fraktor.loglevel`.
  pub log_level: LogLevel,
  /// `fraktor.stdout-loglevel`.
  pub stdout_log_level: LogLevel,
  /// `fraktor.actor.default-dispatcher.throughput`.
  pub throughput: Throughput,
  /// `fraktor.actor.default-dispatcher.thread-pool-executor.fixed-pool-size`.
  pub pool_size: NonZeroUsize,
}

impl HoconSettings {
  /// Reads the settings from a resolved `config`.
  ///
  /// # Errors
  /// Returns a [`ConfigError`] that names the key when a value is missing, has the wrong type, or is
  /// not valid for the setting.
  pub fn from_config(config: &Config) -> Result<Self, ConfigError> {
    Ok(Self {
      log_level: log_level(config, LOG_LEVEL)?,
      stdout_log_level: log_level(config, STDOUT_LOG_LEVEL)?,
      throughput: Throughput::new(positive(config, THROUGHPUT)?.get()),
      pool_size: positive(config, POOL_SIZE)?
        .try_into()
        .map_err(|_| bad_value(POOL_SIZE, "too many threads".to_owned()))?,
    })
  }

  /// Turns the settings into the setup of an actor system.
  ///
  /// `pool` makes the thread pool of the default dispatcher for the configured number of threads.
  #[must_use]
  pub fn into_setup(
    self,
    signals: Arc<dyn WakeSignalFactory>,
    pool: impl FnOnce(NonZeroUsize) -> Arc<dyn DispatcherExecutorFactory>,
  ) -> ActorSystemSetup {
    ActorSystemSetup::empty()
      .and(DispatcherPrerequisites::new(signals))
      .and(Dispatchers::with_defaults().with_executor(DEFAULT_DISPATCHER_ID, pool(self.pool_size), self.throughput))
      .and(LoggingSettings::defaults().with_log_level(self.log_level).with_stdout_log_level(self.stdout_log_level))
  }
}

fn positive(config: &Config, path: &str) -> Result<NonZeroU32, ConfigError> {
  let value = config.get_int(path)?;
  u32::try_from(value)
    .ok()
    .and_then(NonZeroU32::new)
    .ok_or_else(|| bad_value(path, format!("{value} is not a positive number")))
}

fn log_level(config: &Config, path: &str) -> Result<LogLevel, ConfigError> {
  let name = config.get_string(path)?;
  match name.to_ascii_uppercase().as_str() {
    | "OFF" => Ok(LogLevel::Off),
    | "ERROR" => Ok(LogLevel::Error),
    | "WARNING" => Ok(LogLevel::Warning),
    | "INFO" => Ok(LogLevel::Info),
    | "DEBUG" => Ok(LogLevel::Debug),
    | _ => Err(bad_value(path, format!("unknown log level {name:?}"))),
  }
}

fn bad_value(path: &str, reason: String) -> ConfigError {
  ConfigError::BadValue { path: path.to_owned(), reason }
}
