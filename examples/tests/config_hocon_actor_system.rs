// SPDX-License-Identifier: Apache-2.0

//! Checks the layering of the HOCON example and what its settings change in a running actor system.

use std::{num::NonZeroUsize, sync::Arc, time::Duration};

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_adaptor_std::{condvar::CondvarSignalFactory, thread_pool::ThreadPoolExecutorFactory};
use fraktor_actor_kernel::kernel::{actor::logging::LogLevel, dispatch::Throughput};
use fraktor_config_kernel::ConfigError;
use fraktor_examples::config_hocon_actor_system::{load_config, observe_startup, HoconSettings, StartupReport};
use fraktor_testkit::test_kit_extension::TestTimeFactor;

const APPLICATION_CONF: &str = include_str!("../src/config_hocon_actor_system/application.conf");

fn settings(application: &str, overrides: &str) -> Result<HoconSettings, ConfigError> {
  HoconSettings::from_config(&load_config(application, overrides)?)
}

fn start(overrides: &str) -> StartupReport {
  let setup = settings(APPLICATION_CONF, overrides)
    .expect("the settings are valid")
    .into_setup(Arc::new(CondvarSignalFactory), |threads| Arc::new(ThreadPoolExecutorFactory::new(threads)));
  let timeout = TestTimeFactor::from_env().dilated(Duration::from_secs(3));
  observe_startup("config-hocon-test", Arc::new(ChannelBoundary::new()), setup, timeout)
    .expect("the workers start and handle their jobs")
}

#[test]
fn application_conf_overrides_the_reference_key_by_key() {
  let reference = settings("", "").expect("the reference is complete by itself");
  let expected_reference = HoconSettings {
    log_level: LogLevel::Info,
    stdout_log_level: LogLevel::Off,
    throughput: Throughput::new(5),
    pool_size: NonZeroUsize::new(4).expect("four is not zero"),
  };
  assert_eq!(reference, expected_reference);

  let application = settings(APPLICATION_CONF, "").expect("application.conf is valid");
  let expected_application = HoconSettings {
    log_level: LogLevel::Warning,
    stdout_log_level: LogLevel::Off,
    throughput: Throughput::new(2),
    pool_size: NonZeroUsize::MIN,
  };
  assert_eq!(application, expected_application);
}

#[test]
fn throughput_from_the_config_sets_the_batches_of_the_dispatcher() {
  assert_eq!(start("").handled.join(" "), "a1 a2 b1 b2 a3 a4 b3 b4");
  assert_eq!(start("app.batch-size = 3").handled.join(" "), "a1 a2 a3 b1 b2 b3 a4 b4");
}

#[test]
fn log_level_from_the_config_reaches_the_actors() {
  assert!(!start("").info_enabled, "application.conf sets WARNING");
  assert!(start("fraktor.loglevel = info").info_enabled, "the override sets INFO");
}

#[test]
fn invalid_settings_name_their_key() {
  for (overrides, key) in [
    ("fraktor.loglevel = LOUD", "fraktor.loglevel"),
    ("app.batch-size = 0", "fraktor.actor.default-dispatcher.throughput"),
    (
      "fraktor.actor.default-dispatcher.thread-pool-executor.fixed-pool-size = -1",
      "fraktor.actor.default-dispatcher.thread-pool-executor.fixed-pool-size",
    ),
  ] {
    let error = settings(APPLICATION_CONF, overrides).expect_err(overrides);
    assert!(matches!(&error, ConfigError::BadValue { path, .. } if path == key), "{overrides}: {error}");
  }
  let error = settings("fraktor.loglevel = ${app.missing}", "").expect_err("app.missing has no value");
  assert!(matches!(error, ConfigError::UnresolvedSubstitution { .. }), "{error}");
}

#[test]
fn both_readmes_list_the_example_and_its_test() {
  for (name, readme) in [("README.md", include_str!("../README.md")), ("README.ja.md", include_str!("../README.ja.md"))]
  {
    let indexed =
      readme.lines().any(|line| line.starts_with("| ") && line.contains(" | `config_hocon_actor_system` | "));
    assert!(indexed, "{name} must list the example in its index");
    let command = "cargo test -p fraktor-examples --test integration config_hocon_actor_system";
    assert!(readme.contains(command), "{name} must document the test command");
  }
}
