// SPDX-License-Identifier: Apache-2.0

//! Start a classic `ActorSystem` with `fraktor.*` settings from a HOCON `application.conf`.
//!
//! Teaches:
//! - Parsing HOCON with `Config::parse_str` and layering it over defaults with `with_fallback`
//! - Resolving `${...}` substitutions with `Config::resolve` after the layers are merged, so an
//!   override of `app.batch-size` also changes the dispatcher's `throughput`
//! - Turning the typed values into the setups of `ActorSystem::with_setup`, and seeing the log
//!   level and the throughput take effect in running actors
//!
//! The example reads the file and maps the `fraktor.*` keys to setups itself: `ConfigFactory` (#1023)
//! and building an `ActorSystem` from a `Config` (#1025) are not available yet.
//!
//! Run:
//! `cargo run -p fraktor-examples --example config_hocon_actor_system`

use std::{fs, io, sync::Arc, time::Duration};

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_adaptor_std::{condvar::CondvarSignalFactory, thread_pool::ThreadPoolExecutorFactory};
use fraktor_examples::{
  config_hocon_actor_system::{load_config, observe_startup, HoconSettings},
  run_example,
};
use fraktor_testkit::test_kit_extension::TestTimeFactor;

const APPLICATION_CONF: &str = concat!(env!("CARGO_MANIFEST_DIR"), "/src/config_hocon_actor_system/application.conf");

fn main() -> io::Result<()> {
  let application = fs::read_to_string(APPLICATION_CONF)?;
  let timeout = TestTimeFactor::from_env().dilated(Duration::from_secs(3));

  run_example(|out| {
    for (title, overrides) in [("application.conf", ""), ("app.batch-size = 3", "app.batch-size = 3")] {
      let config = load_config(&application, overrides).map_err(io::Error::other)?;
      let settings = HoconSettings::from_config(&config).map_err(io::Error::other)?;
      let name = config.get_string("app.name").map_err(io::Error::other)?;
      let setup = settings
        .into_setup(Arc::new(CondvarSignalFactory), |threads| Arc::new(ThreadPoolExecutorFactory::new(threads)));
      let report =
        observe_startup(&name, Arc::new(ChannelBoundary::new()), setup, timeout).map_err(io::Error::other)?;

      writeln!(out, "[{title}]")?;
      writeln!(out, "greeting: {}", config.get_string("app.greeting").map_err(io::Error::other)?)?;
      writeln!(out, "system name: {}", report.system_name)?;
      writeln!(out, "log level: {:?}, info enabled in actors: {}", settings.log_level, report.info_enabled)?;
      writeln!(out, "throughput: {}, threads: {}", settings.throughput.messages(), settings.pool_size)?;
      writeln!(out, "handled: {}", report.handled.join(" "))?;
    }
    Ok(())
  })
}
