// SPDX-License-Identifier: Apache-2.0

//! A classic `ActorSystem` started with settings read from HOCON text.
//!
//! No crate builds an `ActorSystem` from a `Config` yet (#1025), and nothing loads
//! `application.conf` by itself (#1023). [`HoconSettings`] therefore maps the few
//! `fraktor.*` keys this example uses to the typed setups of the actor system.

mod batch_worker;
mod hocon_settings;
mod startup_report;

use std::{
  error::Error,
  sync::{mpsc, Arc},
  time::Duration,
};

pub use batch_worker::BatchWorker;
use fraktor_actor_kernel::kernel::{
  actor::{actor_system::ActorSystem, setup::ActorSystemSetup, Props},
  executor::ShardBoundary,
};
use fraktor_config_kernel::{Config, ConfigError};
pub use hocon_settings::HoconSettings;
pub use startup_report::StartupReport;

/// The defaults, the lowest layer of the configuration.
pub const REFERENCE_CONF: &str = include_str!("config_hocon_actor_system/reference.conf");

/// The number of jobs each of the two workers receives.
const JOBS_PER_WORKER: u32 = 4;

/// Layers `overrides` over `application` over [`REFERENCE_CONF`], then resolves the substitutions.
///
/// Substitutions are resolved last, so `${app.batch-size}` in `application` sees a value from
/// `overrides`.
///
/// # Errors
/// Returns the [`ConfigError`] of a layer that does not parse or a substitution that does not resolve.
pub fn load_config(application: &str, overrides: &str) -> Result<Config, ConfigError> {
  let reference = Config::parse_str(REFERENCE_CONF)?;
  let application = Config::parse_str(application)?;
  Config::parse_str(overrides)?.with_fallback(&application).with_fallback(&reference).resolve()
}

/// Starts an actor system with `setup` and reports what its actors see of the settings.
///
/// Workers `a` and `b` each receive four jobs while the default dispatcher is held up. Once
/// it goes on, a dispatcher with one thread switches workers after `throughput` jobs, so the order
/// of the handled jobs shows the setting. With more threads the order is not fixed.
///
/// # Errors
/// Returns a channel error if an actor does not report within `timeout`, or the refusal of the
/// default dispatcher to take the task that holds it up.
pub fn observe_startup(
  name: &str,
  boundary: Arc<dyn ShardBoundary>,
  setup: ActorSystemSetup,
  timeout: Duration,
) -> Result<StartupReport, Box<dyn Error + Send + Sync>> {
  let mut system = ActorSystem::with_setup(name, boundary, setup);
  let (started, starts) = mpsc::channel();
  let (handled, jobs) = mpsc::channel();
  let workers = ["a", "b"].map(|worker| {
    let (started, handled) = (started.clone(), handled.clone());
    system.actor_of(Props::diagnostic(move |log| BatchWorker::new(log, worker, started.clone(), handled.clone())))
  });
  let info_enabled = starts.recv_timeout(timeout)?;
  starts.recv_timeout(timeout)?;

  let (entered, held) = mpsc::channel();
  let (release, released) = mpsc::channel::<()>();
  let hold = Box::new(move || {
    let _sent = entered.send(());
    let _released = released.recv_timeout(timeout);
  });
  system.execution_context().execute(hold).map_err(|failure| failure.to_string())?;
  held.recv_timeout(timeout)?;
  for worker in &workers {
    (1..=JOBS_PER_WORKER).for_each(|job| worker.tell(job, worker.no_sender()));
  }
  release.send(())?;

  let handled = (0..JOBS_PER_WORKER * 2).map(|_| jobs.recv_timeout(timeout)).collect::<Result<_, _>>()?;
  let report = StartupReport { system_name: system.name().to_owned(), info_enabled, handled };
  let _termination = system.terminate();
  Ok(report)
}
