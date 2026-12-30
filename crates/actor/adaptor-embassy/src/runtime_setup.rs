// SPDX-License-Identifier: Apache-2.0

//! Runtime setup that prepares an actor system for cooperative Embassy driving.

use alloc::boxed::Box;
use core::fmt;

use fraktor_actor_kernel::kernel::{
  actor::{
    actor_system::configuration::SchedulerSettings,
    dispatch_settings::DispatchSettings,
    error::ConfigurationError,
    logging::LoggersSetup,
    setup::{ActorSystemSetup, ClockSetup, Setup},
  },
  dispatch::INTERNAL_DISPATCHER_ID,
  executor::ShardBoundary,
  runtime_setup::{PreparedBoundary, RuntimeSource},
  sync::Arc,
};
use fraktor_actor_port::Clock;

use crate::{
  pump_setup::EmbassyPumpSetup, EmbassyBoundary, EmbassyClock, EmbassyHost, EmbassyProfile, EmbassyWakeSignal,
};

/// Prepares an actor system to run cooperatively on an Embassy executor.
///
/// Pass this setup to `ActorSystem::create_with_setup`, then attach an
/// [`EmbassyPump`](crate::EmbassyPump) to drive the system without taking
/// ownership. Each created system receives a fresh [`EmbassyWakeSignal`] and
/// [`EmbassyBoundary`], so one setup can start several systems without sharing
/// mutable state.
///
/// Embassy always disallows blocking waits (`may_block_caller == false`) and
/// registers no default runtime because each system requires a host from the
/// application.
#[derive(Clone)]
pub struct EmbassyRuntimeSetup {
  host: Arc<dyn EmbassyHost>,
  profile: Option<EmbassyProfile>,
}

impl EmbassyRuntimeSetup {
  /// Creates a runtime setup backed by `host`.
  #[must_use]
  pub fn new(host: Arc<dyn EmbassyHost>) -> Self {
    Self { host, profile: None }
  }

  /// Applies bounded mailbox, scheduler wheel, and logger dispatcher defaults
  /// from `profile` whenever the application's setup does not already specify
  /// them.
  #[must_use]
  pub const fn with_profile(mut self, profile: EmbassyProfile) -> Self {
    self.profile = Some(profile);
    self
  }
}

impl RuntimeSource for EmbassyRuntimeSetup {
  fn prepare(&self, setup: ActorSystemSetup) -> Result<PreparedBoundary, ConfigurationError> {
    let mut setup = setup;
    if let Some(profile) = self.profile {
      if setup.get::<SchedulerSettings>().is_none() {
        setup = setup.with_setup(profile.scheduler_settings());
      }
      if setup.get::<DispatchSettings>().is_none() {
        setup = setup.with_setup(profile.dispatch_settings());
      }
      if setup.get::<LoggersSetup>().is_none() {
        setup = setup.with_setup(LoggersSetup::defaults().with_loggers_dispatcher(INTERNAL_DISPATCHER_ID));
      }
    }
    if setup.get::<ClockSetup>().is_none() {
      let clock: Arc<dyn Clock> = Arc::from(Box::new(EmbassyClock::new(Arc::clone(&self.host))) as Box<dyn Clock>);
      setup = setup.with_setup(ClockSetup::new(clock));
    }
    let signal = Arc::new(EmbassyWakeSignal::new(Arc::clone(&self.host)));
    let boundary = EmbassyBoundary::new(Arc::clone(&self.host), Arc::clone(&signal));
    let boundary: Arc<dyn ShardBoundary> = Arc::from(Box::new(boundary) as Box<dyn ShardBoundary>);
    let setup = setup.with_setup(EmbassyPumpSetup::new(Arc::clone(&self.host), signal));
    Ok(PreparedBoundary::new(boundary, setup))
  }
}

impl Setup for EmbassyRuntimeSetup {
  fn runtime_source(&self) -> Option<&dyn RuntimeSource> {
    Some(self)
  }
}

impl fmt::Debug for EmbassyRuntimeSetup {
  fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
    formatter.debug_struct("EmbassyRuntimeSetup").field("profile", &self.profile).finish_non_exhaustive()
  }
}
