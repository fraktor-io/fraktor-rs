// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2009-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! The scheduler selected for a single actor system.

use alloc::string::String;
use core::any::Any;
use core::time::Duration;
use fraktor_actor_port::scheduler::SchedulerCloseError;
use fraktor_actor_port::supervision::FailureCatcher;
use fraktor_actor_port::thread::ThreadFactory;
use fraktor_actor_port::Clock;
use portable_atomic::{AtomicBool, Ordering};

#[cfg(feature = "test-support")]
use fraktor_actor_port::scheduler::TickOutcome;

use super::extension::DedicatedSchedulers;
use super::wheel::SchedulerClock;
use super::{LightArrayRevolverScheduler, Scheduler, WeakScheduler};
use crate::kernel::actor::actor_system::configuration::{SchedulerSettings, Settings};
use crate::kernel::actor::logging::LogPublisher;
use crate::kernel::actor::setup::{ActorSystemSetup, ClockSetup, SchedulerSetup};
use crate::kernel::executor::ShardBoundary;
use crate::kernel::sync::Arc;

/// The one scheduler of an actor system, as `ActorSystem.scala:996, 1177-1185`
/// makes it: the wheel, or what the factory of a [`SchedulerSetup`] returned. No
/// wheel exists in the second case.
///
/// The system may have to drive its wheel, which a scheduler of the user does
/// not offer. So the system does not hold the two as the same type.
pub(crate) struct SystemScheduler {
  selected: Selected,
  installed_clock: Option<Arc<dyn Clock>>,
  tick_duration_warning: Option<String>,
  failure_catcher: Option<Arc<dyn FailureCatcher>>,
  dedicated: Arc<DedicatedSchedulers>,
}

enum Selected {
  Wheel(Arc<LightArrayRevolverScheduler>),
  Supplied(SuppliedScheduler),
}

/// A scheduler of the user, and what the system asks its scheduler besides,
/// which [`Scheduler`] does not answer.
struct SuppliedScheduler {
  scheduler: Arc<dyn Scheduler>,
  /// Pekko's schedulers read `System.nanoTime` (`LightArrayRevolverScheduler.scala:103`).
  /// This is the clock that stands for it in the other parts of the system.
  clock: SchedulerClock,
  tick_duration: Duration,
  closed: AtomicBool,
}

/// Notes that the scheduler has closed, also when its `close` unwinds.
struct NoteClosed<'a>(&'a AtomicBool);

impl Drop for NoteClosed<'_> {
  fn drop(&mut self) {
    self.0.store(true, Ordering::Release);
  }
}

impl SystemScheduler {
  pub(crate) fn new(
    setup: &ActorSystemSetup,
    settings: &Settings,
    log: LogPublisher,
    thread_factory: Arc<dyn ThreadFactory>,
    boundary: &Arc<dyn ShardBoundary>,
    catcher: Option<Arc<dyn FailureCatcher>>,
  ) -> Self {
    let scheduler_settings = setup.get::<SchedulerSettings>().copied().unwrap_or_else(SchedulerSettings::defaults);
    let installed_clock = setup.get::<ClockSetup>().map(ClockSetup::clock);
    let failure_catcher = catcher.clone();
    let dedicated = Arc::new(DedicatedSchedulers::new());
    let Some(scheduler_setup) = setup.get::<SchedulerSetup>() else {
      let (verified, _, tick_duration_warning) = scheduler_settings.verified();
      let wheel =
        LightArrayRevolverScheduler::new_with_clock(verified, Arc::clone(boundary), catcher, installed_clock.clone());
      let selected = Selected::Wheel(Arc::new(wheel));
      return Self { selected, installed_clock, tick_duration_warning, failure_catcher, dedicated };
    };
    let scheduler = scheduler_setup.create_scheduler(settings, log, thread_factory);
    // A pre-constructed `LightArrayRevolverScheduler` fixes its clock at
    // construction (`LightArrayRevolverScheduler.scala:99-103`). Expose that
    // wheel's clock as the authoritative system clock so scheduler tasks and
    // executor timers cannot observe mismatched clocks even when `ClockSetup`
    // is also present (#2865).
    if let Some(wheel) = Self::as_wheel(&scheduler) {
      wheel.join_system(catcher);
      let installed_clock = wheel.monotonic_clock();
      let selected = Selected::Wheel(wheel);
      return Self { selected, installed_clock, tick_duration_warning: None, failure_catcher, dedicated };
    }
    let supplied = SuppliedScheduler {
      scheduler,
      clock: SchedulerClock::system_with_clock(Arc::clone(boundary), installed_clock.clone()),
      tick_duration: scheduler_settings.tick_duration(),
      closed: AtomicBool::new(false),
    };
    let selected = Selected::Supplied(supplied);
    Self { selected, installed_clock, tick_duration_warning: None, failure_catcher, dedicated }
  }

  #[cfg(target_has_atomic = "ptr")]
  fn as_wheel(scheduler: &Arc<dyn Scheduler>) -> Option<Arc<LightArrayRevolverScheduler>> {
    let erased: Arc<dyn Any + Send + Sync> = scheduler.clone();
    erased.downcast().ok()
  }

  #[cfg(not(target_has_atomic = "ptr"))]
  fn as_wheel(scheduler: &Arc<dyn Scheduler>) -> Option<Arc<LightArrayRevolverScheduler>> {
    let wheel = (scheduler.as_ref() as &dyn Any).downcast_ref::<LightArrayRevolverScheduler>();
    wheel.map(|wheel| Arc::new(wheel.clone_handle()))
  }

  /// Returns the wheel, unless the user supplied another scheduler.
  pub(crate) fn wheel(&self) -> Option<&Arc<LightArrayRevolverScheduler>> {
    match &self.selected {
      | Selected::Wheel(wheel) => Some(wheel),
      | Selected::Supplied(_) => None,
    }
  }

  /// Returns the scheduler that the user supplied, unless it is a wheel.
  pub(crate) fn supplied(&self) -> Option<&Arc<dyn Scheduler>> {
    match &self.selected {
      | Selected::Wheel(_) => None,
      | Selected::Supplied(supplied) => Some(&supplied.scheduler),
    }
  }

  /// Borrows the scheduler as the user sees it.
  pub(crate) fn as_scheduler(&self) -> &dyn Scheduler {
    match &self.selected {
      | Selected::Wheel(wheel) => wheel.as_ref(),
      | Selected::Supplied(supplied) => supplied.scheduler.as_ref(),
    }
  }

  /// Returns whether both stand for one and the same scheduler.
  pub(crate) fn is_same_as(&self, other: &Self) -> bool {
    match (&self.selected, &other.selected) {
      | (Selected::Wheel(wheel), Selected::Wheel(others)) => Arc::ptr_eq(&wheel.inner, &others.inner),
      | (Selected::Supplied(supplied), Selected::Supplied(others)) => {
        Arc::ptr_eq(&supplied.scheduler, &others.scheduler)
      },
      | _ => false,
    }
  }

  /// Returns the failure catcher of the system.
  pub(crate) fn failure_catcher(&self) -> Option<&Arc<dyn FailureCatcher>> {
    self.failure_catcher.as_ref()
  }

  /// Makes `dedicated` a scheduler of an extension of this system, for as long as the
  /// extension keeps it. If it has no thread, it moves when the system is driven.
  pub(crate) fn add_dedicated(&self, dedicated: &Arc<Self>) {
    self.dedicated.add(dedicated);
  }

  /// Returns the scheduler as the user sees it.
  pub(crate) fn as_scheduler_arc(&self) -> Arc<dyn Scheduler> {
    match &self.selected {
      | Selected::Wheel(wheel) => LightArrayRevolverScheduler::as_scheduler_arc(wheel),
      | Selected::Supplied(supplied) => Arc::clone(&supplied.scheduler),
    }
  }

  /// Returns a handle for the dispatchers, which does not own the scheduler.
  pub(crate) fn downgrade(&self) -> WeakScheduler {
    let own = match &self.selected {
      | Selected::Wheel(wheel) => WeakScheduler::wheel(Arc::downgrade(wheel)),
      | Selected::Supplied(supplied) => WeakScheduler::custom(Arc::downgrade(&supplied.scheduler)),
    };
    own.with_dedicated(Arc::downgrade(&self.dedicated))
  }

  /// Returns the clock that the setup of the system fixes, if any.
  pub(crate) fn installed_clock(&self) -> Option<&Arc<dyn Clock>> {
    self.installed_clock.as_ref()
  }

  /// Returns the warning Pekko's scheduler logs when it raised the tick.
  pub(crate) fn tick_duration_warning(&self) -> Option<&str> {
    self.tick_duration_warning.as_deref()
  }

  /// Returns the clock of the system, when it has one.
  pub(crate) fn monotonic_clock(&self) -> Option<Arc<dyn Clock>> {
    match &self.selected {
      | Selected::Wheel(wheel) => wheel.monotonic_clock(),
      | Selected::Supplied(supplied) => supplied.clock.monotonic_clock(),
    }
  }

  /// Returns the tick of the wheel, or what the settings name for a supplied
  /// scheduler, which may have no tick.
  pub(crate) fn tick_duration(&self) -> Duration {
    match &self.selected {
      | Selected::Wheel(wheel) => wheel.tick_duration(),
      | Selected::Supplied(supplied) => supplied.tick_duration,
    }
  }

  /// Closes the scheduler, as `stopScheduler` does (`ActorSystem.scala:1193-1196`).
  ///
  /// # Errors
  ///
  /// Returns the error of the scheduler, which has closed all the same.
  pub(crate) fn close(&self) -> Result<(), SchedulerCloseError> {
    match &self.selected {
      | Selected::Wheel(wheel) => wheel.close(),
      | Selected::Supplied(supplied) => {
        let _closed = NoteClosed(&supplied.closed);
        supplied.scheduler.close()
      },
    }
  }

  /// Returns whether the scheduler has closed. A supplied scheduler has once its
  /// `close` has ended.
  pub(crate) fn is_closed(&self) -> bool {
    match &self.selected {
      | Selected::Wheel(wheel) => wheel.is_closed(),
      | Selected::Supplied(supplied) => supplied.closed.load(Ordering::Acquire),
    }
  }

  /// Steps the wheel once by hand, and each dedicated one that has no thread. The
  /// answer names the shortest sleep, and is `Stopped` once none of them goes on.
  ///
  /// A supplied scheduler is not the system's to step, so its part of the answer is
  /// the one of a wheel that has a thread.
  #[cfg(feature = "test-support")]
  pub(crate) fn next_tick(&self) -> TickOutcome {
    let own = match self.wheel() {
      | Some(wheel) => wheel.next_tick(),
      | None if self.is_closed() => TickOutcome::Stopped,
      | None => TickOutcome::Sleep(self.tick_duration()),
    };
    self.dedicated.alive().iter().fold(own, |outcome, dedicated| match dedicated.wheel() {
      | Some(wheel) if !wheel.drives_itself() => Self::sooner(outcome, wheel.next_tick()),
      | _ => outcome,
    })
  }

  /// Returns the outcome that calls for the next step sooner.
  #[cfg(feature = "test-support")]
  fn sooner(one: TickOutcome, other: TickOutcome) -> TickOutcome {
    match (one, other) {
      | (TickOutcome::Advanced, _) | (_, TickOutcome::Advanced) => TickOutcome::Advanced,
      | (TickOutcome::Stopped, open) | (open, TickOutcome::Stopped) => open,
      | (TickOutcome::Sleep(one), TickOutcome::Sleep(other)) => TickOutcome::Sleep(one.min(other)),
    }
  }

  /// Runs the due tasks of the wheel ([`LightArrayRevolverScheduler::fire_due_tasks`])
  /// and then those of the dedicated ones that are driven along. As in Pekko, one
  /// scheduler keeps no order with another.
  pub(crate) fn fire_due_tasks(&self, before_tick: &dyn Fn()) {
    if let Some(wheel) = self.wheel() {
      wheel.fire_due_tasks(before_tick);
    }
    for dedicated in self.dedicated.alive() {
      dedicated.fire_due_tasks(&|| {});
    }
  }

  /// Runs the due tasks of one drive turn
  /// ([`LightArrayRevolverScheduler::fire_due_tasks_in_turn`]).
  pub(crate) fn fire_due_tasks_in_turn(&self, before_tick: &dyn Fn()) {
    if let Some(wheel) = self.wheel() {
      wheel.fire_due_tasks_in_turn(before_tick);
    }
    for dedicated in self.dedicated.alive() {
      dedicated.fire_due_tasks_in_turn(&|| {});
    }
  }

  /// Returns whether a due task waits for the caller to drive the system
  /// ([`LightArrayRevolverScheduler::needs_drive`]).
  pub(crate) fn needs_drive(&self) -> bool {
    self.wheel().is_some_and(|wheel| wheel.needs_drive()) || self.dedicated.alive().iter().any(|own| own.needs_drive())
  }

  /// Returns whether a due task waits for the next drive
  /// ([`LightArrayRevolverScheduler::has_due_work`]), in the wheel or in a dedicated
  /// one that is driven along.
  pub(crate) fn has_due_work(&self) -> bool {
    self.wheel().is_some_and(|wheel| wheel.has_due_work())
      || self.dedicated.alive().iter().any(|own| own.has_due_work())
  }

  /// Returns whether a budgeted turn left due work behind
  /// ([`LightArrayRevolverScheduler::is_catching_up`]).
  pub(crate) fn is_catching_up(&self) -> bool {
    self.wheel().is_some_and(|wheel| wheel.is_catching_up())
      || self.dedicated.alive().iter().any(|own| own.is_catching_up())
  }

  /// Returns whether a thread moves the wheel
  /// ([`LightArrayRevolverScheduler::drives_itself`]).
  pub(crate) fn drives_itself(&self) -> bool {
    self.wheel().is_some_and(|wheel| wheel.drives_itself())
  }

  /// Returns how long the driver may wait before it steps the wheel
  /// ([`LightArrayRevolverScheduler::time_until_next_tick`]).
  pub(crate) fn time_until_next_tick(&self) -> Option<Duration> {
    let own = self.wheel().and_then(|wheel| wheel.time_until_next_tick());
    let dedicated = self.dedicated.alive().into_iter().filter_map(|dedicated| dedicated.time_until_next_tick());
    own.into_iter().chain(dedicated).min()
  }
}
