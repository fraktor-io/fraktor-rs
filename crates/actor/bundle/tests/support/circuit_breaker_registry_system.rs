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

//! A manually driven actor system for replaying circuit breaker traces.

use core::time::Duration;
use std::panic::{catch_unwind, AssertUnwindSafe};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_kernel::kernel::actor::actor_system::ActorSystem;
use fraktor_actor_kernel::kernel::actor::setup::{ActorSystemSetup, ClockSetup};
use fraktor_actor_kernel::kernel::executor::ShardBoundary;
use fraktor_actor_kernel::kernel::message::Envelope;
use fraktor_actor_kernel::kernel::pattern::circuit_breaker::{
  CircuitBreaker, CircuitBreakerConfig, CircuitBreakersConfig,
};
use fraktor_actor_port::Clock;

use super::idle_scheduler::IdleScheduler;

struct ManualBoundary(ChannelBoundary);

impl ShardBoundary for ManualBoundary {
  fn post(&self, envelope: Envelope) {
    self.0.post(envelope);
  }

  fn poll(&self) -> Option<Envelope> {
    self.0.poll()
  }

  fn poll_within(&self, max: Duration) -> Option<Envelope> {
    self.0.poll_within(max)
  }

  fn has_pending(&self) -> bool {
    self.0.has_pending()
  }

  fn close(&self) {
    self.0.close();
  }
}

#[derive(Default)]
struct ReplayClock(AtomicU64);

impl Clock for ReplayClock {
  fn monotonic(&self) -> Duration {
    Duration::from_millis(self.0.load(Ordering::Acquire))
  }
}

pub(crate) struct System {
  name: &'static str,
  config: CircuitBreakersConfig,
  pub(crate) system: ActorSystem,
  clock: Arc<ReplayClock>,
}

impl System {
  pub(crate) fn new(name: &'static str, config: CircuitBreakersConfig) -> Self {
    Self::new_with_clock(name, config, true)
  }

  pub(crate) fn new_with_clock(name: &'static str, config: CircuitBreakersConfig, clock_installed: bool) -> Self {
    let clock = Arc::new(ReplayClock::default());
    // Only a scheduler of its own lets a system start without a clock for the breaker.
    let setup = if clock_installed {
      ActorSystemSetup::empty().with_setup(ClockSetup::new(clock.clone()))
    } else {
      IdleScheduler::setup()
    }
    .with_setup(config.clone());
    let system = ActorSystem::with_setup(name, Arc::new(ManualBoundary(ChannelBoundary::new())), setup);
    Self { name, config, system, clock }
  }

  pub(crate) fn install_clock(&mut self) {
    let setup =
      ActorSystemSetup::empty().with_setup(self.config.clone()).with_setup(ClockSetup::new(self.clock.clone()));
    self.system = ActorSystem::with_setup(self.name, Arc::new(ManualBoundary(ChannelBoundary::new())), setup);
  }

  pub(crate) fn advance(&mut self, millis: u64) {
    self.system.run_until_idle();
    self.clock.0.fetch_add(millis, Ordering::Release);
    self.system.run_until_idle();
  }
}

pub(crate) fn inspect_duration(nanos: u64) -> i64 {
  let config = CircuitBreakersConfig::default().with_section(
    "observed",
    CircuitBreakerConfig { call_timeout: Some(Duration::from_nanos(nanos)), ..CircuitBreakerConfig::default() },
  );
  let mut system = System::new("CircuitBreakerDuration", config);
  match catch_unwind(AssertUnwindSafe(|| CircuitBreaker::lookup("observed", &mut system.system))) {
    | Ok(result) => {
      let duration = result.unwrap().settings().call_timeout();
      let millis = u64::try_from(duration.as_millis()).unwrap();
      assert_eq!(duration, Duration::from_millis(millis));
      i64::try_from(millis).unwrap()
    },
    | Err(panic) => {
      let message =
        panic.downcast_ref::<&str>().copied().or_else(|| panic.downcast_ref::<String>().map(String::as_str));
      assert_eq!(message, Some("circuit breaker duration exceeds the finite nanosecond range"));
      -1
    },
  }
}
