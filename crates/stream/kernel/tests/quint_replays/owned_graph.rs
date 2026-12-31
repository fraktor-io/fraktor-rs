// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2015-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! A graph without an actor. Its owner moves the clock and fires the timers.

use std::{sync::Arc, time::Duration};

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_kernel::kernel::actor::actor_system::ActorSystem;
use fraktor_stream_kernel::kernel::{
  async_time::{ManualClock, SharedClock, StageTimerRegistry},
  error::StreamError,
  interpreter::GraphInterpreter,
  stage::{StageContext, StageLogic},
  stage_actor::StreamSupervisor,
};

use super::log_records::LogRecords;

const EVENTS: usize = 100;

pub(crate) struct OwnedGraph {
  system: ActorSystem,
  pub(crate) records: LogRecords,
  pub(crate) interpreter: GraphInterpreter,
  pub(crate) timers: StageTimerRegistry,
  clock: Arc<ManualClock>,
}

impl OwnedGraph {
  /// Starts the stages of `stages`. The supervisor only takes their logs.
  pub(crate) fn start(stages: impl FnOnce(&StageTimerRegistry) -> Vec<StageLogic>) -> Self {
    let mut system = ActorSystem::new("OwnedGraph", Arc::new(ChannelBoundary::new()));
    let supervisor = StreamSupervisor::start(&system).expect("stream supervisor");
    let records = LogRecords::attach(&mut system);
    let clock = Arc::new(ManualClock::new(Duration::ZERO));
    let timers = StageTimerRegistry::new(SharedClock::new(clock.clone()));
    let mut interpreter = GraphInterpreter::new(stages(&timers), vec![]).with_supervisor(supervisor);
    interpreter.init();
    interpreter.execute(EVENTS);
    Self { system, records, interpreter, timers, clock }
  }

  /// Fires what is due at `time`, and returns how often `onTimer` ran.
  pub(crate) fn fire_at(&mut self, time: Duration) -> usize {
    self.clock.advance(time.saturating_sub(self.clock.now()));
    let fired = self.timers.fire_due(&mut self.interpreter, EVENTS);
    self.system.run_until_idle();
    fired
  }

  /// Runs `work` as an async callback of `stage`.
  pub(crate) fn on(&mut self, stage: usize, work: impl FnOnce(&mut StageContext<'_>) -> Result<(), StreamError>) {
    self.interpreter.invoke_stage_callback(stage, work);
    self.interpreter.execute(EVENTS);
    self.system.run_until_idle();
  }

  pub(crate) fn finish(&mut self) {
    self.interpreter.finish();
    self.system.run_until_idle();
  }
}
