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

//! The actor system of a test whose streams run on a virtual clock. All of them run on the thread
//! of the test, and only the test lets time pass.

use std::{
  sync::{
    atomic::{AtomicBool, Ordering},
    Arc,
  },
  thread,
  time::{Duration, Instant},
};

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_kernel::kernel::actor::{
  actor_system::{configuration::SchedulerSettings, ActorSystem},
  scheduler::{LightArrayRevolverScheduler, Scheduler},
  setup::{ActorSystemSetup, ClockSetup, SchedulerSetup},
};
use fraktor_stream_kernel::{
  async_time::ManualClock,
  kernel::{
    interpreter::GraphInterpreter, materializer::StreamMaterializer, stage::StageLogic, stage_actor::StreamSupervisor,
  },
};

use super::stream_test_kit_spec::dilated;

pub(crate) struct VirtualTimeSystem {
  system: ActorSystem,
  pub(crate) materializer: StreamMaterializer,
  clock: Arc<ManualClock>,
}

impl VirtualTimeSystem {
  pub(crate) fn start() -> Self {
    let clock = Arc::new(ManualClock::new(Duration::from_secs(1)));
    let settings = SchedulerSettings::new(Duration::from_millis(10));
    let wheel = Arc::new(LightArrayRevolverScheduler::new(settings, clock.clone()));
    let scheduler = SchedulerSetup::new(move |_, _, _| -> Arc<dyn Scheduler> { wheel.clone() });
    let setup = ActorSystemSetup::empty().with_setup(scheduler).with_setup(ClockSetup::new(clock.clone()));
    let system = ActorSystem::with_setup("StreamSpec", Arc::new(ChannelBoundary::new()), setup);
    let supervisor = StreamSupervisor::start(&system).expect("stream supervisor");
    let materializer = StreamMaterializer::defaults().with_supervisor(&supervisor);
    let mut started = Self { system, materializer, clock };
    started.await_supervisor();
    started
  }

  /// Does all the work that is due now.
  pub(crate) fn rest(&mut self) {
    self.system.run_until_idle();
  }

  /// Lets `time` pass (`Thread.sleep`).
  pub(crate) fn advance(&mut self, time: Duration) {
    self.rest();
    self.clock.advance(time);
    self.rest();
  }

  /// Runs an empty stream until it starts. `/system` starts the supervisor on a thread of its own.
  /// From then on [`Self::rest`] drives the supervisor and its streams.
  fn await_supervisor(&mut self) {
    let started = Arc::new(AtomicBool::new(false));
    let flag = started.clone();
    let mut stage = StageLogic::new(vec![], vec![]);
    stage.set_pre_start(move |cx| {
      flag.store(true, Ordering::SeqCst);
      cx.complete_stage();
      Ok(())
    });
    let empty = self.materializer.materialize_interpreter(GraphInterpreter::new(vec![stage], vec![]), None);
    drop(empty.expect("an empty stream"));
    self.drive_until(|_| started.load(Ordering::SeqCst));
  }

  fn drive_until(&mut self, done: impl Fn(&ActorSystem) -> bool) {
    let deadline = Instant::now() + dilated(Duration::from_secs(10));
    self.rest();
    while !done(&self.system) {
      assert!(Instant::now() < deadline, "the system does not get on");
      thread::sleep(dilated(Duration::from_millis(1)));
      self.rest();
    }
  }
}

impl Drop for VirtualTimeSystem {
  fn drop(&mut self) {
    self.materializer.shutdown();
    drop(self.system.terminate());
    self.drive_until(ActorSystem::is_terminated);
  }
}
