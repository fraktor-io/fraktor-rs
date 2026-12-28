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

//! A thread-backed dispatcher executor whose work a test can hold back.

use std::{
  mem,
  sync::{Arc, Condvar, Mutex},
  time::Duration,
};

use fraktor_actor::adaptor::{std_dispatcher_prerequisites, ChannelBoundary};
use fraktor_actor_kernel::kernel::{
  actor::{
    actor_system::ActorSystem,
    logging::{LoggerSpec, LoggersSetup},
    setup::ActorSystemSetup,
  },
  dispatch::{Dispatchers, Throughput, DEFAULT_DISPATCHER_ID, INTERNAL_DISPATCHER_ID},
  executor::ShardBoundary,
};
use fraktor_actor_port::{
  DispatcherExecutor, DispatcherExecutorFactory, ExecutionFailure, RejectedExecution, Runnable,
};

use crate::test_time::TestTime;

type HeldRun = (Arc<OpenThreads>, Runnable);

#[derive(Default)]
struct GateState {
  closed: bool,
  held: Vec<HeldRun>,
  passed: usize,
  hold_waits: bool,
}

#[derive(Default)]
struct Gate {
  state: Mutex<GateState>,
  changed: Condvar,
}

impl Gate {
  /// Counts `run` among those that passed the gate, until it has ended or was dropped.
  fn let_through(self: &Arc<Self>, state: &mut GateState, run: Runnable) -> Runnable {
    state.passed += 1;
    let affinity_key = run.affinity_key();
    let passed = PassedRun(Arc::clone(self));
    let counted = Runnable::new(move || {
      let _passed = passed;
      run.run();
    });
    match affinity_key {
      | Some(key) => counted.with_affinity_key(key),
      | None => counted,
    }
  }
}

struct PassedRun(Arc<Gate>);

impl Drop for PassedRun {
  fn drop(&mut self) {
    self.0.state.lock().unwrap().passed -= 1;
    self.0.changed.notify_all();
  }
}

/// Runs work on the threads of the platform's internal dispatcher, except while it is held.
#[derive(Clone)]
pub(crate) struct GatedExecutor {
  threads: Arc<dyn DispatcherExecutorFactory>,
  gate: Arc<Gate>,
}

impl GatedExecutor {
  pub(crate) fn new() -> Self {
    let threads = ChannelBoundary::new().internal_dispatcher_executor_factory().expect("std has threads");
    Self { threads, gate: Arc::default() }
  }

  /// Starts a system on threads whose internal dispatcher is this executor.
  pub(crate) fn start_system(&self, name: &str) -> ActorSystem {
    ActorSystem::with_setup(name, Arc::new(ChannelBoundary::new()), self.setup())
  }

  /// The setup of a system on threads whose internal dispatcher is this executor.
  pub(crate) fn setup(&self) -> ActorSystemSetup {
    self.setup_without_prerequisites().with_setup(std_dispatcher_prerequisites())
  }

  /// [`setup`](Self::setup) for a host that supplies the `DispatcherPrerequisites` itself. It has no
  /// logger actor, because the start of a system waits for each of them as well.
  pub(crate) fn setup_without_prerequisites(&self) -> ActorSystemSetup {
    ActorSystemSetup::empty()
      .with_setup(self.dispatchers())
      .with_setup(LoggersSetup::default().with_loggers(vec![LoggerSpec::standard_out_logger()]))
  }

  /// The dispatchers of a system on threads, of which the internal one is this executor.
  pub(crate) fn dispatchers(&self) -> Dispatchers {
    let default = ChannelBoundary::new().default_dispatcher_executor_factory().expect("std has threads");
    Dispatchers::with_defaults().with_executor(DEFAULT_DISPATCHER_ID, default, Throughput::new(5)).with_executor(
      INTERNAL_DISPATCHER_ID,
      Arc::new(self.clone()),
      Throughput::new(5),
    )
  }

  /// Keeps every run that comes from now on, until [`release`](Self::release), and waits for the
  /// end of those that came before. An actor answers from inside its run, and the same run takes the
  /// next message as well (`Mailbox.scala:277-294`), so a run that is left over would pass the gate.
  pub(crate) fn hold(&self) {
    let mut state = self.gate.state.lock().unwrap();
    state.closed = true;
    let limit = TestTime::dilated(Duration::from_secs(10));
    let must_wait = |state: &mut GateState| {
      let waits = state.passed > 0;
      if mem::replace(&mut state.hold_waits, waits) != waits {
        self.gate.changed.notify_all();
      }
      waits
    };
    let (state, waited) = self.gate.changed.wait_timeout_while(state, limit, must_wait).unwrap();
    let passed = state.passed;
    drop(state);
    assert!(!waited.timed_out(), "{passed} runs that came before the hold have not ended");
  }

  /// Returns once a [`hold`](Self::hold) waits for runs that came before it.
  pub(crate) fn await_waiting_hold(&self) {
    let limit = TestTime::dilated(Duration::from_secs(5));
    let state = self.gate.state.lock().unwrap();
    let (state, waited) = self.gate.changed.wait_timeout_while(state, limit, |state| !state.hold_waits).unwrap();
    drop(state);
    assert!(!waited.timed_out(), "no hold waits for the runs that came before it");
  }

  /// The number of runs that the closed gate keeps.
  pub(crate) fn held_runs(&self) -> usize {
    self.gate.state.lock().unwrap().held.len()
  }

  /// Hands the runs that were kept to the threads, and every later one at once.
  pub(crate) fn release(&self) {
    let held: Vec<HeldRun> = {
      let mut state = self.gate.state.lock().unwrap();
      state.closed = false;
      let held = mem::take(&mut state.held);
      held.into_iter().map(|(threads, run)| (threads, self.gate.let_through(&mut state, run))).collect()
    };
    for (threads, run) in held {
      threads.0.execute(run).expect("the threads take a run that was held");
    }
  }

  fn gated(&self, threads: Box<dyn DispatcherExecutor>) -> Box<dyn DispatcherExecutor> {
    Box::new(GatedThreads { threads: Mutex::new(Some(Arc::new(OpenThreads(threads)))), gate: Arc::clone(&self.gate) })
  }
}

impl DispatcherExecutorFactory for GatedExecutor {
  fn create(&self, name: &str) -> Box<dyn DispatcherExecutor> {
    self.gated(self.threads.create(name))
  }

  fn create_pinned(&self, name: &str) -> Box<dyn DispatcherExecutor> {
    self.gated(self.threads.create_pinned(name))
  }
}

/// Threads that shut down once nobody has a run for them any more. The system may end while
/// [`GatedExecutor::release`] still hands over the runs that were held.
struct OpenThreads(Box<dyn DispatcherExecutor>);

impl Drop for OpenThreads {
  fn drop(&mut self) {
    self.0.shutdown();
  }
}

struct GatedThreads {
  /// `None` after the shutdown. A run that is held keeps the threads open for itself.
  threads: Mutex<Option<Arc<OpenThreads>>>,
  gate: Arc<Gate>,
}

impl DispatcherExecutor for GatedThreads {
  fn execute(&self, run: Runnable) -> Result<(), ExecutionFailure> {
    let Some(threads) = self.threads.lock().unwrap().clone() else {
      return Err(RejectedExecution::new(run).into());
    };
    let run = {
      let mut state = self.gate.state.lock().unwrap();
      if state.closed {
        state.held.push((threads, run));
        return Ok(());
      }
      self.gate.let_through(&mut state, run)
    };
    threads.0.execute(run)
  }

  /// Refuses every later run. The threads still run those that were taken, as the orderly shutdown
  /// of a dispatcher's executor does (`Dispatcher.scala:135-140`).
  fn shutdown(&self) {
    let threads = self.threads.lock().unwrap().take();
    drop(threads);
  }
}
