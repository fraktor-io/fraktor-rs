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

//! What a supervisor does when an effector refuses its restart.

use std::{
  mem,
  sync::{
    atomic::{AtomicBool, Ordering},
    Arc, Mutex,
  },
  time::Duration,
};

use fraktor_actor_kernel::kernel::actor::supervision::ActorError;
use fraktor_actor_typed::{
  behavior::{Behavior, Behaviors, ExtensibleBehavior, Signal, SupervisorStrategy},
  context::{ActorContext, EffectorRestartGate},
};
use fraktor_testkit_typed::{actor_test_kit::ActorTestKit, ManualTime};

type Log = Arc<Mutex<Vec<String>>>;

struct Fail;

/// Keeps the gate closed while `inner` handles a message, as an effector does.
struct Gated {
  inner: Behavior<Fail>,
  closed: Arc<AtomicBool>,
  log: Log,
}

impl Gated {
  fn around(&self, inner: Behavior<Fail>) -> Behavior<Fail> {
    Behavior::from_extensible(Arc::new(Self { inner, closed: self.closed.clone(), log: self.log.clone() }))
  }
}

impl ExtensibleBehavior<Fail> for Gated {
  fn receive(&self, ctx: &mut dyn ActorContext<Fail>, message: Fail) -> Result<Behavior<Fail>, ActorError> {
    if !self.closed.load(Ordering::SeqCst) {
      return ctx.try_delegate(self.inner.clone(), message).map(|inner| self.around(inner));
    }
    *ctx.effector_restart_gate().expect("a gate") = EffectorRestartGate::Closed;
    let outcome = ctx.try_delegate(self.inner.clone(), message);
    let gate = mem::take(ctx.effector_restart_gate().expect("a gate"));
    let failure = outcome.map_or_else(|error| error.to_string(), |_| "none".to_string());
    self.log.lock().expect("log").push(format!("{gate:?}: {failure}"));
    Ok(Behaviors::same())
  }

  fn receive_signal(&self, ctx: &mut dyn ActorContext<Fail>, signal: &Signal) -> Result<Behavior<Fail>, ActorError> {
    let next = match signal {
      | Signal::Supervisor(owned) => self.inner.interpret_supervisor_signal(ctx, *owned),
      | signal => self.inner.interpret_signal(ctx, signal),
    };
    next?.canonicalize(&self.inner, ctx).map(|inner| self.around(inner))
  }
}

/// Fails for every message. Notes its starts, its restarts, and the end of its child.
fn failing(log: &Log) -> Behavior<Fail> {
  let log = log.clone();
  Behaviors::setup(move |ctx: &mut dyn ActorContext<Fail>| {
    let write = |what: &'static str| {
      let log = log.clone();
      move || log.lock().expect("log").push(what.to_string())
    };
    write("started")();
    let child_ends = write("child stopped");
    let _child = ctx.spawn_anonymous::<()>(Behaviors::receive_signal(move |_: &mut dyn ActorContext<()>, signal| {
      if matches!(signal, Signal::PostStop) {
        child_ends();
      }
      Behaviors::same()
    }));
    let restarts = write("PreRestart");
    Behaviors::try_receive_with_signal(
      |_: &mut dyn ActorContext<Fail>, Fail| Err(ActorError::message("a failure")),
      move |_: &mut dyn ActorContext<Fail>, signal: &Signal| {
        if matches!(signal, Signal::PreRestart) {
          restarts();
        }
        Ok(Behaviors::same())
      },
    )
  })
}

fn run_until_idle(kit: &ActorTestKit) {
  let system = kit.system().classic().downgrade();
  while system.run_one() {}
}

#[test]
fn should_return_the_failure_and_do_nothing_else_when_a_restart_is_refused() {
  const BACKOFF: Duration = Duration::from_secs(1);
  let limited = SupervisorStrategy::restart().with_limit(1, Duration::from_secs(3600));
  let backing_off = SupervisorStrategy::restart_with_backoff(BACKOFF, BACKOFF, 0.0).with_max_restarts(1);
  for strategy in [SupervisorStrategy::from(limited), SupervisorStrategy::from(backing_off)] {
    let kit = ActorTestKit::with_setup("RefusedRestart", ManualTime::config());
    let time = ManualTime::from_system(kit.system());
    let (log, closed) = (Log::default(), Arc::new(AtomicBool::new(true)));
    let (inside, gate) = (log.clone(), closed.clone());
    let actor = kit.spawn(Behaviors::setup(move |ctx: &mut dyn ActorContext<Fail>| {
      let supervised: Behavior<Fail> = Behaviors::supervise(failing(&inside)).on_failure_any(strategy.clone());
      let inner = supervised.start(ctx).expect("a started behavior");
      Behavior::from_extensible(Arc::new(Gated { inner, closed: gate.clone(), log: inside.clone() }))
    }));
    run_until_idle(&kit);
    let taken = || mem::take(&mut *log.lock().expect("log"));
    assert_eq!(taken(), ["started"]);

    // More refusals than the limit allows restarts.
    for _ in 0..3 {
      actor.tell(Fail);
      run_until_idle(&kit);
      time.time_passes(BACKOFF * 10);
      run_until_idle(&kit);
      assert_eq!(taken(), ["Refused: a failure"]);
    }

    closed.store(false, Ordering::SeqCst);
    actor.tell(Fail);
    run_until_idle(&kit);
    time.time_passes(BACKOFF * 10);
    run_until_idle(&kit);
    assert_eq!(taken(), ["PreRestart", "child stopped", "started"], "the refused restarts do not count");
  }
}
