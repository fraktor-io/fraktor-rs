// SPDX-License-Identifier: Apache-2.0
//
// Copyright 2024-2026 IDEO PLUS LLC
// Copyright 2026 The Fraktor Project Authors
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.

//! What supervisors and stashes do inside an effector.

use std::{
  mem,
  sync::{
    atomic::{AtomicBool, Ordering},
    Arc, Mutex,
  },
  time::Duration,
};

use fraktor_actor_kernel::kernel::actor::supervision::ActorError;
use fraktor_actor_typed_kernel::{
  actor_ref::ActorRef,
  behavior::{Behavior, Behaviors, ExtensibleBehavior, Signal, SupervisorStrategy},
  context::{ActorContext, EffectorScope},
  stash::StashBuffer,
};
use fraktor_testkit_typed::{actor_test_kit::ActorTestKit, ManualTime};

type Log = Arc<Mutex<Vec<String>>>;

struct Fail;

/// Runs the scope while `inner` handles a message, as an effector does.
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
    *ctx.effector_scope().expect("a scope") = EffectorScope::running();
    let outcome = ctx.try_delegate(self.inner.clone(), message);
    let refused = mem::take(ctx.effector_scope().expect("a scope")).has_refused_restart();
    let failure = outcome.map_or_else(|error| error.to_string(), |_| "none".to_string());
    self.log.lock().expect("log").push(format!("{refused}: {failure}"));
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

/// Spawns [`failing`] below a supervisor and an effector that refuses restarts while `closed`.
fn spawn_gated(
  kit: &ActorTestKit,
  strategy: SupervisorStrategy,
  log: &Log,
  closed: &Arc<AtomicBool>,
) -> ActorRef<Fail> {
  let (log, closed) = (log.clone(), closed.clone());
  kit.spawn(Behaviors::setup(move |ctx: &mut dyn ActorContext<Fail>| {
    let supervised: Behavior<Fail> = Behaviors::supervise(failing(&log)).on_failure_any(strategy.clone());
    let inner = supervised.start(ctx).expect("a started behavior");
    Behavior::from_extensible(Arc::new(Gated { inner, closed: closed.clone(), log: log.clone() }))
  }))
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
    let actor = spawn_gated(&kit, strategy, &log, &closed);
    run_until_idle(&kit);
    let taken = || mem::take(&mut *log.lock().expect("log"));
    assert_eq!(taken(), ["started"]);

    // More refusals than the limit allows restarts.
    for _ in 0..3 {
      actor.tell(Fail);
      run_until_idle(&kit);
      time.time_passes(BACKOFF * 10);
      run_until_idle(&kit);
      assert_eq!(taken(), ["true: a failure"]);
    }

    closed.store(false, Ordering::SeqCst);
    actor.tell(Fail);
    run_until_idle(&kit);
    time.time_passes(BACKOFF * 10);
    run_until_idle(&kit);
    assert_eq!(taken(), ["PreRestart", "child stopped", "started"], "the refused restarts do not count");
  }
}

/// A supervisor at its limit gives up by itself, so the effector has refused nothing.
#[test]
fn should_record_no_refusal_when_the_limit_has_ended_the_restarts() {
  const BACKOFF: Duration = Duration::from_secs(1);
  let limited = SupervisorStrategy::restart().with_limit(1, Duration::from_secs(3600));
  let backing_off = SupervisorStrategy::restart_with_backoff(BACKOFF, BACKOFF, 0.0)
    .with_max_restarts(1)
    .with_reset_backoff_after(BACKOFF * 100);
  let strategies =
    [(SupervisorStrategy::from(limited), "false: a failure"), (SupervisorStrategy::from(backing_off), "false: none")];
  for (strategy, outcome) in strategies {
    let kit = ActorTestKit::with_setup("LimitReached", ManualTime::config());
    let time = ManualTime::from_system(kit.system());
    let (log, closed) = (Log::default(), Arc::new(AtomicBool::new(false)));
    let actor = spawn_gated(&kit, strategy, &log, &closed);
    run_until_idle(&kit);
    actor.tell(Fail);
    run_until_idle(&kit);
    time.time_passes(BACKOFF);
    run_until_idle(&kit);
    let taken = || mem::take(&mut *log.lock().expect("log"));
    assert_eq!(taken(), ["started", "PreRestart", "child stopped", "started"]);

    closed.store(true, Ordering::SeqCst);
    actor.tell(Fail);
    run_until_idle(&kit);
    assert_eq!(taken(), [outcome]);
  }
}

/// Stashes each message, and opens the stash for 0.
fn stashing(stash: &StashBuffer<u32>) -> Behavior<u32> {
  let stash = stash.clone();
  Behaviors::try_receive(move |ctx: &mut dyn ActorContext<u32>, number: u32| {
    if number == 0 {
      return stash.try_unstash_all(ctx, Behaviors::same());
    }
    stash.stash(number);
    Ok(Behaviors::same())
  })
}

#[test]
fn should_fail_and_keep_the_message_when_its_turn_cannot_reach_the_behavior_that_asked() {
  let kit = ActorTestKit::new("LostTurn");
  let (stash, log) = (StashBuffer::new(4), Log::default());
  let (inside, notes) = (stash.clone(), log.clone());
  let actor = kit.spawn(Behaviors::setup(move |ctx: &mut dyn ActorContext<String>| {
    // Its `transform_messages` is gone when the turn comes.
    let asking = stashing(&inside).transform_messages(|text: String| text.parse().ok()).start(ctx).expect("a behavior");
    let notes = notes.clone();
    Behaviors::receive(move |ctx: &mut dyn ActorContext<String>, text: String| {
      *ctx.effector_scope().expect("a scope") = EffectorScope::running();
      asking.interpret_message(ctx, text).expect("a handled message");
      let unstashes = mem::take(ctx.effector_scope().expect("a scope")).take_unstashes();
      for mut unstash in unstashes {
        assert!(unstash.begin_turn());
        let failure = unstash.handle_next(ctx, &Behaviors::ignore()).expect_err("a failure").to_string();
        notes.lock().expect("log").push(failure);
      }
      Behaviors::same()
    })
  }));
  for text in ["7", "0"] {
    actor.tell(text.to_string());
    run_until_idle(&kit);
  }
  let failures = log.lock().expect("log").clone();
  assert_eq!(failures.len(), 1);
  assert!(failures[0].contains("did not reach the behavior that asked for it"), "{failures:?}");
  assert!(stash.contains(&7), "the message stays in the stash");
}

/// Notes that it is gone, and panics.
struct PanicsOnDrop(Log);

impl Drop for PanicsOnDrop {
  fn drop(&mut self) {
    self.0.lock().expect("log").push("dropped".to_string());
    panic!("the drop of a function panics (expected)");
  }
}

/// Pekko leaves the function of an unstash to the garbage collector, so its drop decides nothing. That
/// holds for an unstash that the effector never gets, too.
#[test]
fn should_answer_an_unstash_that_leaves_nothing_to_the_effector_although_its_function_panics_on_drop() {
  let kit = ActorTestKit::new("NothingToUnstash");
  let log = Log::default();
  let notes = log.clone();
  let actor = kit.spawn(Behaviors::receive(move |ctx: &mut dyn ActorContext<u32>, number: u32| {
    let stash = StashBuffer::new(1);
    *ctx.effector_scope().expect("a scope") = EffectorScope::running();
    for (messages, behavior) in [(0, Behaviors::same()), (1, Behaviors::unhandled())] {
      for _ in 0..messages {
        stash.stash(number);
      }
      let value = PanicsOnDrop(notes.clone());
      let outcome = stash.try_unstash(ctx, behavior, 1, move |number| {
        let _value = &value;
        number
      });
      notes.lock().expect("log").push(if outcome.is_ok() { "went on" } else { "refused" }.to_string());
    }
    let unstashes = mem::take(ctx.effector_scope().expect("a scope")).take_unstashes();
    notes.lock().expect("log").push(format!("{} unstashes", unstashes.len()));
    Behaviors::same()
  }));
  actor.tell(7);
  run_until_idle(&kit);
  assert_eq!(*log.lock().expect("log"), ["dropped", "went on", "dropped", "refused", "0 unstashes"]);
}
