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

//! Replays the runs of
//! `crates/actor-typed/kernel/specs/interface/typed_actor_system_close_contract.qnt` on a real
//! typed system (#583). The guardian spawns each child on a pinned
//! dispatcher, so the children run on threads of their own, and the children
//! count their `PostStop`. `holdHook` registers a termination hook in the
//! system branch that never answers, and `blockChildStop` keeps the first
//! child in `PostStop` until the run ends. Either way `close` must time out
//! at its limit, a dilated `close-actor-system-timeout`, without waiting for
//! the end. Each step delivers until the system is idle; the step after
//! `close` reads the system as `close` left it. The fixtures come from
//! `scripts/quint_fixtures/typed_actor_system_close.py`.

use std::{
  sync::{
    atomic::{AtomicBool, AtomicUsize, Ordering},
    mpsc::{self, Receiver, Sender},
    Arc, Mutex,
  },
  time::{Duration, Instant},
};

use fraktor_actor::adaptor::{std_dispatcher_prerequisites, ChannelBoundary};
use fraktor_actor_kernel::kernel::{
  actor::{
    actor_ref::ActorRef as ClassicActorRef,
    actor_system::coordinated_shutdown::settings::CoordinatedShutdownSettings,
    setup::ActorSystemSetup,
    supervision::ActorError,
    system_guardian::{RegisterTerminationHook, TerminationHookDone},
    Actor, ActorContext as ClassicActorContext, ClassicActorSystemProvider, Props as ClassicProps,
  },
  dispatch::Dispatchers,
  executor::ShardBoundary,
  message::Message,
};
use fraktor_actor_typed_kernel::{
  actor_system::ActorSystem,
  behavior::{Behaviors, Signal},
  context::ActorContext,
  props::Props,
};
use fraktor_testkit_typed::TestKitSettings;
use serde::Deserialize;

const PINNED: &str = "close-mbt-pinned";

struct Counters {
  spawned: AtomicUsize,
  stopped: AtomicUsize,
  // Whether the first child stays in `PostStop` until it is released.
  blocking: AtomicBool,
  released: Mutex<Receiver<()>>,
}

#[derive(Clone, Debug, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "camelCase")]
struct Observed {
  phase: String,
  spawned: usize,
  stopped: usize,
  hook_held: bool,
  child_blocked: bool,
  over_limit: bool,
  close_result: String,
  when_terminated: bool,
}

#[derive(Deserialize)]
struct Row {
  action: String,
  #[serde(flatten)]
  state: Observed,
}

#[derive(Debug)]
struct Diverged {
  step: String,
  model: Observed,
  real: Observed,
}

/// The real step a mutant's action stands for.
fn driven(action: &str) -> &str {
  match action {
    | "bugCloseSingleDrain" | "bugTimeoutWithoutError" | "bugCloseIgnoresLimit" => "close",
    | real => real,
  }
}

/// A termination hook in the system branch that never answers its notice.
struct HeldHook {
  system_guardian: ClassicActorRef,
  registered: Arc<AtomicBool>,
}

impl Actor for HeldHook {
  fn pre_start(&mut self, context: &mut ClassicActorContext<'_>) -> Result<(), ActorError> {
    context.tell(&self.system_guardian, RegisterTerminationHook);
    self.registered.store(true, Ordering::SeqCst);
    Ok(())
  }

  fn receive(&mut self, _context: &mut ClassicActorContext<'_>, _message: Message) -> Result<(), ActorError> {
    Ok(())
  }
}

struct Replay {
  system: ActorSystem<()>,
  counters: Arc<Counters>,
  release: Sender<()>,
  // A `close` that returns after this has waited for the blocked child: half
  // of how long the child blocks, far past the limit, so a scheduler stall
  // after a timely timeout cannot reach it.
  over_limit_after: Duration,
  hook: Option<ClassicActorRef>,
  over_limit: bool,
  close_result: &'static str,
}

impl Replay {
  fn new() -> Self {
    let (release, released) = mpsc::channel();
    let counters = Arc::new(Counters {
      spawned: AtomicUsize::new(0),
      stopped: AtomicUsize::new(0),
      blocking: AtomicBool::new(false),
      released: Mutex::new(released),
    });
    // Far longer than any limit the replay sets, so a `close` that waits for
    // the blocked child returns past its limit.
    let blocked_for = TestKitSettings::new().dilated(Duration::from_secs(10));
    let executors =
      ChannelBoundary::new().default_dispatcher_executor_factory().expect("the boundary runs dispatchers");
    let limit = TestKitSettings::new().dilated(Duration::from_millis(300));
    let setup = ActorSystemSetup::empty()
      .with_setup(CoordinatedShutdownSettings::defaults().with_close_actor_system_timeout(limit))
      .with_setup(std_dispatcher_prerequisites())
      .with_setup(Dispatchers::with_defaults().with_pinned(PINNED, executors));
    let spawning = Arc::clone(&counters);
    let guardian = Behaviors::receive(move |context: &mut dyn ActorContext<()>, ()| {
      let n = spawning.spawned.fetch_add(1, Ordering::SeqCst);
      let stopping = Arc::clone(&spawning);
      let child = Behaviors::receive_signal(move |_, signal: &Signal| {
        if matches!(signal, Signal::PostStop) {
          if n == 0 && stopping.blocking.load(Ordering::SeqCst) {
            match stopping.released.lock().expect("the release channel").recv_timeout(blocked_for) {
              | Ok(()) | Err(_) => {},
            }
          }
          stopping.stopped.fetch_add(1, Ordering::SeqCst);
        }
        Behaviors::same()
      });
      context.spawn_with_props::<()>(child, &format!("child-{n}"), Props::empty().with_dispatcher_from_config(PINNED));
      Behaviors::same()
    });
    let system = ActorSystem::with_setup(guardian, "TypedActorSystemCloseMbt", Arc::new(ChannelBoundary::new()), setup);
    Self {
      system,
      counters,
      release,
      over_limit_after: blocked_for / 2,
      hook: None,
      over_limit: false,
      close_result: "none",
    }
  }

  fn observe(&self) -> Observed {
    Observed {
      phase: String::from(match (self.system.classic().is_terminated(), self.close_result) {
        | (true, _) => "terminated",
        | (false, "none") => "running",
        | (false, _) => "terminating",
      }),
      spawned: self.counters.spawned.load(Ordering::SeqCst),
      stopped: self.counters.stopped.load(Ordering::SeqCst),
      hook_held: self.hook.is_some(),
      child_blocked: self.counters.blocking.load(Ordering::SeqCst),
      over_limit: self.over_limit,
      close_result: String::from(self.close_result),
      when_terminated: self.system.when_terminated().is_completed(),
    }
  }

  fn hold_hook(&mut self) {
    let registered = Arc::new(AtomicBool::new(false));
    let system = self.system.classic().downgrade();
    let guardian = system.resolve_actor_ref(&system.dead_letters().path().parent().with_child("system"));
    let hook = system
      .system_actor_of(
        ClassicProps::new({
          let registered = Arc::clone(&registered);
          move || HeldHook { system_guardian: guardian.clone(), registered: Arc::clone(&registered) }
        }),
        "held-hook",
      )
      .expect("the running system takes the hook");
    let settings = TestKitSettings::new();
    let deadline = Instant::now() + settings.dilated(Duration::from_secs(5));
    let wait_slice = settings.dilated(Duration::from_millis(10));
    // `/system` runs on `internal-dispatcher` (pooled) and starts `held-hook`
    // asynchronously via `Supervise`, while `held-hook` runs on the manual
    // default dispatcher. Drive until `pre_start` has enqueued
    // `RegisterTerminationHook` ahead of any subsequent `close`.
    while !registered.load(Ordering::SeqCst) {
      self.system.run_until_idle();
      if registered.load(Ordering::SeqCst) {
        break;
      }
      assert!(Instant::now() < deadline, "the held termination hook must register before close");
      let remaining = deadline.saturating_duration_since(Instant::now()).min(wait_slice);
      self.system.classic_system_mut().await_envelope(remaining);
    }
    self.hook = Some(hook);
  }

  /// Lets the held hook answer, so the system can end after the run.
  fn finish(mut self) {
    match self.release.send(()) {
      | Ok(()) | Err(_) => {},
    }
    if let Some(hook) = self.hook.take() {
      let guardian = self.system.classic().downgrade();
      let system_guardian = guardian.resolve_actor_ref(&guardian.dead_letters().path().parent().with_child("system"));
      system_guardian.tell(TerminationHookDone, hook);
      self.system.run_until_idle();
    }
  }

  fn step(&mut self, action: &str) {
    match driven(action) {
      | "init" => {},
      | "spawnChild" => {
        self.system.tell(());
        self.system.run_until_idle();
      },
      | "holdHook" => self.hold_hook(),
      | "blockChildStop" => self.counters.blocking.store(true, Ordering::SeqCst),
      | "close" => {
        let started = Instant::now();
        self.close_result = if self.system.close().is_ok() { "ok" } else { "timedOut" };
        self.over_limit = started.elapsed() > self.over_limit_after;
      },
      | other => panic!("unmapped Quint action {other}"),
    }
  }
}

fn runs(json: &str) -> Vec<(String, Vec<Row>)> {
  let runs: serde_json::Map<String, serde_json::Value> = serde_json::from_str(json).expect("the Quint fixture decodes");
  runs
    .into_iter()
    .map(|(run, rows)| (run, serde_json::from_value(rows).expect("each row carries the observed fields")))
    .collect()
}

fn replay(rows: &[Row]) -> Result<(), Box<Diverged>> {
  let mut replay = Replay::new();
  let mut result = Ok(());
  for row in rows {
    replay.step(&row.action);
    let real = replay.observe();
    if real != row.state {
      result = Err(Box::new(Diverged { step: row.action.clone(), model: row.state.clone(), real }));
      break;
    }
  }
  replay.finish();
  result
}

#[test]
fn typed_actor_system_close_replays_the_selected_runs() {
  let runs = runs(include_str!("typed_actor_system_close_traces.json"));
  assert_eq!(runs.len(), 5, "every run of the fixture is replayed");
  for (run, rows) in runs {
    if let Err(diverged) = replay(&rows) {
      panic!("{run}: {diverged:?}");
    }
  }
}

// The broken `close` returns while a child on the pinned dispatcher is still
// stopping. The real one returns once the system has terminated.
#[test]
fn typed_actor_system_close_rejects_a_single_drain() {
  let runs = runs(include_str!("typed_actor_system_close_single_drain_traces.json"));
  assert_eq!(runs.iter().map(|(name, _)| name.as_str()).collect::<Vec<_>>(), ["bugCloseSingleDrainTest"]);
  for (run, rows) in runs {
    match replay(&rows).map_err(|diverged| *diverged) {
      | Err(Diverged { step, model, real })
        if step == "bugCloseSingleDrain" && !model.when_terminated && real.when_terminated && real.stopped == 1 => {},
      | Ok(()) => panic!("{run}: the system follows the broken model"),
      | Err(diverged) => panic!("{run}: the replay must part at bugCloseSingleDrain: {diverged:?}"),
    }
  }
}

// The broken `close` answers `Ok` when its limit passes with the end still
// open. The real one answers an error, as the original throws
// `TimeoutException`.
#[test]
fn typed_actor_system_close_rejects_a_timeout_without_error() {
  let runs = runs(include_str!("typed_actor_system_close_timeout_without_error_traces.json"));
  assert_eq!(runs.iter().map(|(name, _)| name.as_str()).collect::<Vec<_>>(), ["bugTimeoutWithoutErrorTest"]);
  for (run, rows) in runs {
    match replay(&rows).map_err(|diverged| *diverged) {
      | Err(Diverged { step, model, real })
        if step == "bugTimeoutWithoutError" && model.close_result == "ok" && real.close_result == "timedOut" => {},
      | Ok(()) => panic!("{run}: the system follows the broken model"),
      | Err(diverged) => panic!("{run}: the replay must part at bugTimeoutWithoutError: {diverged:?}"),
    }
  }
}

// The broken `close` drains the end without a deadline, so it waits for the
// child still in `PostStop` and answers `Ok` past its limit. The real one
// answers `WaitTimedOut` at its limit.
#[test]
fn typed_actor_system_close_rejects_a_close_that_ignores_its_limit() {
  let runs = runs(include_str!("typed_actor_system_close_ignores_limit_traces.json"));
  assert_eq!(runs.iter().map(|(name, _)| name.as_str()).collect::<Vec<_>>(), ["bugCloseIgnoresLimitTest"]);
  for (run, rows) in runs {
    match replay(&rows).map_err(|diverged| *diverged) {
      | Err(Diverged { step, model, real })
        if step == "bugCloseIgnoresLimit"
          && model.over_limit
          && !real.over_limit
          && real.close_result == "timedOut" => {},
      | Ok(()) => panic!("{run}: the system follows the broken model"),
      | Err(diverged) => panic!("{run}: the replay must part at bugCloseIgnoresLimit: {diverged:?}"),
    }
  }
}
