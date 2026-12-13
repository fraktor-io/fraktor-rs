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

//! Replays the runs of `crates/fraktor-actor/specs/restart_window.qnt` (#1542)
//! from the fixture `crates/fraktor-actor/tests/restart_window_traces.json`
//! (written by scripts/quint_run_fixtures.py) on [`RestartHistory`] and
//! [`ActorSystem`].
//!
//! The run's world names the limit (`maxRetries`: `Unlimited` or
//! `Bounded(r)`) and the window (`NoWindow` or `Within(win)`, in seconds).
//! The steps: `tick(d)` moves the clock `d` seconds; `crash` asks the history
//! for one more restart at the current time, and the answer restarts the child
//! or stops it. After each step the replay compares the history's count and
//! window start, whether the child lives, and how many restarts and stops
//! there were.
//!
//! The stop-once run compares liveness and lifecycle hook counts after each
//! input to a real actor system. It settles the child's failed receive before
//! sending `stopAgain` to the same actor reference and settling again.
//! The negative controls first differ at a `crash` or, for `stopTwice`,
//! at `stopAgain`.

use alloc::string::String;
use alloc::vec::Vec;
use core::sync::atomic::{AtomicU32, Ordering};
use core::time::Duration;

use serde::Deserialize;

use fraktor_actor_kernel_domain::supervision::RestartHistory;

use crate::kernel::{
  actor::{
    actor_system::ActorSystem,
    setup::ActorSystemSetup,
    supervision::{
      ActorError, Directive, FailureCause, GuardianSupervisorStrategy, RestartLimit, RestartWindow, SupervisorStrategy,
    },
    Actor, ActorContext, Props,
  },
  message::Message,
  sync::Arc,
  tests::ChannelBoundary,
};

const STOP_ONCE_RUN: &str = "stoppedChildStopsOnlyOnceTest";

#[derive(Clone, Debug, Deserialize)]
struct Variant {
  tag: String,
  value: u64,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct World {
  max_retries: Variant,
  window: Variant,
  now: u64,
  count: u32,
  window_start: u64,
  window_started: bool,
  alive: bool,
  restarts: u32,
  stops: u32,
}

#[derive(Debug, Deserialize)]
struct Step {
  action: String,
  w: World,
}

#[derive(Debug, PartialEq, Eq)]
struct Observed {
  count: u32,
  window_start: Option<u64>,
  alive: bool,
  restarts: u32,
  stops: u32,
}

impl World {
  fn expected(&self) -> Observed {
    Observed {
      count: self.count,
      window_start: self.window_started.then_some(self.window_start),
      alive: self.alive,
      restarts: self.restarts,
      stops: self.stops,
    }
  }

  fn limit(&self) -> RestartLimit {
    match self.max_retries.tag.as_str() {
      | "Unlimited" => RestartLimit::unlimited(),
      | "Bounded" => RestartLimit::new(self.max_retries.value as u32),
      | other => panic!("unknown retries {other}"),
    }
  }

  fn window(&self) -> Option<Duration> {
    match self.window.tag.as_str() {
      | "NoWindow" => None,
      | "Within" => Some(Duration::from_secs(self.window.value)),
      | other => panic!("unknown window {other}"),
    }
  }
}

struct Replay {
  history: RestartHistory,
  limit: RestartLimit,
  window: Option<Duration>,
  now: u64,
  alive: bool,
  restarts: u32,
  stops: u32,
}

impl Replay {
  fn new(world: &World) -> Self {
    Self {
      history: RestartHistory::new(),
      limit: world.limit(),
      window: world.window(),
      now: world.now,
      alive: true,
      restarts: 0,
      stops: 0,
    }
  }

  fn apply(&mut self, action: &str) {
    if let Some(delta) = action.strip_prefix("tick(").and_then(|rest| rest.strip_suffix(')')) {
      self.now += delta.parse::<u64>().expect("a tick names its seconds");
    } else if action == "crash" {
      if self.history.request_permission(self.limit.retry_limit(), self.window, Duration::from_secs(self.now)) {
        self.restarts += 1;
      } else {
        self.alive = false;
        self.stops += 1;
      }
    } else {
      assert!(action.starts_with("initWith"), "unexpected step `{action}`");
    }
  }

  fn observe(&self) -> Observed {
    Observed {
      count: self.history.count(),
      window_start: self.history.window_start().map(|start| start.as_secs()),
      alive: self.alive,
      restarts: self.restarts,
      stops: self.stops,
    }
  }
}

/// The first step at which the history differs from the run.
type Departure = (usize, String, Observed, Observed);

fn replay(steps: &[Step]) -> Result<(), Departure> {
  replay_by(steps, |expected, observed| expected == observed)
}

/// Replays `steps`, comparing only the answers to the crashes (whether the
/// actor lives, how many restarts and stops), not the history behind them.
fn replay_answers(steps: &[Step]) -> Result<(), Departure> {
  replay_by(steps, |expected, observed| {
    (expected.alive, expected.restarts, expected.stops) == (observed.alive, observed.restarts, observed.stops)
  })
}

fn replay_by(steps: &[Step], same: impl Fn(&Observed, &Observed) -> bool) -> Result<(), Departure> {
  let mut replay = Replay::new(&steps.first().expect("a run has steps").w);
  for (index, step) in steps.iter().enumerate() {
    replay.apply(&step.action);
    let observed = replay.observe();
    if !same(&step.w.expected(), &observed) {
      return Err((index, step.action.clone(), step.w.expected(), observed));
    }
  }
  Ok(())
}

#[derive(Default)]
struct LifecycleHooks {
  restarts: AtomicU32,
  stops: AtomicU32,
}

struct FailingChild(Arc<LifecycleHooks>);

impl Actor for FailingChild {
  fn receive(&mut self, _context: &mut ActorContext<'_>, _message: Message) -> Result<(), ActorError> {
    Err(ActorError::message("crash"))
  }

  fn post_restart(&mut self, _context: &mut ActorContext<'_>, _cause: &FailureCause) -> Result<(), ActorError> {
    self.0.restarts.fetch_add(1, Ordering::Relaxed);
    Ok(())
  }

  fn post_stop(&mut self) -> Result<(), ActorError> {
    self.0.stops.fetch_add(1, Ordering::Relaxed);
    Ok(())
  }
}

#[derive(Debug, PartialEq, Eq)]
struct Lifecycle {
  alive: bool,
  restarts: u32,
  stops: u32,
}

type LifecycleDeparture = (usize, String, Lifecycle, Lifecycle);

fn replay_stop_attempts(steps: &[Step]) -> Result<(), LifecycleDeparture> {
  let initial = &steps.first().expect("a run has steps").w;
  let limit = initial.limit();
  let window = initial.window().map_or(RestartWindow::Unbounded, RestartWindow::Within);
  let setup = ActorSystemSetup::empty().with_setup(GuardianSupervisorStrategy::new(move || {
    SupervisorStrategy::one_for_one_with_window(limit, window).with_decider(|_, _| Directive::Restart)
  }));
  let mut system = ActorSystem::with_setup("RestartWindowStopOnce", Arc::new(ChannelBoundary::new()), setup);
  let hooks = Arc::new(LifecycleHooks::default());
  let child = system.actor_of(Props::new({
    let hooks = Arc::clone(&hooks);
    move || FailingChild(Arc::clone(&hooks))
  }));

  for (index, step) in steps.iter().enumerate() {
    match step.action.as_str() {
      | "initWith" if index == 0 => {},
      | "crash" => child.tell("crash", child.no_sender()),
      | "stopAgain" => system.stop(&child),
      | action => panic!("unexpected stop-once step `{action}`"),
    }
    system.run_until_idle();
    let expected = Lifecycle { alive: step.w.alive, restarts: step.w.restarts, stops: step.w.stops };
    let actual = Lifecycle {
      alive: !system.is_actor_terminated(&child),
      restarts: hooks.restarts.load(Ordering::Relaxed),
      stops: hooks.stops.load(Ordering::Relaxed),
    };
    if actual != expected {
      return Err((index, step.action.clone(), expected, actual));
    }
  }
  Ok(())
}

/// The runs of a fixture; a mutant keeps only the run it changes.
#[derive(Default, Deserialize)]
#[serde(rename_all = "camelCase", default)]
struct Traces {
  stays_dead_after_max_restarts_within_window_test: Vec<Step>,
  immortal_without_max_or_window_test: Vec<Step>,
  restarts_after_window_expires_test: Vec<Step>,
  stops_after_max_retries_without_window_test: Vec<Step>,
  window_only_defaults_to_one_retry_test: Vec<Step>,
  boundary_is_inclusive_test: Vec<Step>,
  zero_retries_stops_immediately_test: Vec<Step>,
  stopped_child_stops_only_once_test: Vec<Step>,
}

fn runs(json: &str) -> Vec<(&'static str, Vec<Step>)> {
  let traces: Traces = itf::from_str(json).expect("decode the restart window traces");
  [
    ("staysDeadAfterMaxRestartsWithinWindowTest", traces.stays_dead_after_max_restarts_within_window_test),
    ("immortalWithoutMaxOrWindowTest", traces.immortal_without_max_or_window_test),
    ("restartsAfterWindowExpiresTest", traces.restarts_after_window_expires_test),
    ("stopsAfterMaxRetriesWithoutWindowTest", traces.stops_after_max_retries_without_window_test),
    ("windowOnlyDefaultsToOneRetryTest", traces.window_only_defaults_to_one_retry_test),
    ("boundaryIsInclusiveTest", traces.boundary_is_inclusive_test),
    ("zeroRetriesStopsImmediatelyTest", traces.zero_retries_stops_immediately_test),
    (STOP_ONCE_RUN, traces.stopped_child_stops_only_once_test),
  ]
  .into_iter()
  .filter(|(_, steps)| !steps.is_empty())
  .collect()
}

#[test]
fn restart_window_replays_the_runs() {
  let runs = runs(include_str!("../../../../../fraktor-actor/tests/restart_window_traces.json"));
  assert_eq!(runs.len(), 8, "the fixture holds every positive run");
  for (run, steps) in runs {
    if run == STOP_ONCE_RUN {
      replay_stop_attempts(&steps).unwrap_or_else(|departure| panic!("{run}: {departure:?}"));
    } else if let Err(departure) = replay(&steps) {
      panic!("{run}: {departure:?}");
    }
  }
}

#[test]
fn restart_window_rejects_each_broken_mode() {
  for (mode, json) in [
    (
      "StrictWindowBoundary",
      include_str!("../../../../../fraktor-actor/tests/restart_window_strict_window_boundary_traces.json"),
    ),
    ("NoWindowReset", include_str!("../../../../../fraktor-actor/tests/restart_window_no_window_reset_traces.json")),
    (
      "WindowOnlyUnlimited",
      include_str!("../../../../../fraktor-actor/tests/restart_window_window_only_unlimited_traces.json"),
    ),
    (
      "ZeroRetriesAllowsOne",
      include_str!("../../../../../fraktor-actor/tests/restart_window_zero_retries_allows_one_traces.json"),
    ),
    (
      "ResetWithoutWindow",
      include_str!("../../../../../fraktor-actor/tests/restart_window_reset_without_window_traces.json"),
    ),
  ] {
    let runs = runs(json);
    assert_eq!(runs.len(), 1, "{mode}: the fixture holds the mode's run");
    for (run, steps) in runs {
      // Each mode changes the answer to a crash, not only the history
      // behind it: the replay compares the answers alone, to the end.
      match replay_answers(&steps) {
        | Err((_, action, _, _)) if action == "crash" => {},
        | Err(departure) => panic!("{mode} {run}: departs elsewhere: {departure:?}"),
        | Ok(()) => panic!("{mode} {run}: the history follows the broken mode"),
      }
    }
  }

  let mutant = runs(include_str!("../../../../../fraktor-actor/tests/restart_window_stop_twice_traces.json"));
  let [(run, steps)] = mutant.as_slice() else {
    panic!("stopTwice: the fixture holds one run");
  };
  assert_eq!(*run, STOP_ONCE_RUN);
  let (index, action, expected, actual) = replay_stop_attempts(steps).expect_err("the child stopped twice");
  assert_eq!((index, action.as_str()), (2, "stopAgain"));
  assert_eq!(expected, Lifecycle { alive: false, restarts: 0, stops: 2 });
  assert_eq!(actual, Lifecycle { alive: false, restarts: 0, stops: 1 });
}
