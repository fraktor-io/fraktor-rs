// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2017-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

extern crate std;

use alloc::{
  boxed::Box,
  string::{String, ToString},
  sync::{Arc, Weak},
  vec::Vec,
};
use core::{
  future::{poll_fn, ready, Future},
  pin::Pin,
  sync::atomic::{AtomicUsize, Ordering},
  task::{Context, Poll, Waker},
};

use spin::Mutex;
use std::panic::{catch_unwind, AssertUnwindSafe};

use super::PipeToSelfRequest;
use crate::context::{PipedAdaptation, PipedRun};

/// Stays pending with its waker kept outside, and holds `_held` until it is
/// dropped.
struct KeepsItsWaker {
  waker: Arc<Mutex<Option<Waker>>>,
  _held: Arc<()>,
}

impl Future for KeepsItsWaker {
  type Output = Result<u32, ()>;

  fn poll(self: Pin<&mut Self>, context: &mut Context<'_>) -> Poll<Self::Output> {
    let previous = self.waker.lock().replace(context.waker().clone());
    drop(previous);
    Poll::Pending
  }
}

type Delivered = Arc<Mutex<Vec<u32>>>;

fn piped(
  request: PipeToSelfRequest<u32>,
  delivered: &Delivered,
  runs: &Arc<Mutex<Vec<PipedRun>>>,
  keeps: bool,
  deferred: bool,
) -> Option<super::PipeHandle> {
  let (delivering, scheduling) = (Arc::clone(delivered), Arc::clone(runs));
  let schedule = move |run| scheduling.lock().push(run);
  let deliver = move |adapt: PipedAdaptation<u32>| delivering.lock().push(adapt());
  if deferred {
    request.defer(schedule, deliver, |_| keeps)
  } else {
    request.pipe(schedule, deliver, |_| keeps)
  }
}

#[test]
fn a_pending_future_nobody_keeps_is_handed_back_and_released_without_another_poll() {
  let held = Arc::new(());
  let released = Arc::downgrade(&held);
  let waker = Arc::new(Mutex::new(None));
  let (delivered, runs): (Delivered, _) = (Arc::default(), Arc::new(Mutex::new(Vec::new())));
  let request = PipeToSelfRequest::new(KeepsItsWaker { waker: Arc::clone(&waker), _held: held }, |result| {
    result.unwrap_or_default()
  });

  let unkept = piped(request, &delivered, &runs, false, false).expect("the pipe nobody keeps hands its handle back");
  unkept.release();
  assert!(released.upgrade().is_none(), "the released future was kept");
  waker.lock().take().expect("the future registered its waker").wake();
  assert!(runs.lock().is_empty() && delivered.lock().is_empty(), "a wake after the release handed a run over");
}

#[test]
fn a_ready_future_nobody_keeps_still_delivers_its_result() {
  for deferred in [false, true] {
    let (delivered, runs): (Delivered, _) = (Arc::default(), Arc::new(Mutex::new(Vec::new())));
    let request = PipeToSelfRequest::new(ready(Ok::<u32, ()>(7)), |result| result.unwrap_or_default());

    let unkept =
      piped(request, &delivered, &runs, false, deferred).expect("the pipe nobody keeps hands its handle back");
    unkept.release();
    assert_eq!(*delivered.lock(), Vec::from([7]), "deferred: {deferred}");
  }
}

#[test]
fn a_kept_deferred_pipe_hands_its_first_poll_over_instead_of_polling_here() {
  let (delivered, runs): (Delivered, _) = (Arc::default(), Arc::new(Mutex::new(Vec::new())));
  let request = PipeToSelfRequest::new(ready(Ok::<u32, ()>(7)), |result| result.unwrap_or_default());

  assert!(piped(request, &delivered, &runs, true, true).is_none());
  assert!(delivered.lock().is_empty(), "the deferred pipe polled on the caller's stack");
  let run = runs.lock().pop().expect("the first poll was not handed over");
  run.run();
  assert_eq!(*delivered.lock(), Vec::from([7]));
}

#[test]
fn a_kept_pipe_hands_no_handle_back() {
  let (delivered, runs): (Delivered, _) = (Arc::default(), Arc::new(Mutex::new(Vec::new())));
  let request = PipeToSelfRequest::new(ready(Ok::<u32, ()>(7)), |result| result.unwrap_or_default());
  assert!(piped(request, &delivered, &runs, true, false).is_none());
}

#[test]
fn a_deferred_pipe_that_panics_at_its_first_poll_hands_the_panic_to_its_actor() {
  // The code that finishes the system's poller polls a pipe nobody keeps, and
  // the poller polls a kept one: neither is the actor that piped the future.
  for keeps in [false, true] {
    let adapted: Arc<Mutex<Vec<PipedAdaptation<u32>>>> = Arc::default();
    let runs: Arc<Mutex<Vec<PipedRun>>> = Arc::default();
    let (delivering, scheduling) = (Arc::clone(&adapted), Arc::clone(&runs));
    let request =
      PipeToSelfRequest::new(poll_fn(|_| -> Poll<Result<u32, ()>> { panic!("the future panics") }), |result| {
        result.unwrap_or_default()
      });

    let unkept =
      request.defer(move |run| scheduling.lock().push(run), move |adapt| delivering.lock().push(adapt), |_| keeps);
    assert_eq!(unkept.is_none(), keeps);
    let run = runs.lock().pop();
    assert_eq!(run.is_some(), keeps);
    if let Some(run) = run {
      run.run();
    }

    let adapt = adapted.lock().pop().expect("the panic was not delivered");
    let raised = catch_unwind(AssertUnwindSafe(adapt)).expect_err("the adaptation did not raise the panic");
    assert_eq!(raised.downcast_ref::<&str>(), Some(&"the future panics"), "keeps: {keeps}");
  }
}

/// Ready at once, counting its polls, and holding `_held` until it is
/// dropped.
struct CountsItsPolls {
  polls: Arc<AtomicUsize>,
  _held: Arc<()>,
}

impl Future for CountsItsPolls {
  type Output = Result<u32, ()>;

  fn poll(self: Pin<&mut Self>, _context: &mut Context<'_>) -> Poll<Self::Output> {
    self.polls.fetch_add(1, Ordering::SeqCst);
    Poll::Ready(Ok(7))
  }
}

#[derive(Debug, PartialEq, Eq)]
struct FallbackSnapshot {
  polls: usize,
  live: usize,
  map_runs: usize,
}

/// The frames of the one run of a fixture written by
/// `python3 scripts/quint_run_fixtures.py typed_pipe_to_self_fallback`.
fn parse_fallback_frames(json: &str) -> Vec<(String, FallbackSnapshot)> {
  let line = json.lines().find(|line| line.contains(":[")).expect("the fixture holds a run");
  let (_, body) = line.split_once(":[").expect("the run's frames");
  let body = body.trim_end_matches(',').strip_suffix(']').expect("the run's frames end with ]");
  body
    .split("},{")
    .map(|entry| {
      let mut action = String::new();
      let mut snapshot = FallbackSnapshot { polls: 0, live: 0, map_runs: 0 };
      for field in entry.trim_start_matches('{').trim_end_matches('}').split(',') {
        let (key, value) = field.split_once(':').expect("key:value pair");
        match key.trim_matches('"') {
          | "action" => action = value.trim_matches('"').to_string(),
          | "polls" => snapshot.polls = value.parse().expect("polls int"),
          | "live" => snapshot.live = value.parse().expect("live int"),
          | "mapRuns" => snapshot.map_runs = value.parse().expect("mapRuns int"),
          | other => panic!("unknown field: {other}"),
        }
      }
      (action, snapshot)
    })
    .collect()
}

/// A pipe made while the system's poller is created, whose creation then
/// fails: the deferred pipe is handed to `defer` with no poller to keep it,
/// as `ActorContextAdapter::pipe_through` hands it, and its handle released.
struct FallbackHarness {
  request: Option<PipeToSelfRequest<u32>>,
  polls: Arc<AtomicUsize>,
  map_runs: Arc<AtomicUsize>,
  live: Weak<()>,
}

impl FallbackHarness {
  fn new() -> Self {
    Self { request: None, polls: Arc::default(), map_runs: Arc::default(), live: Weak::new() }
  }

  fn step(&mut self, action: &str) {
    match action {
      | "init" => {},
      | "pipeReadyWhilePollerCreating" => {
        let held = Arc::new(());
        self.live = Arc::downgrade(&held);
        let map_runs = Arc::clone(&self.map_runs);
        let future = CountsItsPolls { polls: Arc::clone(&self.polls), _held: held };
        self.request = Some(PipeToSelfRequest::new(future, move |result| {
          map_runs.fetch_add(1, Ordering::SeqCst);
          result.unwrap_or_default()
        }));
      },
      | "pollerCreationFails" => {
        let request = self.request.take().expect("no deferred pipe");
        let (delivered, runs): (Delivered, _) = (Arc::default(), Arc::new(Mutex::new(Vec::new())));
        if let Some(unkept) = piped(request, &delivered, &runs, false, true) {
          unkept.release();
        }
      },
      | other => panic!("unknown action in the fallback MBT: {other}"),
    }
  }

  fn observe(&self) -> FallbackSnapshot {
    FallbackSnapshot {
      polls: self.polls.load(Ordering::SeqCst),
      live: usize::from(self.live.upgrade().is_some()),
      map_runs: self.map_runs.load(Ordering::SeqCst),
    }
  }
}

fn replay_fallback(json: &str) -> Result<(), Box<(usize, String, FallbackSnapshot, FallbackSnapshot)>> {
  let mut harness = FallbackHarness::new();
  for (index, (action, expected)) in parse_fallback_frames(json).into_iter().enumerate() {
    harness.step(&action);
    let actual = harness.observe();
    if actual != expected {
      return Err(Box::new((index, action, expected, actual)));
    }
  }
  Ok(())
}

#[test]
fn a_deferred_pipe_no_poller_keeps_replays_its_fallback_poll() {
  if let Err(divergence) = replay_fallback(include_str!("../../tests/typed_pipe_to_self_fallback_traces.json")) {
    let (step, action, expected, actual) = *divergence;
    panic!("run diverged at step {step} ({action}): expected {expected:?}, got {actual:?}");
  }
}

#[test]
fn a_deferred_pipe_no_poller_keeps_rejects_skipping_its_fallback_poll() {
  let json = include_str!("../../tests/typed_pipe_to_self_fallback_skips_fallback_poll_traces.json");
  let (step, action, expected, actual) = *replay_fallback(json).unwrap_err();
  assert_eq!((step, action.as_str()), (2, "pollerCreationFails"));
  assert_eq!(expected, FallbackSnapshot { polls: 0, live: 0, map_runs: 0 });
  assert_eq!(actual, FallbackSnapshot { polls: 1, live: 0, map_runs: 1 });
}
