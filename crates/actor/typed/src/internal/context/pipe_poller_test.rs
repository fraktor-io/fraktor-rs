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
  format,
  string::{String, ToString},
  sync::{Arc, Weak},
  vec::Vec,
};
use core::{
  any::Any,
  future::Future,
  mem::take,
  pin::Pin,
  sync::atomic::{AtomicBool, AtomicUsize, Ordering},
  task::{Context, Poll, Waker},
};

use fraktor_actor_typed_domain::context::PipePollState;
use spin::Mutex;
use std::panic::{catch_unwind, AssertUnwindSafe};

use super::PipePoller;
use crate::context::PipedRun;

/// The source of a piped future, which the test completes, wakes or
/// abandons. The future reads it under `lock`, as a source that keeps its
/// state behind a lock does.
#[derive(Default)]
struct Source {
  polls: AtomicUsize,
  sent: AtomicUsize,
  ready: AtomicBool,
  wake_while_polled: AtomicBool,
  wake_on_drop: AtomicBool,
  lock: Mutex<()>,
  waker: Mutex<Option<Waker>>,
  on_poll: Mutex<Option<Box<dyn FnOnce() + Send>>>,
}

impl Source {
  fn take_waker(&self) -> Option<Waker> {
    self.waker.lock().take()
  }

  fn complete(&self) {
    self.ready.store(true, Ordering::SeqCst);
    self.wake();
  }

  fn wake(&self) {
    if let Some(waker) = self.take_waker() {
      waker.wake();
    }
  }

  fn polls(&self) -> usize {
    self.polls.load(Ordering::SeqCst)
  }

  fn sent(&self) -> usize {
    self.sent.load(Ordering::SeqCst)
  }
}

/// A piped future that counts its polls and "sends" once it is ready.
struct Piped {
  source: Arc<Source>,
  _held: Arc<()>,
}

impl Future for Piped {
  type Output = ();

  fn poll(self: Pin<&mut Self>, context: &mut Context<'_>) -> Poll<()> {
    let source = &self.source;
    let guard = source.lock.lock();
    source.polls.fetch_add(1, Ordering::SeqCst);
    drop(guard);
    let on_poll = source.on_poll.lock().take();
    if let Some(on_poll) = on_poll {
      on_poll();
    }
    if source.wake_while_polled.swap(false, Ordering::SeqCst) {
      context.waker().wake_by_ref();
      return Poll::Pending;
    }
    if source.ready.load(Ordering::SeqCst) {
      source.sent.fetch_add(1, Ordering::SeqCst);
      return Poll::Ready(());
    }
    let previous = source.waker.lock().replace(context.waker().clone());
    drop(previous);
    Poll::Pending
  }
}

impl Drop for Piped {
  fn drop(&mut self) {
    if self.source.wake_on_drop.load(Ordering::SeqCst) {
      self.source.wake();
    }
  }
}

/// The runs the poller handed over, which the test runs on later turns, and
/// whether each was handed over while the hand-off was marked.
#[derive(Default)]
struct Turns {
  runs: Mutex<Vec<PipedRun>>,
  marked: AtomicUsize,
}

impl Turns {
  fn scheduled(&self) -> usize {
    self.runs.lock().len()
  }

  fn run_next(&self) {
    let run = self.runs.lock().remove(0);
    run.run();
  }
}

fn pipe(source: &Arc<Source>, turns: &Arc<Turns>) -> Weak<()> {
  start(source, turns).0
}

/// Pipes the future of `source` as [`pipe`] does, and returns the poller as
/// well.
fn start(source: &Arc<Source>, turns: &Arc<Turns>) -> (Weak<()>, Arc<PipePoller>) {
  let held = Arc::new(());
  let weak = Arc::downgrade(&held);
  let handed = Arc::clone(turns);
  let poller = PipePoller::new(
    Box::pin(Piped { source: Arc::clone(source), _held: held }),
    Box::new(move |run: PipedRun| {
      if run.is_handing_over() {
        handed.marked.fetch_add(1, Ordering::SeqCst);
      }
      handed.runs.lock().push(run);
    }),
  );
  poller.run();
  (weak, poller)
}

#[test]
fn a_ready_future_is_polled_once_where_it_is_piped_and_released() {
  let (source, turns) = (Arc::new(Source::default()), Arc::new(Turns::default()));
  source.ready.store(true, Ordering::SeqCst);
  let held = pipe(&source, &turns);
  assert_eq!((source.polls(), source.sent(), turns.scheduled()), (1, 1, 0));
  assert!(held.upgrade().is_none(), "the poller dropped the future it sent");
}

#[test]
fn a_wake_hands_a_run_over_instead_of_polling() {
  let (source, turns) = (Arc::new(Source::default()), Arc::new(Turns::default()));
  let held = pipe(&source, &turns);
  assert!(held.upgrade().is_some(), "the poller keeps the pending future");
  source.complete();
  assert_eq!((source.polls(), source.sent(), turns.scheduled()), (1, 0, 1), "the wake polled the future");
  assert_eq!(turns.marked.load(Ordering::SeqCst), 1, "the hand-off was not marked");
  turns.run_next();
  assert_eq!((source.polls(), source.sent(), turns.scheduled()), (2, 1, 0));
  assert!(held.upgrade().is_none(), "the poller dropped the future it sent");
}

#[test]
fn a_source_that_wakes_while_holding_the_lock_the_future_reads_returns() {
  let (source, turns) = (Arc::new(Source::default()), Arc::new(Turns::default()));
  let _held = pipe(&source, &turns);
  source.ready.store(true, Ordering::SeqCst);
  let guard = source.lock.lock();
  source.wake();
  drop(guard);
  turns.run_next();
  assert_eq!((source.polls(), source.sent()), (2, 1));
}

#[test]
fn wakes_before_the_run_hand_one_run_over() {
  let (source, turns) = (Arc::new(Source::default()), Arc::new(Turns::default()));
  let _held = pipe(&source, &turns);
  let waker = source.take_waker().expect("the pending future registered its waker");
  waker.wake_by_ref();
  waker.wake_by_ref();
  assert_eq!(turns.scheduled(), 1, "a second wake handed a second run over");
  turns.run_next();
  assert_eq!((source.polls(), source.sent()), (2, 0));
}

#[test]
fn a_wake_during_a_poll_hands_another_run_over_instead_of_polling_again() {
  let (source, turns) = (Arc::new(Source::default()), Arc::new(Turns::default()));
  let _held = pipe(&source, &turns);
  source.wake_while_polled.store(true, Ordering::SeqCst);
  source.complete();
  turns.run_next();
  assert_eq!((source.polls(), source.sent(), turns.scheduled()), (2, 0, 1), "the run polled twice");
  turns.run_next();
  assert_eq!((source.polls(), source.sent(), turns.scheduled()), (3, 1, 0));
}

#[test]
fn a_source_that_drops_the_waker_releases_the_future_without_sending() {
  let (source, turns) = (Arc::new(Source::default()), Arc::new(Turns::default()));
  let held = pipe(&source, &turns);
  drop(source.take_waker());
  assert!(held.upgrade().is_none(), "the poller and its future were dropped with the last waker");
  assert_eq!((source.polls(), source.sent(), turns.scheduled()), (1, 0, 0));
}

#[test]
fn a_run_dropped_without_running_releases_the_future() {
  let (source, turns) = (Arc::new(Source::default()), Arc::new(Turns::default()));
  let held = pipe(&source, &turns);
  source.complete();
  drop(turns.runs.lock().remove(0));
  assert!(held.upgrade().is_none(), "the dropped run kept the poller and its future");
  assert_eq!(source.sent(), 0);
}

#[test]
fn a_future_that_wakes_its_poller_when_dropped_is_not_polled_again() {
  let (source, turns) = (Arc::new(Source::default()), Arc::new(Turns::default()));
  source.wake_on_drop.store(true, Ordering::SeqCst);
  let held = pipe(&source, &turns);
  let parked = source.take_waker().expect("the pending future registered its waker");
  let previous = source.waker.lock().replace(parked.clone());
  drop(previous);
  source.ready.store(true, Ordering::SeqCst);
  parked.wake();
  turns.run_next();
  assert_eq!((source.polls(), source.sent(), turns.scheduled()), (2, 1, 0));
  assert!(held.upgrade().is_none(), "the poller dropped the future it sent");
}

#[test]
fn a_run_dropped_without_running_releases_the_future_while_a_waker_is_kept() {
  let (source, turns) = (Arc::new(Source::default()), Arc::new(Turns::default()));
  let held = pipe(&source, &turns);
  let kept = source.take_waker().expect("the pending future registered its waker");
  kept.wake_by_ref();
  drop(turns.runs.lock().remove(0));
  assert!(held.upgrade().is_none(), "the dropped run left the future to the waker the source kept");
  kept.wake_by_ref();
  assert_eq!((source.polls(), source.sent(), turns.scheduled()), (1, 0, 0), "a wake after the dropped run polled");
  drop(kept);
}

#[test]
fn a_stop_releases_a_pending_future_whose_source_keeps_its_waker_and_a_later_wake_hands_nothing_over() {
  let (source, turns) = (Arc::new(Source::default()), Arc::new(Turns::default()));
  let (held, poller) = start(&source, &turns);
  let kept = source.take_waker().expect("the pending future registered its waker");
  poller.stop();
  assert!(held.upgrade().is_none(), "the stop left the future to the waker the source kept");
  kept.wake_by_ref();
  assert_eq!((source.polls(), source.sent(), turns.scheduled()), (1, 0, 0), "a wake after the stop handed a run over");
}

#[test]
fn a_stop_releases_the_future_of_a_run_handed_over_and_the_run_does_not_poll() {
  let (source, turns) = (Arc::new(Source::default()), Arc::new(Turns::default()));
  let (held, poller) = start(&source, &turns);
  source.complete();
  poller.stop();
  assert!(held.upgrade().is_none(), "the stop left the future to the run handed over");
  turns.run_next();
  assert_eq!((source.polls(), source.sent(), turns.scheduled()), (1, 0, 0));
}

#[test]
fn a_stop_during_a_poll_leaves_the_future_to_the_run_which_releases_it_when_the_poll_ends() {
  let (source, turns) = (Arc::new(Source::default()), Arc::new(Turns::default()));
  let (held, poller) = start(&source, &turns);
  let stopped = Arc::clone(&poller);
  let released_before_the_poll_ended = Arc::new(AtomicBool::new(false));
  let observed = Arc::clone(&released_before_the_poll_ended);
  let watched = held.clone();
  *source.on_poll.lock() = Some(Box::new(move || {
    stopped.stop();
    observed.store(watched.upgrade().is_none(), Ordering::SeqCst);
  }));
  source.wake();
  turns.run_next();
  assert!(!released_before_the_poll_ended.load(Ordering::SeqCst), "the stop released the future being polled");
  assert!(held.upgrade().is_none(), "the run left the future after the poll ended");
  assert_eq!((source.polls(), source.sent(), turns.scheduled()), (2, 0, 0));
}

#[test]
fn a_hand_over_whose_schedule_panics_leaves_no_hand_over_marked() {
  let source = Arc::new(Source::default());
  let panics = Arc::new(AtomicBool::new(true));
  let panicking = Arc::clone(&panics);
  let held = Arc::new(());
  let poller = PipePoller::new(
    Box::pin(Piped { source: Arc::clone(&source), _held: held }),
    Box::new(move |run: PipedRun| {
      if panicking.swap(false, Ordering::SeqCst) {
        drop(run);
        panic!("the schedule panics once");
      }
      drop(run);
    }),
  );
  poller.run();
  let kept = source.take_waker().expect("the pending future registered its waker");
  let unwound = catch_unwind(AssertUnwindSafe(|| kept.wake_by_ref()));
  assert!(unwound.is_err(), "the schedule did not panic");
  assert!(!poller.is_handing_over(), "a panicking schedule left the hand-over marked");
}

#[test]
fn a_poll_that_panics_leaves_the_poller_done() {
  let (source, turns) = (Arc::new(Source::default()), Arc::new(Turns::default()));
  let (held, poller) = start(&source, &turns);
  *source.on_poll.lock() = Some(Box::new(|| panic!("the future panics when polled")));
  source.wake();
  let run = turns.runs.lock().remove(0);
  let unwound = catch_unwind(AssertUnwindSafe(|| run.run()));
  assert!(unwound.is_err(), "the poll did not panic");
  assert!(held.upgrade().is_none(), "the panicking poll left the future");
  assert_eq!(*poller.state.lock(), PipePollState::Done, "a panicking poll left the poller polling");
}

// The 1:1 replay of `specs/pipe_poller.qnt` from `tests/pipe_poller_traces.json`
// (written by scripts/quint_run_fixtures.py). Each action is one call of the
// poller's API; after each the test compares the poller's `PipePollState`,
// the runs handed over and not yet run or dropped, the polls, whether the
// future was released, and the results it sent. The negative control
// replays each broken poller of the spec, which the poller must reject at
// the step where it changes what the poller shows.

/// What the replayed future does when it is polled.
#[derive(Clone, Copy)]
enum During {
  Pending,
  Wake,
  Ready,
  Stop,
}

struct Replayed {
  polls: AtomicUsize,
  sent: AtomicUsize,
  during: Mutex<During>,
  waker: Mutex<Option<Waker>>,
  poller: Mutex<Option<Weak<PipePoller>>>,
}

struct ReplayedFuture {
  replayed: Arc<Replayed>,
  _held: Arc<()>,
}

impl Future for ReplayedFuture {
  type Output = ();

  fn poll(self: Pin<&mut Self>, context: &mut Context<'_>) -> Poll<()> {
    let replayed = &self.replayed;
    replayed.polls.fetch_add(1, Ordering::SeqCst);
    *replayed.waker.lock() = Some(context.waker().clone());
    let during = *replayed.during.lock();
    match during {
      | During::Pending => Poll::Pending,
      | During::Wake => {
        context.waker().wake_by_ref();
        Poll::Pending
      },
      | During::Ready => {
        replayed.sent.fetch_add(1, Ordering::SeqCst);
        Poll::Ready(())
      },
      | During::Stop => {
        let poller = replayed.poller.lock().as_ref().and_then(Weak::upgrade);
        poller.expect("the poller outlives its poll").stop();
        Poll::Pending
      },
    }
  }
}

#[derive(Debug, PartialEq, Eq)]
struct PollerView {
  st: String,
  runs: usize,
  polls: usize,
  released: bool,
  sent: usize,
}

struct PollerFrame {
  action: String,
  view: PollerView,
}

fn parse_poller_traces(json: &str) -> Vec<(String, Vec<PollerFrame>)> {
  let mut traces = Vec::new();
  for line in json.lines() {
    let trimmed = line.trim().trim_end_matches(',');
    let Some((name_part, frames_part)) = trimmed.split_once(":[") else {
      continue;
    };
    let body = frames_part.strip_suffix(']').expect("a trace line ends with ]");
    let frames = body.split("},{").map(parse_poller_frame).collect();
    traces.push((name_part.trim_matches('"').to_string(), frames));
  }
  traces
}

fn parse_poller_frame(entry: &str) -> PollerFrame {
  let clean = entry.trim_start_matches('{').trim_end_matches('}');
  let mut frame = PollerFrame {
    action: String::new(),
    view: PollerView { st: String::new(), runs: 0, polls: 0, released: false, sent: 0 },
  };
  for field in clean.split(',') {
    let (key, value) = field.split_once(':').expect("a key:value pair");
    match key.trim_matches('"') {
      | "action" => frame.action = value.trim_matches('"').to_string(),
      | "st" => frame.view.st = value.trim_matches('"').to_string(),
      | "runs" => frame.view.runs = value.parse().expect("runs is an integer"),
      | "polls" => frame.view.polls = value.parse().expect("polls is an integer"),
      | "released" => frame.view.released = value == "true",
      | "sent" => frame.view.sent = value.parse().expect("sent is an integer"),
      | other => panic!("unknown field {other}"),
    }
  }
  frame
}

struct PollerReplay {
  replayed: Arc<Replayed>,
  held: Weak<()>,
  poller: Arc<PipePoller>,
  runs: Arc<Mutex<Vec<PipedRun>>>,
}

impl PollerReplay {
  fn new() -> Self {
    let replayed = Arc::new(Replayed {
      polls: AtomicUsize::new(0),
      sent: AtomicUsize::new(0),
      during: Mutex::new(During::Pending),
      waker: Mutex::new(None),
      poller: Mutex::new(None),
    });
    let held = Arc::new(());
    let runs: Arc<Mutex<Vec<PipedRun>>> = Arc::new(Mutex::new(Vec::new()));
    let handed = Arc::clone(&runs);
    let poller = PipePoller::new(
      Box::pin(ReplayedFuture { replayed: Arc::clone(&replayed), _held: Arc::clone(&held) }),
      Box::new(move |run: PipedRun| handed.lock().push(run)),
    );
    *replayed.poller.lock() = Some(Arc::downgrade(&poller));
    runs.lock().push(PipedRun::new(Arc::clone(&poller)));
    Self { replayed, held: Arc::downgrade(&held), poller, runs }
  }

  fn run(&self, during: During) -> Result<(), String> {
    *self.replayed.during.lock() = during;
    let run = {
      let mut runs = self.runs.lock();
      if runs.is_empty() {
        return Err(String::from("no run is outstanding"));
      }
      runs.remove(0)
    };
    run.run();
    Ok(())
  }

  fn step(&self, action: &str) -> Result<(), String> {
    match action {
      | "init" => Ok(()),
      | "runPending" => self.run(During::Pending),
      | "runWokenDuringPoll" => self.run(During::Wake),
      | "runReady" => self.run(During::Ready),
      | "runStoppedDuringPoll" => self.run(During::Stop),
      | "wake" => {
        let waker = self.replayed.waker.lock().clone().expect("a poll registered the waker");
        waker.wake_by_ref();
        Ok(())
      },
      | "stop" => {
        self.poller.stop();
        Ok(())
      },
      | "dropRun" => {
        let run = self.runs.lock().pop().ok_or_else(|| String::from("no run is outstanding"))?;
        drop(run);
        Ok(())
      },
      | other => Err(format!("unknown action {other}")),
    }
  }

  fn view(&self) -> PollerView {
    PollerView {
      st: format!("{:?}", *self.poller.state.lock()),
      runs: self.runs.lock().len(),
      polls: self.replayed.polls.load(Ordering::SeqCst),
      released: self.held.upgrade().is_none(),
      sent: self.replayed.sent.load(Ordering::SeqCst),
    }
  }
}

impl Drop for PollerReplay {
  fn drop(&mut self) {
    let runs = take(&mut *self.runs.lock());
    drop(runs);
  }
}

/// Where a replay departs from the poller: the run, the step, its action,
/// why (the view differs, the step failed, or the poller panicked with its
/// message), what the run expects, and what the poller shows.
type PollerDeparture = (String, usize, String, String, PollerView, PollerView);

fn replay_poller(json: &str) -> Result<(), Box<PollerDeparture>> {
  let traces = parse_poller_traces(json);
  assert!(!traces.is_empty(), "the fixture holds a run");
  for (name, frames) in traces {
    let replay = PollerReplay::new();
    for (index, frame) in frames.into_iter().enumerate() {
      let stepped = catch_unwind(AssertUnwindSafe(|| replay.step(&frame.action)));
      let actual = replay.view();
      let reason = match stepped {
        | Ok(Ok(())) if actual == frame.view => continue,
        | Ok(Ok(())) => String::from("view"),
        | Ok(Err(error)) => error,
        | Err(panic) => panic_message(&*panic),
      };
      return Err(Box::new((name, index, frame.action, reason, frame.view, actual)));
    }
  }
  Ok(())
}

fn panic_message(panic: &(dyn Any + Send)) -> String {
  match (panic.downcast_ref::<&str>(), panic.downcast_ref::<String>()) {
    | (Some(message), _) => format!("panicked: {message}"),
    | (_, Some(message)) => format!("panicked: {message}"),
    | (None, None) => String::from("panicked"),
  }
}

fn view(st: &str, runs: usize, polls: usize, released: bool, sent: usize) -> PollerView {
  PollerView { st: String::from(st), runs, polls, released, sent }
}

#[test]
fn pipe_poller_replays_the_runs() {
  if let Err(departure) = replay_poller(include_str!("../../../tests/pipe_poller_traces.json")) {
    let (run, step, action, reason, expected, actual) = *departure;
    panic!("{run} departs at step {step} ({action}, {reason}): expected {expected:?}, the poller shows {actual:?}");
  }
}

#[test]
fn pipe_poller_rejects_each_broken_poller() {
  let expected = [
    // A second wake before the run hands a second run over.
    (
      include_str!("../../../tests/pipe_poller_BugWakeHandsOverTwice_traces.json"),
      "wakeHandsOverOneRunTest",
      3,
      "wake",
      view("Scheduled", 2, 1, false, 0),
      view("Scheduled", 1, 1, false, 0),
    ),
    // The wake during the poll is lost, so the poller waits instead of
    // handing another run over.
    (
      include_str!("../../../tests/pipe_poller_BugLoseWakeDuringPoll_traces.json"),
      "wakeDuringPollHandsOverAnotherRunTest",
      1,
      "runWokenDuringPoll",
      view("Idle", 0, 1, false, 0),
      view("Scheduled", 1, 1, false, 0),
    ),
    // The stop of an idle poller keeps the future.
    (
      include_str!("../../../tests/pipe_poller_BugStopKeepsIdleFuture_traces.json"),
      "stopReleasesAnIdleFutureTest",
      2,
      "stop",
      view("Done", 0, 1, false, 0),
      view("Done", 0, 1, true, 0),
    ),
    // The run handed over before the stop polls the done poller.
    (
      include_str!("../../../tests/pipe_poller_BugDoneRunPolls_traces.json"),
      "stopBeforeTheRunReleasesTheFutureTest",
      4,
      "runPending",
      view("Idle", 0, 2, true, 0),
      view("Done", 0, 1, true, 0),
    ),
  ];
  for (json, run, step, action, wanted, shown) in expected {
    let departure = replay_poller(json).expect_err("the poller rejects the broken run");
    assert_eq!(
      *departure,
      (String::from(run), step, String::from(action), String::from("view"), wanted, shown),
      "{run}"
    );
  }
}
