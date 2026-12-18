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

use alloc::{
  boxed::Box,
  string::{String, ToString},
  sync::{Arc, Weak},
  vec::Vec,
};
use core::{
  future::Future,
  pin::Pin,
  task::{Context, Poll},
};

use super::ParkedRun;
use crate::{context::PipedRun, internal::context::PipePoller};

/// Stays pending and holds `_held` until it is dropped.
struct Pending {
  _held: Arc<()>,
}

impl Future for Pending {
  type Output = ();

  fn poll(self: Pin<&mut Self>, _context: &mut Context<'_>) -> Poll<()> {
    Poll::Pending
  }
}

#[test]
fn a_run_handed_over_after_the_close_is_refused_so_nothing_keeps_the_poller() {
  let held = Arc::new(());
  let released = Arc::downgrade(&held);
  let poller = PipePoller::new(Box::pin(Pending { _held: held }), Box::new(drop));
  let parked = ParkedRun::new();
  let parked_before = parked.close();
  assert!(parked_before.is_none());

  let refused = parked.park(PipedRun::new(Arc::clone(&poller)));
  assert!(refused.is_some(), "a run handed over after the close was parked");
  drop(refused);
  let watched = Arc::downgrade(&poller);
  drop(poller);
  assert!(watched.upgrade().is_none(), "a run parked after the close kept the poller");
  assert!(released.upgrade().is_none(), "the poller kept the future");
}

#[test]
fn a_run_parked_before_the_close_is_handed_back_by_it() {
  let poller = PipePoller::new(Box::pin(Pending { _held: Arc::new(()) }), Box::new(drop));
  let parked = ParkedRun::new();
  assert!(parked.park(PipedRun::new(Arc::clone(&poller))).is_none());
  assert!(parked.close().is_some(), "the close did not hand the parked run back");
}

#[derive(Debug, PartialEq, Eq)]
struct ParkedSnapshot {
  live: usize,
  parked_closed: bool,
  parked_runs: usize,
}

struct ParkedFrame {
  action: String,
  live: usize,
  parked_closed: bool,
  parked_runs: usize,
}

fn parse_parked_traces(json: &str) -> Vec<(String, Vec<ParkedFrame>)> {
  let mut traces = Vec::new();
  for line in json.lines() {
    let trimmed = line.trim().trim_end_matches(',');
    let Some((name_part, frames_part)) = trimmed.split_once(":[") else {
      continue;
    };
    let name = name_part.trim_matches('"').to_string();
    let body = frames_part.strip_suffix(']').expect("trace line ends with ]");
    let mut frames = Vec::new();
    for entry in body.split("},{") {
      let clean = entry.trim_start_matches('{').trim_end_matches('}');
      let mut action = String::new();
      let mut live = 0;
      let mut parked_closed = false;
      let mut parked_runs = 0;
      for field in clean.split(',') {
        let (key, value) = field.split_once(':').expect("key:value pair");
        match key.trim_matches('"') {
          | "action" => action = value.trim_matches('"').to_string(),
          | "live" => live = value.parse().expect("live int"),
          | "parkedClosed" => parked_closed = value == "true",
          | "parkedRuns" => parked_runs = value.parse().expect("parkedRuns int"),
          | other => panic!("unknown field: {other}"),
        }
      }
      frames.push(ParkedFrame { action, live, parked_closed, parked_runs });
    }
    traces.push((name, frames));
  }
  traces
}

struct ParkedHarness {
  poller: Option<Arc<PipePoller>>,
  live_watch: Option<Weak<()>>,
  poller_gone: bool,
  parked: ParkedRun,
}

impl ParkedHarness {
  fn new() -> Self {
    Self { poller: None, live_watch: None, poller_gone: false, parked: ParkedRun::new() }
  }

  fn step(&mut self, action: &str) {
    match action {
      | "init" => {},
      | "pipePending" => {
        let held = Arc::new(());
        self.live_watch = Some(Arc::downgrade(&held));
        let poller = PipePoller::new(Box::pin(Pending { _held: held }), Box::new(drop));
        poller.run();
        if self.poller_gone {
          poller.stop();
          self.parked = ParkedRun::new();
        }
        self.poller = Some(poller);
      },
      | "stopSystem" => {
        self.poller_gone = true;
        if let Some(poller) = self.poller.as_ref() {
          poller.stop();
        }
      },
      | "parkDelayedRun" => {
        let poller = self.poller.as_ref().expect("unkept pipe created a poller");
        let refused = self.parked.park(PipedRun::new(Arc::clone(poller)));
        drop(refused);
      },
      | "closeParkedRun" => {
        let run = self.parked.close();
        drop(run);
      },
      | other => panic!("unknown action in parked_run MBT: {other}"),
    }
  }

  fn observe(&self) -> ParkedSnapshot {
    let slot = self.parked.slot.lock();
    ParkedSnapshot {
      live: usize::from(self.live_watch.as_ref().is_some_and(|w| w.upgrade().is_some())),
      parked_closed: slot.closed,
      parked_runs: usize::from(slot.run.is_some()),
    }
  }
}

type ParkedDivergence = Box<(String, usize, String, ParkedSnapshot, ParkedSnapshot)>;

fn replay_parked(json: &str) -> Result<(), ParkedDivergence> {
  let traces = parse_parked_traces(json);
  assert!(!traces.is_empty(), "fixture must contain at least one trace");
  for (name, frames) in traces {
    let mut harness = ParkedHarness::new();
    for (index, frame) in frames.into_iter().enumerate() {
      harness.step(&frame.action);
      let actual = harness.observe();
      let expected =
        ParkedSnapshot { live: frame.live, parked_closed: frame.parked_closed, parked_runs: frame.parked_runs };
      if actual != expected {
        return Err(Box::new((name, index, frame.action, expected, actual)));
      }
    }
  }
  Ok(())
}

#[test]
fn parked_run_replays_the_close_and_park_orderings() {
  let json = include_str!("../../../../tests/typed_pipe_to_self_parked_run_traces.json");
  if let Err(divergence) = replay_parked(json) {
    let (run, step, action, expected, actual) = *divergence;
    panic!("run {run} diverged at step {step} ({action}): expected {expected:?}, got {actual:?}");
  }
}

#[test]
fn parked_run_rejects_parking_a_delayed_run_after_close() {
  let json = include_str!("../../../../tests/typed_pipe_to_self_parked_run_parks_run_after_close_traces.json");
  let divergence = replay_parked(json).expect_err("parks_run_after_close mutant must diverge from ParkedRun");
  assert_eq!(divergence.2, "parkDelayedRun");
  assert_eq!((divergence.3.parked_runs, divergence.4.parked_runs), (1, 0));
}
