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

//! Replays `event_sink_replacement_contract.qnt` on a real `ActorSystem`.

// #868: replays `../kernel/specs/interface/event_sink_replacement_contract.qnt` traces (written by
// scripts/quint_run_fixtures.py). The test installs sink 1, then sink 2, on
// one system. The drop of sink 1, which the second install replaces, reads
// the system's sink back through `ActorSystem::event_sink`. Each state of the
// trace is what had happened by then, so each is a prefix of what the replay
// records.

use fraktor_testkit::test_kit_extension::TestTimeFactor;
use std::{
  any::Any,
  sync::{
    mpsc::{self, RecvTimeoutError},
    Arc, Mutex, Weak,
  },
  thread,
  time::Duration,
};

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_kernel::kernel::actor::actor_system::ActorSystem;
use fraktor_actor_kernel::kernel::actor::logging::{EventSink, LogEvent};
use serde::Deserialize;

type Log = Arc<Mutex<Vec<String>>>;

fn record(log: &Log, entry: String) {
  log.lock().unwrap().push(entry);
}

#[derive(Deserialize)]
struct State {
  log: Vec<String>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Traces {
  replace_a_reentering_sink_test: Vec<State>,
}

fn states(fixture: &str) -> Vec<State> {
  itf::from_str::<Traces>(fixture).expect("decode the event sink replacement traces").replace_a_reentering_sink_test
}

/// A sink that records its drop and, when it holds the system, reads the
/// system's sink from its `Drop`.
struct Sink {
  id: u8,
  reads_on_drop: Option<Weak<ActorSystem>>,
  log: Log,
}

impl EventSink for Sink {
  fn publish(&self, _event: &dyn LogEvent) {}

  fn as_any(&self) -> &(dyn Any + Send + Sync) {
    self
  }
}

impl Drop for Sink {
  fn drop(&mut self) {
    record(&self.log, format!("drop:{}", self.id));
    if let Some(system) = self.reads_on_drop.as_ref().and_then(Weak::upgrade) {
      let read = match system.event_sink() {
        | Some(sink) => {
          sink.as_any().downcast_ref::<Sink>().expect("the replay installs only its own sinks").id.to_string()
        },
        | None => "none".to_string(),
      };
      record(&self.log, format!("reads:{read}"));
    }
  }
}

/// Installs sink 1 and then sink 2 on one system, and returns what the
/// observer saw by the time the second install returned. A drop that waits
/// on the lock it is dropped under never returns, so the installs run on
/// their own thread and the wait for them is bounded.
fn observe() -> Vec<String> {
  let (done, finished) = mpsc::channel();
  thread::spawn(move || {
    let log = Log::default();
    let system = Arc::new(ActorSystem::new("EventSinkReplacementReplay", Arc::new(ChannelBoundary::new())));
    for id in 1..=2 {
      record(&log, format!("install:{id}"));
      let reads_on_drop = (id == 1).then(|| Arc::downgrade(&system));
      system.set_event_sink(Arc::new(Sink { id, reads_on_drop, log: log.clone() }));
      record(&log, "return".to_string());
    }
    let seen = log.lock().unwrap().clone();
    done.send(seen).expect("the test waits for the installs");
  });
  match finished.recv_timeout(TestTimeFactor::from_env().dilated(Duration::from_secs(10))) {
    | Ok(seen) => seen,
    | Err(RecvTimeoutError::Timeout) => {
      panic!("set_event_sink did not return: the replaced sink's drop waited on the lock it was dropped under")
    },
    | Err(RecvTimeoutError::Disconnected) => panic!("the thread that installs the sinks panicked"),
  }
}

/// How what the observer saw differs from the run's states, or `None`. Each
/// state is what had happened by then, so each is a prefix of `seen`, and the
/// last is all of it.
fn difference(seen: &[String], states: &[State]) -> Result<(), String> {
  for state in states {
    if !seen.starts_with(&state.log) {
      return Err(format!("the trace state {:?} is not what happened first: {seen:?}", state.log));
    }
  }
  let last = &states.last().expect("the run has states").log;
  if seen != last.as_slice() {
    return Err(format!("the run ends at {last:?}, the system at {seen:?}"));
  }
  Ok(())
}

#[test]
fn event_sink_replacement_replay() {
  let seen = observe();
  if let Err(difference) = difference(&seen, &states(include_str!("event_sink_replacement_traces.json"))) {
    panic!("{difference}");
  }
}

// Negative control: the mutant, written by scripts/quint_run_fixtures.py,
// drops the replaced sink with the slot's lock held, as before #868, and what
// the real system does is not its run.
#[test]
fn event_sink_replacement_replay_rejects_the_drops_under_the_lock_mutant() {
  let seen = observe();
  let difference =
    difference(&seen, &states(include_str!("event_sink_replacement_drops_under_the_lock_traces.json"))).err();
  assert!(difference.as_deref().is_some_and(|text| text.starts_with("the trace state")), "{difference:?}");
}
