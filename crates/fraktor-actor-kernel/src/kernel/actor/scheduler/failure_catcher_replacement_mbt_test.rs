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

//! #1433: replays `crates/fraktor-actor/specs/failure_catcher_replacement.qnt`
//! traces (written by scripts/quint_run_fixtures.py). The test installs
//! catcher 1, then catcher 2, on one scheduler. The drop of catcher 1, which
//! the second install replaces, reads the scheduler's catcher back. Each state
//! of the trace is what had happened by then, so each is a prefix of what the
//! replay records.

use crate::kernel::tests::dilated;
use alloc::{
  format,
  string::{String, ToString},
  vec::Vec,
};
use core::time::Duration;
use std::sync::mpsc::{self, RecvTimeoutError};

use serde::Deserialize;
use spin::Mutex;

use super::{super::SchedulerInner, ManualClock};
use crate::kernel::actor::actor_system::configuration::SchedulerSettings;
use crate::kernel::actor::scheduler::LightArrayRevolverScheduler;
use crate::kernel::sync::Arc;
use crate::kernel::sync::Weak;
use fraktor_actor_port::{
  supervision::{FailureCatcher, RunOutcome},
  Clock,
};

use std::thread;
type Log = Arc<Mutex<Vec<String>>>;

/// The address of each installed catcher with its id, so that a read names the
/// catcher it got without holding it.
type Ids = Arc<Mutex<Vec<(usize, u8)>>>;

fn address(catcher: &Arc<dyn FailureCatcher>) -> usize {
  Arc::as_ptr(catcher).cast::<()>() as usize
}

#[derive(Deserialize)]
struct State {
  log: Vec<String>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Traces {
  replace_a_reentering_catcher_test: Vec<State>,
}

fn states(fixture: &str) -> Vec<State> {
  itf::from_str::<Traces>(fixture)
    .expect("decode the failure catcher replacement traces")
    .replace_a_reentering_catcher_test
}

/// A catcher that records its drop and, when it holds the scheduler, reads
/// the scheduler's catcher from its `Drop`.
struct Catcher {
  id: u8,
  reads_on_drop: Option<Weak<SchedulerInner>>,
  log: Log,
  ids: Ids,
}

impl FailureCatcher for Catcher {
  fn run(&self, body: &mut dyn FnMut()) -> RunOutcome {
    body();
    RunOutcome::Completed
  }
}

impl Drop for Catcher {
  fn drop(&mut self) {
    self.log.lock().push(format!("drop:{}", self.id));
    if let Some(inner) = self.reads_on_drop.as_ref().and_then(Weak::upgrade) {
      let read = match inner.failure_catcher() {
        | Some(catcher) => {
          let at = address(&catcher);
          let id = self.ids.lock().iter().find(|(address, _)| *address == at).map(|(_, id)| *id);
          id.expect("the replay installs only its own catchers").to_string()
        },
        | None => "none".to_string(),
      };
      self.log.lock().push(format!("reads:{read}"));
    }
  }
}

/// Installs catcher 1 and then catcher 2 on one scheduler, and returns what
/// the observer saw by the time the second install returned. A drop that
/// waits on the lock it is dropped under never returns, so the installs run
/// on their own thread and the wait for them is bounded.
fn observe() -> Vec<String> {
  let (done, finished) = mpsc::channel();
  thread::spawn(move || {
    let log = Log::default();
    let ids = Ids::default();
    let clock = Arc::new(ManualClock::new(0));
    let scheduler =
      LightArrayRevolverScheduler::new(SchedulerSettings::new(Duration::from_millis(10)), clock as Arc<dyn Clock>);
    for id in 1..=2 {
      log.lock().push(format!("install:{id}"));
      let reads_on_drop = (id == 1).then(|| Arc::downgrade(&scheduler.inner));
      let catcher: Arc<dyn FailureCatcher> =
        Arc::new(Catcher { id, reads_on_drop, log: log.clone(), ids: ids.clone() });
      ids.lock().push((address(&catcher), id));
      scheduler.set_failure_catcher(Some(catcher));
      log.lock().push("return".to_string());
    }
    let seen = log.lock().clone();
    done.send(seen).expect("the test waits for the installs");
  });
  match finished.recv_timeout(dilated(Duration::from_secs(10))) {
    | Ok(seen) => seen,
    | Err(RecvTimeoutError::Timeout) => {
      panic!("set_failure_catcher did not return: the replaced catcher's drop waited on the lock it was dropped under")
    },
    | Err(RecvTimeoutError::Disconnected) => panic!("the thread that installs the catchers panicked"),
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
    return Err(format!("the run ends at {last:?}, the scheduler at {seen:?}"));
  }
  Ok(())
}

#[test]
fn failure_catcher_replacement_replay() {
  let seen = observe();
  if let Err(difference) = difference(
    &seen,
    &states(include_str!("../../../../../fraktor-actor/tests/failure_catcher_replacement_traces.json")),
  ) {
    panic!("{difference}");
  }
}

// Negative control: the mutant, written by scripts/quint_run_fixtures.py,
// drops the replaced catcher with the slot's lock held, as before #1433, and
// what the real scheduler does is not its run.
#[test]
fn failure_catcher_replacement_replay_rejects_the_drops_under_the_lock_mutant() {
  let seen = observe();
  let difference = difference(
    &seen,
    &states(include_str!(
      "../../../../../fraktor-actor/tests/failure_catcher_replacement_drops_under_the_lock_traces.json"
    )),
  )
  .err();
  assert!(difference.as_deref().is_some_and(|text| text.starts_with("the trace state")), "{difference:?}");
}
