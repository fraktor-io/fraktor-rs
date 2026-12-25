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

//! Model-based tests that replay `specs/interface/watch_handle_contract.qnt` traces against a
//! real [`WatchHandle`] via `quint-connect`.
//!
//! The replay plays the Coroner thread itself, one step per action, in the
//! order `report_if_overdue` takes them: `start` is `started`, `expire` is
//! `expire_unless_cancelled` with no wait, `writeReport` is `report` into a
//! captured output, and `finish` is `finished`. `cancelRequest` starts
//! `cancel` on a thread of its own and waits until an outcome is decided;
//! `cancelReturnFinished` and `cancelReturnTimedOut` join that thread, which
//! returns once the handle has finished or its short start-and-stop duration
//! has passed.
//!
//! The compared state: `outcome`, `started`, and `finished`, read from the
//! handle under its lock; whether a report was tried (the output is not
//! empty); and whether a cancel call is running or has returned. Which way a
//! call returned, the count of cancels, and whether the output failed are not
//! compared: `cancel` returns nothing, and `writeReport`'s result is not one of
//! the picks `quint-connect` hands over, so the output never fails here.
//!
//! The negative control replays a copy of the spec whose cancel overrides an
//! outcome that is already decided.

use crate::test_kit_extension::TestTimeFactor;
use core::time::Duration;
use std::{
  io::{self, Write},
  sync::{Arc, Mutex},
  thread::JoinHandle,
};

use fraktor_testkit_itf::replay::{ReplayDriver, StepView};
use quint_connect::{Driver, Result, State, Step};
use serde::Deserialize;

use super::super::{super::report, WatchHandle};
use crate::tests::{assert_rejected_as_named_with_start, run_mbt, Mutant};

use std::thread;
const SPEC: &str = "specs/interface/watch_handle_contract.qnt";
const SEED: &str = "0xc0";
const SAMPLES: usize = 60;
const STEPS: usize = 12;
const START_AND_STOP: Duration = Duration::from_millis(20);

#[derive(Clone, Copy, Debug, PartialEq, Eq, Deserialize)]
#[serde(tag = "tag")]
enum Outcome {
  Pending,
  Cancelled,
  Expired,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Deserialize)]
#[serde(tag = "tag")]
enum Report {
  NotTried,
  Written,
  Failed,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Deserialize)]
#[serde(tag = "tag")]
enum CancelCall {
  NoCall,
  Requested,
  ReturnedFinished,
  ReturnedTimedOut,
}

#[derive(Deserialize)]
struct SpecWatch {
  outcome: Outcome,
  started: bool,
  finished: bool,
  report: Report,
  #[serde(rename = "cancelCall")]
  cancel_call: CancelCall,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Call {
  None,
  Running,
  Returned,
}

#[derive(Debug, PartialEq, Eq, Deserialize)]
#[serde(from = "SpecWatch")]
struct WatchHandleState {
  outcome: Outcome,
  started: bool,
  finished: bool,
  report_tried: bool,
  call: Call,
}

impl From<SpecWatch> for WatchHandleState {
  fn from(spec: SpecWatch) -> Self {
    let call = match spec.cancel_call {
      | CancelCall::NoCall => Call::None,
      | CancelCall::Requested => Call::Running,
      | CancelCall::ReturnedFinished | CancelCall::ReturnedTimedOut => Call::Returned,
    };
    Self {
      outcome: spec.outcome,
      started: spec.started,
      finished: spec.finished,
      report_tried: spec.report != Report::NotTried,
      call,
    }
  }
}

#[derive(Clone, Default)]
struct Captured(Arc<Mutex<Vec<u8>>>);

impl Write for Captured {
  fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
    self.0.lock().unwrap_or_else(|poisoned| poisoned.into_inner()).extend_from_slice(buf);
    Ok(buf.len())
  }

  fn flush(&mut self) -> io::Result<()> {
    Ok(())
  }
}

struct Watch {
  handle: WatchHandle,
  out: Captured,
  cancel: Option<JoinHandle<()>>,
  cancel_returned: bool,
}

impl Watch {
  fn new() -> Self {
    Self { handle: WatchHandle::new(START_AND_STOP), out: Captured::default(), cancel: None, cancel_returned: false }
  }

  fn request_cancel(&mut self) -> Result {
    let handle = self.handle.clone();
    self.cancel = Some(thread::spawn(move || handle.cancel()));
    for _ in 0..1000 {
      if self.handle.lock().outcome.is_some() {
        return Ok(());
      }
      thread::sleep(TestTimeFactor::from_env().dilated(Duration::from_millis(1)));
    }
    Err(io::Error::other("the cancel decided no outcome").into())
  }

  fn join_cancel(&mut self) -> Result {
    let call = self.cancel.take().ok_or_else(|| io::Error::other("no cancel call is running"))?;
    call.join().map_err(|_| io::Error::other("the cancel call panicked"))?;
    self.cancel_returned = true;
    Ok(())
  }
}

impl Drop for Watch {
  fn drop(&mut self) {
    if let Some(call) = self.cancel.take() {
      let _ = call.join();
    }
  }
}

#[derive(Default)]
struct WatchHandleDriver {
  watch: Option<Watch>,
}

impl WatchHandleDriver {
  fn watch(&mut self) -> Result<&mut Watch> {
    self.watch.as_mut().ok_or_else(|| io::Error::other("no watch before init").into())
  }
}

impl State<WatchHandleDriver> for WatchHandleState {
  fn from_driver(driver: &WatchHandleDriver) -> Result<Self> {
    let watch = driver.watch.as_ref().ok_or_else(|| io::Error::other("no watch before init"))?;
    let progress = watch.handle.lock();
    let outcome = match progress.outcome {
      | None => Outcome::Pending,
      | Some(true) => Outcome::Cancelled,
      | Some(false) => Outcome::Expired,
    };
    let call = if watch.cancel.is_some() {
      Call::Running
    } else if watch.cancel_returned {
      Call::Returned
    } else {
      Call::None
    };
    let report_tried = !watch.out.0.lock().unwrap_or_else(|poisoned| poisoned.into_inner()).is_empty();
    Ok(Self { outcome, started: progress.started, finished: progress.finished, report_tried, call })
  }
}

impl ReplayDriver for WatchHandleDriver {
  type State = WatchHandleState;

  fn step(&mut self, step: &dyn StepView) -> Result {
    match step.action_taken() {
      // When a trace ends in a deadlock, quint 0.32 names its initial state
      // after the step action instead of `init`.
      | "init" | "step" => {
        self.watch = None;
        self.watch = Some(Watch::new());
      },
      | "start" => self.watch()?.handle.started(),
      | "expire" => {
        self.watch()?.handle.expire_unless_cancelled(Duration::ZERO);
      },
      | "writeReport" => {
        let mut out = self.watch()?.out.clone();
        report(Duration::ZERO, "WatchHandleMbt", &mut out)?;
      },
      | "finish" => self.watch()?.handle.finished(),
      | "cancelRequest" => self.watch()?.request_cancel()?,
      | "cancelReturnFinished" | "cancelReturnTimedOut" => self.watch()?.join_cancel()?,
      | other => return Err(io::Error::other(format!("unexpected watch action `{other}`")).into()),
    }
    Ok(())
  }

  fn observe_state(&self) -> Result<Self::State> {
    State::from_driver(self)
  }
}

impl Driver for WatchHandleDriver {
  type State = WatchHandleState;

  fn step(&mut self, step: &Step) -> Result {
    ReplayDriver::step(self, step)
  }
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn watch_handle_matches_quint_spec() {
  run_mbt("watch_handle_matches_quint_spec", SPEC, SEED, SAMPLES, STEPS, WatchHandleDriver::default())
    .expect("the watch handle follows the model");
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn rust_rejects_traces_whose_cancel_overrides_the_outcome() {
  let mutant = Mutant::new("cancel_overrides", SPEC, "outcome' = decide(outcome, Cancelled),", "outcome' = Cancelled,");
  // The real cancel keeps a decided outcome (#979).
  assert_rejected_as_named_with_start(
    "watch_handle_cancel_overrides",
    WatchHandleDriver::default(),
    |model, rust| model.outcome != rust.outcome,
    |step| matches!(step.action_taken(), "init" | "step"),
    Some(SAMPLES),
    |observed| run_mbt("watch_handle_cancel_overrides", mutant.spec(), SEED, SAMPLES, STEPS, observed),
  );
}
