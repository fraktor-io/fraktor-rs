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

//! Model-based tests that replay `specs/switch.qnt` traces against
//! [`Switch`](super::super::Switch) via `quint-connect`.
//!
//! One worker thread runs every operation on the switch itself, nesting
//! each operation the model runs inside a section in that section's
//! closure, so a nested step enters the switch's monitor again, as an
//! action that touches its own switch does (#1282). A monitor that does not
//! let its holder enter again leaves the worker waiting, and the replay
//! fails on the acknowledgement's timeout. The traces never let a second
//! context enter while one holds the monitor, so one worker plays both of
//! the model's contexts; the waiting of another context is tested in
//! `crates/actor/bundle/tests/switch_extra_test.rs`. The switch sits on a
//! lock of the tests' own factory, so the traces also run through
//! [`Switch::with_lock_factory`](super::super::Switch::with_lock_factory).

use crate::kernel::tests::dilated;
use alloc::{format, vec::Vec};
use std::sync::mpsc::{Receiver, Sender};

use core::sync::atomic::{AtomicUsize, Ordering};

use fraktor_testkit_itf::replay::{ReplayDriver, StepView};
use quint_connect::{Driver, Result, State, Step};
use serde::Deserialize;

use super::super::Switch;
use crate::kernel::{
  sync::Arc,
  tests::{assert_rejects_mutants_with_start, pick_bool, run_mbt, StdLockFactory, TraceMutant},
};

use core::result;
use core::time::Duration;
use std::io;
use std::sync::mpsc;
use std::thread;
#[derive(Clone, Copy, Debug, PartialEq, Eq, Deserialize)]
struct FrameState {
  acting: bool,
  from: bool,
}

#[derive(Debug, PartialEq, Eq, Deserialize)]
struct SwitchState {
  on: bool,
  #[serde(rename = "hasOwner")]
  has_owner: bool,
  frames: Vec<FrameState>,
  #[serde(rename = "onAtLock")]
  on_at_lock: bool,
}

enum Cmd {
  Acquire,
  FlipAndAct,
  Flip,
  FinishAction(result::Result<(), ()>),
  Release,
}

enum Ack {
  Acquired { on: bool },
  Acting { from: bool },
  Flipped { changed: bool },
  Finished { changed: result::Result<bool, ()> },
  Released,
}

// How a nested run of commands ended.
enum Exit {
  Released,
  Finished(result::Result<(), ()>),
  Closed,
}

const ACK_TIMEOUT: Duration = Duration::from_secs(5);

// Runs commands on `switch` until the innermost section ends, entering the
// switch again for every section that a command opens.
fn serve(switch: &Switch, cmds: &Receiver<Cmd>, acks: &Sender<Ack>) -> Exit {
  loop {
    match cmds.recv() {
      | Err(_) => return Exit::Closed,
      | Ok(Cmd::Release) => return Exit::Released,
      | Ok(Cmd::FinishAction(outcome)) => return Exit::Finished(outcome),
      | Ok(Cmd::Acquire) => {
        let exit = switch.locked(|_held| {
          drop(acks.send(Ack::Acquired { on: switch.is_on() }));
          serve(switch, cmds, acks)
        });
        match exit {
          | Exit::Released => acks.send(Ack::Released).ok(),
          | Exit::Finished(_) => panic!("an action finished inside a locked section"),
          | Exit::Closed => return Exit::Closed,
        };
      },
      | Ok(Cmd::FlipAndAct) => {
        let from = switch.is_on();
        let mut closed = false;
        let action = || {
          drop(acks.send(Ack::Acting { from }));
          match serve(switch, cmds, acks) {
            | Exit::Finished(outcome) => outcome,
            | Exit::Released => panic!("a locked section was released inside an action"),
            | Exit::Closed => {
              closed = true;
              Err(())
            },
          }
        };
        let changed = if from { switch.switch_off_with(action) } else { switch.switch_on_with(action) };
        if closed {
          return Exit::Closed;
        }
        drop(acks.send(Ack::Finished { changed }));
      },
      | Ok(Cmd::Flip) => {
        let changed = if switch.is_on() { switch.switch_off() } else { switch.switch_on() };
        drop(acks.send(Ack::Flipped { changed }));
      },
    }
  }
}

struct WorkerHandle {
  cmd_tx: Option<Sender<Cmd>>,
  ack_rx: Receiver<Ack>,
  join: Option<thread::JoinHandle<()>>,
  timed_out: bool,
}

impl WorkerHandle {
  fn spawn(switch: Arc<Switch>) -> Self {
    let (cmd_tx, cmd_rx) = mpsc::channel::<Cmd>();
    let (ack_tx, ack_rx) = mpsc::channel::<Ack>();
    let join = thread::spawn(move || match serve(&switch, &cmd_rx, &ack_tx) {
      | Exit::Closed => {},
      | Exit::Released | Exit::Finished(_) => panic!("a section ended outside any section"),
    });
    Self { cmd_tx: Some(cmd_tx), ack_rx, join: Some(join), timed_out: false }
  }

  fn call(&mut self, cmd: Cmd, cmd_name: &str) -> Result<Ack> {
    self
      .cmd_tx
      .as_ref()
      .ok_or_else(|| io::Error::other("switch worker channel closed"))?
      .send(cmd)
      .map_err(io::Error::other)?;
    match self.ack_rx.recv_timeout(dilated(ACK_TIMEOUT)) {
      | Ok(ack) => Ok(ack),
      | Err(mpsc::RecvTimeoutError::Timeout) => {
        self.timed_out = true;
        Err(io::Error::other(format!("switch worker timed out waiting for ack of `{cmd_name}`")).into())
      },
      | Err(mpsc::RecvTimeoutError::Disconnected) => {
        Err(io::Error::other(format!("switch worker disconnected while waiting for ack of `{cmd_name}`")).into())
      },
    }
  }

  fn stop(&mut self) {
    // Dropping the sender closes the channel so every nested recv() returns Err and exits.
    self.cmd_tx.take();
    if let Some(handle) = self.join.take() {
      if !self.timed_out {
        drop(handle.join());
      }
    }
  }
}

impl Drop for WorkerHandle {
  fn drop(&mut self) {
    self.stop();
  }
}

// How often a replay took a step that enters the switch again: a section
// opened inside another, and a switch_on or switch_off inside an action.
#[derive(Default)]
struct Reached {
  nested_entries: AtomicUsize,
  flips_in_action: AtomicUsize,
}

struct SwitchDriver {
  switch: Arc<Switch>,
  worker: Option<WorkerHandle>,
  frames: Vec<FrameState>,
  on_at_lock: bool,
  reached: Arc<Reached>,
}

fn new_switch(start_on: bool) -> Arc<Switch> {
  Arc::new(Switch::with_lock_factory(start_on, &StdLockFactory))
}

impl Default for SwitchDriver {
  fn default() -> Self {
    Self {
      switch: new_switch(false),
      worker: None,
      frames: Vec::new(),
      on_at_lock: false,
      reached: Arc::new(Reached::default()),
    }
  }
}

impl SwitchDriver {
  fn call(&mut self, cmd: Cmd, cmd_name: &str) -> Result<Ack> {
    self.worker.as_mut().expect("switch worker initialized by init").call(cmd, cmd_name)
  }

  fn enter(&mut self, frame: FrameState) {
    if self.frames.is_empty() {
      self.on_at_lock = frame.from;
    } else {
      self.reached.nested_entries.fetch_add(1, Ordering::Relaxed);
    }
    self.frames.push(frame);
  }

  fn leave(&mut self, acting: bool) -> Result {
    match self.frames.pop() {
      | Some(frame) if frame.acting == acting => Ok(()),
      | _ => Err(io::Error::other("the innermost section is not the one the step leaves").into()),
    }
  }
}

impl State<SwitchDriver> for SwitchState {
  fn from_driver(driver: &SwitchDriver) -> Result<Self> {
    Ok(Self {
      on: driver.switch.is_on(),
      has_owner: driver.switch.monitor.is_held(),
      frames: driver.frames.clone(),
      on_at_lock: driver.on_at_lock,
    })
  }
}

impl ReplayDriver for SwitchDriver {
  type State = SwitchState;

  fn step(&mut self, step: &dyn StepView) -> Result {
    match step.action_taken() {
      | "init" | "initOff" => {
        let start_on = if step.action_taken() == "init" { pick_bool(step, "startOn")? } else { false };
        self.worker = None;
        let switch = new_switch(start_on);
        self.worker = Some(WorkerHandle::spawn(Arc::clone(&switch)));
        self.switch = switch;
        self.frames.clear();
        self.on_at_lock = start_on;
        Ok(())
      },
      | "acquire" => match self.call(Cmd::Acquire, "acquire")? {
        | Ack::Acquired { on } => {
          self.enter(FrameState { acting: false, from: on });
          Ok(())
        },
        | _ => Err(io::Error::other("expected Ack::Acquired").into()),
      },
      | "flipAndAct" => match self.call(Cmd::FlipAndAct, "flipAndAct")? {
        | Ack::Acting { from } => {
          self.enter(FrameState { acting: true, from });
          Ok(())
        },
        | _ => Err(io::Error::other("expected Ack::Acting").into()),
      },
      | "flip" => match self.call(Cmd::Flip, "flip")? {
        | Ack::Flipped { changed: true } => {
          if self.frames.last().is_some_and(|frame| frame.acting) {
            self.reached.flips_in_action.fetch_add(1, Ordering::Relaxed);
          }
          Ok(())
        },
        | _ => Err(io::Error::other("expected Ack::Flipped(true)").into()),
      },
      | "actionSucceeds" => match self.call(Cmd::FinishAction(Ok(())), "actionSucceeds")? {
        | Ack::Finished { changed: Ok(true) } => self.leave(true),
        | _ => Err(io::Error::other("expected Ack::Finished(Ok(true))").into()),
      },
      | "actionFails" => match self.call(Cmd::FinishAction(Err(())), "actionFails")? {
        | Ack::Finished { changed: Err(()) } => self.leave(true),
        | _ => Err(io::Error::other("expected Ack::Finished(Err(()))").into()),
      },
      | "release" => match self.call(Cmd::Release, "release")? {
        | Ack::Released => self.leave(false),
        | _ => Err(io::Error::other("expected Ack::Released").into()),
      },
      | other => Err(io::Error::other(format!("unexpected switch action `{other}`")).into()),
    }
  }

  fn observe_state(&self) -> Result<Self::State> {
    State::from_driver(self)
  }
}

impl Driver for SwitchDriver {
  type State = SwitchState;

  fn step(&mut self, step: &Step) -> Result {
    ReplayDriver::step(self, step)
  }
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn switch_mbt() {
  let driver = SwitchDriver::default();
  let reached = Arc::clone(&driver.reached);
  run_mbt("switch_mbt", "../../crates/actor/kernel/specs/impl/switch_impl.qnt", None, "0x2a03", 50, 25, driver);
  // The traces are random; the replay counts only when it took the steps
  // that enter the switch again (#1282), which a monitor that is not
  // reentrant never acknowledges.
  assert!(reached.nested_entries.load(Ordering::Relaxed) > 0, "no trace opened a section inside another");
  assert!(reached.flips_in_action.load(Ordering::Relaxed) > 0, "no trace switched the switch inside an action");
}

type Mutant = TraceMutant<'static, SwitchState>;

// Negative controls (#739): each mutant breaks one rule of the model, and
// the real switch rejects its traces at the first state that differs.
#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn switch_mbt_rejects_each_mutant() {
  assert_rejects_mutants_with_start(
    "switch_mbt",
    "../../crates/actor/kernel/specs/impl/switch_impl.qnt",
    ("0x2a03", 50, 25),
    &[
      // A failing action leaves the switch flipped.
      Mutant {
        name: "failure-keeps-the-flip",
        from: "leave(t, true, innermost.from),",
        to: "leave(t, true, on),",
        differs: |model, rust| model.on != rust.on,
      },
      // The holder of the monitor reads the opposite of the state.
      Mutant {
        name: "lock-reads-the-opposite",
        from: "val entryOnAtLock = if (hasOwner) onAtLock else on",
        to: "val entryOnAtLock = if (hasOwner) onAtLock else not(on)",
        differs: |model, rust| model.on_at_lock != rust.on_at_lock,
      },
      // The holder's own change inside a section has no effect, as if the
      // nested operation never ran.
      Mutant {
        name: "holder-cannot-change-inside",
        from: "on' = not(on),\n    lastChanger' = t,\n    frames' = frames,",
        to: "on' = if (hasOwner) on else not(on),\n    lastChanger' = t,\n    frames' = frames,",
        differs: |model, rust| model.on != rust.on,
      },
      // Leaving an inner section frees the monitor the outer one still holds.
      Mutant {
        name: "inner-exit-frees-the-monitor",
        from: "hasOwner' = frames.length() > 1,",
        to: "hasOwner' = false,",
        differs: |model, rust| model.has_owner != rust.has_owner,
      },
    ],
    |step| matches!(step.action_taken(), "init" | "initOff"),
    SwitchDriver::default,
  );
}
