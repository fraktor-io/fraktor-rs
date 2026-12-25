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

//! Model-based tests that replay `specs/index_reentry.qnt` traces against
//! [`Index`](super::super::Index) via `quint-connect` (#1283).
//!
//! A worker thread makes the outer writes. Its comparator is the model's user
//! code: once armed, the first call reports whether the worker holds the
//! index's lock, then runs the nested reads and writes the driver sends,
//! until the driver lets it return. Keys may hold multiple values (`1` and
//! `2`), so the comparator runs at least once per attempt of a write whose key
//! is present, and `UserCode::run` intercepts the first call of each attempt.

use crate::kernel::tests::dilated;
use alloc::{collections::BTreeSet, format};
use core::cmp::Ordering;
use std::sync::mpsc::{channel, Receiver, RecvTimeoutError, Sender};

use fraktor_testkit_itf::replay::{ReplayDriver, StepView};
use quint_connect::{Driver, Result, State, Step};
use serde::Deserialize;

use super::super::Index;
use crate::kernel::{
  sync::{Arc, Weak},
  tests::{assert_rejects_mutants, pick_enum, pick_value, run_mbt, TraceMutant},
};

use alloc::vec::Vec;
use core::time::Duration;
use std::io;
use std::thread;
const SPEC: &str = "../../crates/actor/kernel/specs/impl/index_reentry_impl.qnt";
const ACK_TIMEOUT: Duration = Duration::from_secs(5);

#[derive(Clone, Copy, Debug, PartialEq, Eq, Deserialize)]
#[serde(tag = "tag")]
enum Phase {
  Idle,
  InUserCode,
}

#[derive(Clone, Copy, Debug, Deserialize)]
#[serde(tag = "tag")]
enum OpKind {
  Put,
  Remove,
}

#[derive(Debug, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "camelCase")]
struct IndexState {
  entries: BTreeSet<(u8, u8)>,
  phase: Phase,
  holds_lock: bool,
  last_result: bool,
  last_nested: bool,
  last_read: bool,
  last_removed: BTreeSet<u8>,
  last_found: u8,
}

/// What the driver tells the worker: an outer write, or, while the worker is
/// in its comparator, a nested call or the return from the comparator.
enum Cmd {
  Outer(OpKind, u8, u8),
  Read(u8),
  Write(OpKind, u8, u8),
  RemoveKey(u8),
  Clear,
  Return { arm_again: bool },
}

enum Ack {
  InUserCode { holds_lock: bool },
  Finished(bool),
  Read(bool),
  Nested(bool),
  NestedRemoved(Option<Vec<u8>>),
  Cleared,
}

type Probed = Index<u8, u8>;

enum ArmMode {
  Disarmed,
  Armed,
  SkipThenArm(usize),
}

struct ArmState {
  mode: ArmMode,
  active_key: u8,
}

/// The worker's side of the comparator.
struct UserCode {
  arm: spin::Mutex<ArmState>,
  index: spin::Once<Weak<Probed>>,
  cmd_rx: spin::Mutex<Receiver<Cmd>>,
  ack_tx: spin::Mutex<Sender<Ack>>,
}

impl UserCode {
  fn ack(&self, ack: Ack) {
    let _ = self.ack_tx.lock().send(ack);
  }

  fn recv(&self) -> Option<Cmd> {
    self.cmd_rx.lock().recv().ok()
  }

  fn arm_for(&self, key: u8) {
    let mut state = self.arm.lock();
    state.mode = ArmMode::Armed;
    state.active_key = key;
  }

  fn disarm(&self) {
    self.arm.lock().mode = ArmMode::Disarmed;
  }

  fn take_turn(&self) -> Option<u8> {
    let mut state = self.arm.lock();
    match state.mode {
      | ArmMode::Disarmed => None,
      | ArmMode::SkipThenArm(remaining) => {
        state.mode = if remaining <= 1 { ArmMode::Armed } else { ArmMode::SkipThenArm(remaining - 1) };
        None
      },
      | ArmMode::Armed => {
        state.mode = ArmMode::Disarmed;
        Some(state.active_key)
      },
    }
  }

  /// Runs the nested calls the driver sends, when armed; disarmed, the
  /// comparator only compares.
  fn run(&self, target: u8) {
    let Some(active_key) = self.take_turn() else {
      return;
    };
    let Some(index) = self.index.get().and_then(Weak::upgrade) else {
      return;
    };
    // The probe's own guard is dropped before the ack, so the driver never
    // sees it as the caller's lock.
    let seen_table = index.table.try_with(|table| Arc::clone(table));
    let holds_lock = seen_table.is_none();
    let remaining_in_attempt = seen_table
      .as_ref()
      .and_then(|table| table.get(&active_key))
      .map(|values| {
        let mut total_calls = 0usize;
        let _ = values.binary_search_by(|candidate| {
          total_calls += 1;
          (**candidate).cmp(&target)
        });
        total_calls.saturating_sub(1)
      })
      .unwrap_or(0);
    self.ack(Ack::InUserCode { holds_lock });
    while let Some(cmd) = self.recv() {
      match cmd {
        | Cmd::Read(key) => self.ack(Ack::Read(!index.value_iterator(&key).is_empty())),
        | Cmd::Write(OpKind::Put, key, value) => self.ack(Ack::Nested(index.put(key, value))),
        | Cmd::Write(OpKind::Remove, key, value) => self.ack(Ack::Nested(index.remove(&key, &value))),
        | Cmd::RemoveKey(key) => self.ack(Ack::NestedRemoved(index.remove_key(&key))),
        | Cmd::Clear => {
          index.clear();
          self.ack(Ack::Cleared);
        },
        | Cmd::Return { arm_again } => {
          let next_mode = if !arm_again {
            ArmMode::Disarmed
          } else if remaining_in_attempt == 0 {
            ArmMode::Armed
          } else {
            ArmMode::SkipThenArm(remaining_in_attempt)
          };
          self.arm.lock().mode = next_mode;
          return;
        },
        | Cmd::Outer(..) => panic!("an outer write was sent while the worker is in user code"),
      }
    }
  }
}

struct IndexDriver {
  index: Arc<Probed>,
  user_code: Arc<UserCode>,
  cmd_tx: Option<Sender<Cmd>>,
  ack_rx: Option<Receiver<Ack>>,
  worker: Option<thread::JoinHandle<()>>,
  timed_out: bool,
  phase: Phase,
  holds_lock: bool,
  last_result: bool,
  last_nested: bool,
  last_read: bool,
  last_removed: BTreeSet<u8>,
  last_found: u8,
}

impl IndexDriver {
  fn start() -> Self {
    let (cmd_tx, cmd_rx) = channel::<Cmd>();
    let (ack_tx, ack_rx) = channel::<Ack>();
    let user_code = Arc::new(UserCode {
      arm: spin::Mutex::new(ArmState { mode: ArmMode::Disarmed, active_key: 0 }),
      index: spin::Once::new(),
      cmd_rx: spin::Mutex::new(cmd_rx),
      ack_tx: spin::Mutex::new(ack_tx),
    });
    let in_comparator = Arc::clone(&user_code);
    let index = Arc::new(Index::new(2, move |a: &u8, b: &u8| -> Ordering {
      in_comparator.run(*b);
      a.cmp(b)
    }));
    user_code.index.call_once(|| Arc::downgrade(&index));
    let in_worker = Arc::clone(&user_code);
    let worker_index = Arc::clone(&index);
    let worker = thread::spawn(move || {
      while let Some(cmd) = in_worker.recv() {
        let answer = match cmd {
          | Cmd::Outer(OpKind::Put, key, value) => worker_index.put(key, value),
          | Cmd::Outer(OpKind::Remove, key, value) => worker_index.remove(&key, &value),
          | Cmd::Read(_) | Cmd::Write(..) | Cmd::RemoveKey(_) | Cmd::Clear | Cmd::Return { .. } => {
            panic!("a nested call was sent while the worker is not in user code")
          },
        };
        in_worker.ack(Ack::Finished(answer));
      }
    });
    Self {
      index,
      user_code,
      cmd_tx: Some(cmd_tx),
      ack_rx: Some(ack_rx),
      worker: Some(worker),
      timed_out: false,
      phase: Phase::Idle,
      holds_lock: false,
      last_result: false,
      last_nested: false,
      last_read: false,
      last_removed: BTreeSet::new(),
      last_found: 0,
    }
  }

  fn exchange(&mut self, cmd: Cmd, name: &str) -> Result<Ack> {
    let sent = self.cmd_tx.as_ref().map(|tx| tx.send(cmd).is_ok()).unwrap_or(false);
    if !sent {
      return Err(io::Error::other(format!("the index worker is gone before `{name}`")).into());
    }
    let ack_rx = self.ack_rx.as_ref().ok_or_else(|| io::Error::other("no ack channel"))?;
    match ack_rx.recv_timeout(dilated(ACK_TIMEOUT)) {
      | Ok(ack) => Ok(ack),
      | Err(RecvTimeoutError::Timeout) => {
        self.timed_out = true;
        Err(io::Error::other(format!("the index did not answer `{name}` within {ACK_TIMEOUT:?}")).into())
      },
      | Err(RecvTimeoutError::Disconnected) => {
        Err(io::Error::other(format!("the index worker ended while answering `{name}`")).into())
      },
    }
  }

  /// Records how an outer write went on: into its user code, or finished.
  fn outer(&mut self, ack: Ack, name: &str) -> Result {
    match ack {
      | Ack::InUserCode { holds_lock } => {
        self.phase = Phase::InUserCode;
        self.holds_lock = holds_lock;
      },
      | Ack::Finished(answer) => {
        self.user_code.disarm();
        self.phase = Phase::Idle;
        self.last_result = answer;
      },
      | Ack::Read(_) | Ack::Nested(_) | Ack::NestedRemoved(_) | Ack::Cleared => {
        return Err(io::Error::other(format!("`{name}` was answered as a nested call")).into());
      },
    }
    Ok(())
  }

  fn nested(&mut self, cmd: Cmd, name: &str) -> Result<bool> {
    match self.exchange(cmd, name)? {
      | Ack::Read(answer) | Ack::Nested(answer) => Ok(answer),
      | Ack::InUserCode { .. } | Ack::Finished(_) | Ack::NestedRemoved(_) | Ack::Cleared => {
        Err(io::Error::other(format!("`{name}` was answered unexpectedly")).into())
      },
    }
  }

  fn stop(&mut self) {
    // Closing the command channel ends the worker's loops.
    self.cmd_tx.take();
    if let Some(worker) = self.worker.take() {
      if !self.timed_out {
        let _ = worker.join();
      }
    }
  }
}

impl Default for IndexDriver {
  fn default() -> Self {
    Self::start()
  }
}

impl Drop for IndexDriver {
  fn drop(&mut self) {
    self.stop();
  }
}

impl State<IndexDriver> for IndexState {
  fn from_driver(driver: &IndexDriver) -> Result<Self> {
    // The worker is parked between steps; with the fix it never holds the
    // lock then. Reading through `try_lock` keeps a held lock from hanging
    // the replay.
    let Some(table) = driver.index.table.try_with(|current| Arc::clone(current)) else {
      return Err(io::Error::other("the index's lock is held between steps").into());
    };
    let entries = table.iter().flat_map(|(key, values)| values.iter().map(move |value| (**key, **value))).collect();
    Ok(Self {
      entries,
      phase: driver.phase,
      holds_lock: driver.holds_lock,
      last_result: driver.last_result,
      last_nested: driver.last_nested,
      last_read: driver.last_read,
      last_removed: driver.last_removed.clone(),
      last_found: driver.last_found,
    })
  }
}

impl ReplayDriver for IndexDriver {
  type State = IndexState;

  fn step(&mut self, step: &dyn StepView) -> Result {
    match step.action_taken() {
      | "init" => {
        self.stop();
        *self = Self::start();
        Ok(())
      },
      | "begin" => {
        let kind: OpKind = pick_enum(step, "kind")?;
        let key: u8 = pick_value(step, "key")?;
        let value: u8 = pick_value(step, "value")?;
        self.user_code.arm_for(key);
        let ack = self.exchange(Cmd::Outer(kind, key, value), "begin")?;
        self.outer(ack, "begin")
      },
      | "removeKey" => {
        let key: u8 = pick_value(step, "key")?;
        match self.index.remove_key(&key) {
          | Some(values) => {
            self.last_removed = values.into_iter().collect();
            self.last_result = true;
          },
          | None => {
            self.last_removed.clear();
            self.last_result = false;
          },
        }
        Ok(())
      },
      | "findValue" => {
        let key: u8 = pick_value(step, "key")?;
        let target: u8 = pick_value(step, "value")?;
        self.last_found = self.index.find_value(&key, |value| *value >= target).unwrap_or(0);
        Ok(())
      },
      | "clear" => {
        self.index.clear();
        Ok(())
      },
      | "nestedRead" => {
        let key: u8 = pick_value(step, "key")?;
        self.last_read = self.nested(Cmd::Read(key), "nestedRead")?;
        Ok(())
      },
      | "nestedPut" => {
        let key: u8 = pick_value(step, "key")?;
        let value: u8 = pick_value(step, "value")?;
        self.last_nested = self.nested(Cmd::Write(OpKind::Put, key, value), "nestedPut")?;
        Ok(())
      },
      | "nestedRemove" => {
        let key: u8 = pick_value(step, "key")?;
        let value: u8 = pick_value(step, "value")?;
        self.last_nested = self.nested(Cmd::Write(OpKind::Remove, key, value), "nestedRemove")?;
        Ok(())
      },
      | "nestedRemoveKey" => {
        let key: u8 = pick_value(step, "key")?;
        match self.exchange(Cmd::RemoveKey(key), "nestedRemoveKey")? {
          | Ack::NestedRemoved(Some(values)) => {
            self.last_removed = values.into_iter().collect();
            self.last_nested = true;
            Ok(())
          },
          | Ack::NestedRemoved(None) => {
            self.last_removed.clear();
            self.last_nested = false;
            Ok(())
          },
          | _ => Err(io::Error::other("`nestedRemoveKey` was answered unexpectedly").into()),
        }
      },
      | "nestedClear" => match self.exchange(Cmd::Clear, "nestedClear")? {
        | Ack::Cleared => Ok(()),
        | _ => Err(io::Error::other("`nestedClear` was answered unexpectedly").into()),
      },
      // The model says the snapshot is still current (or the put changes
      // nothing): the write must end without calling user code again.
      | "finish" => {
        let ack = self.exchange(Cmd::Return { arm_again: false }, "finish")?;
        if matches!(ack, Ack::InUserCode { .. }) {
          return Err(io::Error::other("`finish` called the comparator again").into());
        }
        self.outer(ack, "finish")
      },
      // The model says another write was published: the write must take a new
      // snapshot, and call user code again when its key is still present.
      | "retry" => {
        let ack = self.exchange(Cmd::Return { arm_again: true }, "retry")?;
        self.outer(ack, "retry")
      },
      | other => Err(io::Error::other(format!("unexpected index action `{other}`")).into()),
    }
  }

  fn observe_state(&self) -> Result<Self::State> {
    State::from_driver(self)
  }
}

impl Driver for IndexDriver {
  type State = IndexState;

  fn step(&mut self, step: &Step) -> Result {
    ReplayDriver::step(self, step)
  }
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn index_mbt() {
  run_mbt("index_mbt", SPEC, None, "0x1283", 50, 25, IndexDriver::default());
}

type Mutant = TraceMutant<'static, IndexState>;

// Negative controls: each mutant states a broken index, and the real index
// rejects its traces at the first state that differs.
#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn index_mbt_rejects_each_mutant() {
  assert_rejects_mutants(
    "index_mbt",
    SPEC,
    None,
    ("0x1283", 50, 25),
    &[
      // The index before #1283: the comparator runs under the lock.
      Mutant {
        name: "user-code-under-the-lock",
        from: "seenEntries' = entries,\n    holdsLock' = false,",
        to: "seenEntries' = entries,\n    holdsLock' = true,",
        differs: |model, rust| model.holds_lock != rust.holds_lock,
      },
      // A write publishes its stale snapshot over a nested write.
      Mutant {
        name: "publish-over-a-newer-table",
        from: "not(willChange) or seen == version,",
        to: "not(willChange) or true,",
        differs: |model, rust| model.entries != rust.entries || model.last_result != rust.last_result,
      },
      // remove(key) leaves remaining values of the key (#1875).
      Mutant {
        name: "remove-key-leaves-value",
        from: "action removeKey(key: int): bool = all {",
        to: "action removeKey(key: int): bool = removeKeyBugLeavesValue(key)\n  action removeKeyFixed(key: int): bool = all {",
        differs: |model, rust| {
          model.entries != rust.entries
            || model.last_removed != rust.last_removed
            || model.last_result != rust.last_result
        },
      },
      // findValue returns the largest matching value instead of comparator order (#1875).
      Mutant {
        name: "find-value-wrong-order",
        from: "action findValue(key: int, target: int): bool = all {",
        to: "action findValue(key: int, target: int): bool = findValueBugReturnsMax(key, target)\n  action findValueFixed(key: int, target: int): bool = all {",
        differs: |model, rust| model.last_found != rust.last_found,
      },
      // clear() fails to empty the table (#1875).
      Mutant {
        name: "clear-leaves-entries",
        from: "action clear: bool = all {",
        to: "action clear: bool = clearBugLeavesEntries\n  action clearFixed: bool = all {",
        differs: |model, rust| model.entries != rust.entries,
      },
    ],
    IndexDriver::default,
  );
}

#[test]
fn retry_skips_second_comparison_of_current_attempt_when_key_is_removed() {
  let mut driver = IndexDriver::default();
  driver.user_code.arm_for(1);
  let ack = driver.exchange(Cmd::Outer(OpKind::Put, 1, 1), "put 1,1").expect("put 1,1");
  driver.outer(ack, "put 1,1").expect("outer put 1,1");
  assert_eq!(driver.phase, Phase::Idle);

  driver.user_code.arm_for(1);
  let ack = driver.exchange(Cmd::Outer(OpKind::Put, 1, 2), "put 1,2").expect("put 1,2");
  driver.outer(ack, "put 1,2").expect("outer put 1,2");
  assert_eq!(driver.phase, Phase::InUserCode);
  let ack = driver.exchange(Cmd::Return { arm_again: false }, "finish put 1,2").expect("finish put 1,2");
  driver.outer(ack, "finish put 1,2").expect("outer finish put 1,2");
  assert_eq!(driver.phase, Phase::Idle);

  driver.user_code.arm_for(1);
  let ack = driver.exchange(Cmd::Outer(OpKind::Remove, 1, 1), "remove 1,1").expect("remove 1,1");
  driver.outer(ack, "remove 1,1").expect("outer remove 1,1");
  assert_eq!(driver.phase, Phase::InUserCode);

  let removed = driver.exchange(Cmd::RemoveKey(1), "nested removeKey 1").expect("nested removeKey 1");
  assert!(matches!(removed, Ack::NestedRemoved(Some(ref vals)) if vals == &[1, 2]));

  let ack = driver.exchange(Cmd::Return { arm_again: true }, "retry").expect("retry");
  driver.outer(ack, "retry").expect("outer retry");
  assert_eq!(driver.phase, Phase::Idle);
  assert!(!driver.last_result);
  let state = IndexState::from_driver(&driver).expect("state");
  assert!(state.entries.is_empty());
}

#[test]
fn retry_arms_first_comparison_of_next_attempt_on_two_value_key() {
  let mut driver = IndexDriver::default();
  driver.user_code.arm_for(1);
  let ack = driver.exchange(Cmd::Outer(OpKind::Put, 1, 1), "put 1,1").expect("put 1,1");
  driver.outer(ack, "put 1,1").expect("outer put 1,1");

  driver.user_code.arm_for(1);
  let ack = driver.exchange(Cmd::Outer(OpKind::Put, 1, 2), "put 1,2").expect("put 1,2");
  driver.outer(ack, "put 1,2").expect("outer put 1,2");
  let ack = driver.exchange(Cmd::Return { arm_again: false }, "finish put 1,2").expect("finish put 1,2");
  driver.outer(ack, "finish put 1,2").expect("outer finish put 1,2");

  driver.user_code.arm_for(1);
  let ack = driver.exchange(Cmd::Outer(OpKind::Remove, 1, 1), "remove 1,1").expect("remove 1,1");
  driver.outer(ack, "remove 1,1").expect("outer remove 1,1");
  assert_eq!(driver.phase, Phase::InUserCode);

  assert!(driver.nested(Cmd::Write(OpKind::Put, 2, 1), "nested put 2,1").expect("nested put 2,1"));

  let ack = driver.exchange(Cmd::Return { arm_again: true }, "retry").expect("retry");
  driver.outer(ack, "retry").expect("outer retry");
  assert_eq!(driver.phase, Phase::InUserCode);

  let ack = driver.exchange(Cmd::Return { arm_again: false }, "finish").expect("finish");
  assert!(!matches!(ack, Ack::InUserCode { .. }), "`finish` must not re-enter comparator");
  driver.outer(ack, "finish").expect("outer finish");
  assert_eq!(driver.phase, Phase::Idle);
  assert!(driver.last_result);
  let state = IndexState::from_driver(&driver).expect("state");
  assert_eq!(state.entries, BTreeSet::from([(1, 2), (2, 1)]));
}

#[test]
fn retry_skips_second_comparison_of_current_attempt_after_nested_clear() {
  let mut driver = IndexDriver::default();
  driver.user_code.arm_for(1);
  let ack = driver.exchange(Cmd::Outer(OpKind::Put, 1, 1), "put 1,1").expect("put 1,1");
  driver.outer(ack, "put 1,1").expect("outer put 1,1");

  driver.user_code.arm_for(1);
  let ack = driver.exchange(Cmd::Outer(OpKind::Put, 1, 2), "put 1,2").expect("put 1,2");
  driver.outer(ack, "put 1,2").expect("outer put 1,2");
  let ack = driver.exchange(Cmd::Return { arm_again: false }, "finish put 1,2").expect("finish put 1,2");
  driver.outer(ack, "finish put 1,2").expect("outer finish put 1,2");

  driver.user_code.arm_for(1);
  let ack = driver.exchange(Cmd::Outer(OpKind::Remove, 1, 1), "remove 1,1").expect("remove 1,1");
  driver.outer(ack, "remove 1,1").expect("outer remove 1,1");
  assert_eq!(driver.phase, Phase::InUserCode);

  let cleared = driver.exchange(Cmd::Clear, "nested clear").expect("nested clear");
  assert!(matches!(cleared, Ack::Cleared));

  let ack = driver.exchange(Cmd::Return { arm_again: true }, "retry").expect("retry");
  driver.outer(ack, "retry").expect("outer retry");
  assert_eq!(driver.phase, Phase::Idle);
  assert!(!driver.last_result);
  let state = IndexState::from_driver(&driver).expect("state");
  assert!(state.entries.is_empty());
}
