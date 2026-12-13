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

//! User code the handle calls (the state's and the data's `Clone`,
//! `PartialEq` and `Drop`, and the machine's data cloner) may read the
//! same handle and returns (#1285). Pekko's `TestFSMRef.stateName` and `stateData`
//! read the actor's fields without a lock, so the state's own code may
//! read them again.

use crate::kernel::tests::dilated;
use alloc::boxed::Box;
use alloc::vec;
use core::any::Any;
use core::fmt;
use core::time::Duration;
use std::sync::mpsc;
use std::thread;

use super::FsmDataCloner;
use super::FsmHandle;
use crate::kernel::sync::{Arc, Weak};

mod fsm_handle_mbt_test;

const RETURN_TIMEOUT: Duration = Duration::from_secs(5);

type Hook = Arc<spin::Mutex<Option<Box<dyn FnOnce() + Send>>>>;

/// A state or data value whose `Clone` and `PartialEq` run one hook
/// once, and whose `Drop` runs another once, as user code that reads the
/// handle does. Copies share the hooks.
struct Reading {
  value: u8,
  hook: Hook,
  drop_hook: Hook,
}

fn take_and_run(hook: &Hook) {
  let hook = hook.lock().take();
  if let Some(hook) = hook {
    hook();
  }
}

impl Reading {
  fn new(value: u8) -> Self {
    Self { value, hook: Arc::new(spin::Mutex::new(None)), drop_hook: Arc::new(spin::Mutex::new(None)) }
  }

  fn arm(&self, hook: impl FnOnce() + Send + 'static) {
    *self.hook.lock() = Some(Box::new(hook));
  }

  fn arm_drop(&self, hook: impl FnOnce() + Send + 'static) {
    *self.drop_hook.lock() = Some(Box::new(hook));
  }

  fn run_hook(&self) {
    take_and_run(&self.hook);
  }
}

impl Clone for Reading {
  fn clone(&self) -> Self {
    self.run_hook();
    Self { value: self.value, hook: Arc::clone(&self.hook), drop_hook: Arc::clone(&self.drop_hook) }
  }
}

impl Drop for Reading {
  fn drop(&mut self) {
    take_and_run(&self.drop_hook);
  }
}

impl PartialEq for Reading {
  fn eq(&self, other: &Self) -> bool {
    self.run_hook();
    other.run_hook();
    self.value == other.value
  }
}

impl fmt::Debug for Reading {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    write!(f, "Reading({})", self.value)
  }
}

type Handle = FsmHandle<Reading, Reading>;

fn cloner() -> FsmDataCloner<Reading> {
  Arc::new(|data: &Reading| {
    let copy: Box<dyn Any + Send + Sync> = Box::new(data.clone());
    Arc::from(copy)
  })
}

/// Runs `call` on a thread of its own and returns its result, failing
/// the test when it spins on the handle's lock instead of returning.
fn returns<T: Send + 'static>(call: impl FnOnce() -> T + Send + 'static) -> T {
  let (tx, rx) = mpsc::channel();
  thread::spawn(move || {
    let _sent = tx.send(call());
  });
  rx.recv_timeout(dilated(RETURN_TIMEOUT)).expect("the handle did not return while user code read it")
}

/// Asserts that nothing holds the handle's state any more: no hook, and
/// no value in the snapshot, keeps a reference back to the handle.
fn assert_released<T>(weak: &Weak<T>) {
  assert!(weak.upgrade().is_none(), "the handle's state outlived every handle");
}

/// A slot the hook writes what it read into.
fn slot<T: Send + 'static>() -> Arc<spin::Mutex<Option<T>>> {
  Arc::new(spin::Mutex::new(None))
}

fn installed(state: u8, data: u8) -> (Handle, Reading, Reading) {
  let handle = Handle::new();
  let state = Reading::new(state);
  let data = Reading::new(data);
  handle.install(Some((&state, &data)), cloner());
  (handle, state, data)
}

#[test]
fn state_name_returns_when_the_state_clone_reads_the_handle() {
  let (handle, state, _data) = installed(1, 10);
  let seen = slot();
  let (reader, written) = (handle.clone(), seen.clone());
  state.arm(move || *written.lock() = Some(reader.state_data().map(|data| data.value)));

  let shared = Arc::downgrade(&handle.shared);

  let name = returns(move || handle.state_name().map(|state| state.value));

  assert_eq!(name, Some(1));
  assert_eq!(*seen.lock(), Some(Some(10)));
  drop((state, _data));
  assert_released(&shared);
}

#[test]
fn state_data_returns_when_the_data_clone_reads_the_handle() {
  let (handle, _state, data) = installed(1, 10);
  let seen = slot();
  let (reader, written) = (handle.clone(), seen.clone());
  data.arm(move || *written.lock() = Some(reader.state_name().map(|state| state.value)));

  let read = returns(move || handle.state_data().map(|data| data.value));

  assert_eq!(read, Some(10));
  assert_eq!(*seen.lock(), Some(Some(1)));
}

#[test]
fn write_snapshot_runs_the_cloner_before_publishing() {
  let (handle, _state, _data) = installed(1, 10);
  let next_state = Reading::new(2);
  let next_data = Reading::new(20);
  let seen = slot();
  let (reader, written) = (handle.clone(), seen.clone());
  next_data.arm(move || *written.lock() = Some(reader.state_name().map(|state| state.value)));

  let writer = handle.clone();
  returns(move || writer.write_snapshot(&next_state, &next_data));

  assert_eq!(*seen.lock(), Some(Some(1)), "the cloner reads the snapshot written before it");
  assert_eq!(handle.state_data().map(|data| data.value), Some(20));
  assert_eq!(handle.state_name().map(|state| state.value), Some(2));
}

#[test]
fn install_runs_the_cloner_before_publishing() {
  let (handle, _state, _data) = installed(1, 10);
  let next_state = Reading::new(3);
  let next_data = Reading::new(30);
  let seen = slot();
  let (reader, written) = (handle.clone(), seen.clone());
  next_state.arm(move || *written.lock() = Some(reader.state_data().map(|data| data.value)));

  let writer = handle.clone();
  returns(move || writer.install(Some((&next_state, &next_data)), cloner()));

  assert_eq!(*seen.lock(), Some(Some(10)), "the state's clone reads the snapshot installed before it");
  assert_eq!(handle.state_name().map(|state| state.value), Some(3));
}

#[test]
fn install_runs_the_data_cloner_outside_the_lock() {
  let (handle, _state, _data) = installed(1, 10);
  let next_state = Reading::new(3);
  let next_data = Reading::new(30);
  let seen = slot();
  let (reader, written) = (handle.clone(), seen.clone());
  next_data.arm(move || {
    *written.lock() = Some((reader.state_name().map(|state| state.value), reader.state_data().map(|data| data.value)))
  });

  let writer = handle.clone();
  returns(move || writer.install(Some((&next_state, &next_data)), cloner()));

  assert_eq!(*seen.lock(), Some((Some(1), Some(10))), "the data cloner reads the snapshot installed before it");
  assert_eq!(handle.state_data().map(|data| data.value), Some(30));
}

#[test]
fn write_snapshot_drops_the_replaced_snapshot_outside_the_lock() {
  let (handle, state, data) = installed(1, 10);
  let seen = slot();
  let (reader, written) = (handle.clone(), seen.clone());
  state.arm_drop(move || *written.lock() = Some(reader.state_name().map(|state| state.value)));
  let seen_data = slot();
  let (reader, written) = (handle.clone(), seen_data.clone());
  data.arm_drop(move || *written.lock() = Some(reader.state_data().map(|data| data.value)));
  let shared = Arc::downgrade(&handle.shared);

  let writer = handle.clone();
  returns(move || writer.write_snapshot(&Reading::new(2), &Reading::new(20)));

  assert_eq!(*seen.lock(), Some(Some(2)), "the replaced state's drop reads the new snapshot");
  assert_eq!(*seen_data.lock(), Some(Some(20)), "the replaced data's drop reads the new snapshot");
  drop((handle, state, data));
  assert_released(&shared);
}

#[test]
fn install_drops_the_replaced_snapshot_outside_the_lock() {
  let (handle, state, _data) = installed(1, 10);
  let seen = slot();
  let (reader, written) = (handle.clone(), seen.clone());
  state.arm_drop(move || *written.lock() = Some(reader.state_name().map(|state| state.value)));

  let writer = handle.clone();
  returns(move || writer.install(Some((&Reading::new(3), &Reading::new(30))), cloner()));

  assert_eq!(*seen.lock(), Some(Some(3)), "the replaced state's drop reads the installed snapshot");
}

#[test]
fn set_state_names_drops_the_replaced_names_outside_the_lock() {
  let (handle, _state, _data) = installed(1, 10);
  let named = Reading::new(1);
  handle.set_state_names(vec![named.clone()]);
  let seen = slot();
  let (reader, written) = (handle.clone(), seen.clone());
  named.arm_drop(move || *written.lock() = Some(reader.has_state_function(&Reading::new(2))));

  let writer = handle.clone();
  returns(move || writer.set_state_names(vec![Reading::new(2)]));

  assert_eq!(*seen.lock(), Some(true), "the replaced name's drop reads the new names");
}

#[test]
fn has_state_function_returns_when_the_state_eq_reads_the_handle() {
  let (handle, _state, _data) = installed(1, 10);
  handle.set_state_names(vec![Reading::new(1), Reading::new(2)]);
  let asked = Reading::new(2);
  let seen = slot();
  let (reader, written) = (handle.clone(), seen.clone());
  asked.arm(move || *written.lock() = Some(reader.state_name().map(|state| state.value)));

  let found = returns(move || handle.has_state_function(&asked));

  assert!(found);
  assert_eq!(*seen.lock(), Some(Some(1)));
}
