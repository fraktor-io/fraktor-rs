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

//! The snapshot's own `Clone` and `Drop` may read the same handle and
//! return (#1285). Pekko's `TestActorRef.underlyingActor` reads the actor's
//! field without a lock, so the value's code may read it again.

use crate::kernel::tests::dilated;
use alloc::boxed::Box;
use core::time::Duration;
use std::sync::mpsc;
use std::thread;

use super::ActorHandle;
use crate::kernel::actor::receive_timeout::ReceiveTimeoutSetting;
use crate::kernel::sync::Arc;

const RETURN_TIMEOUT: Duration = Duration::from_secs(5);

/// A snapshot whose `Clone` reads the handle it sits in, once.
struct Reading {
  value: u32,
  handle: Arc<spin::Mutex<Option<ActorHandle>>>,
  seen: Arc<spin::Mutex<Option<u64>>>,
}

impl Clone for Reading {
  fn clone(&self) -> Self {
    let handle = self.handle.lock().take();
    if let Some(handle) = handle {
      *self.seen.lock() = Some(handle.processed_sequence());
    }
    Self { value: self.value, handle: Arc::clone(&self.handle), seen: Arc::clone(&self.seen) }
  }
}

/// The probe number and the snapshot a `DropReading` read.
type DropSeen = Arc<spin::Mutex<Option<(u64, Option<u32>)>>>;

/// A snapshot whose `Drop` reads the handle it sat in, once: the probe
/// number and the snapshot that replaced it.
struct DropReading {
  handle: Arc<spin::Mutex<Option<ActorHandle>>>,
  seen: DropSeen,
}

impl Drop for DropReading {
  fn drop(&mut self) {
    let handle = self.handle.lock().take();
    if let Some(handle) = handle {
      *self.seen.lock() = Some((handle.processed_sequence(), handle.read_snapshot::<u32>()));
    }
  }
}

/// Runs `call` on a thread of its own, failing the test when it spins on
/// the handle's lock instead of returning.
fn returns<T: Send + 'static>(call: impl FnOnce() -> T + Send + 'static) -> T {
  let (tx, rx) = mpsc::channel();
  thread::spawn(move || {
    let _sent = tx.send(call());
  });
  rx.recv_timeout(dilated(RETURN_TIMEOUT)).expect("the handle did not return while the snapshot read it")
}

#[test]
fn read_snapshot_returns_when_the_snapshot_clone_reads_the_handle() {
  let handle = ActorHandle::new();
  let seen = Arc::new(spin::Mutex::new(None));
  let reading = Reading { value: 73, handle: Arc::new(spin::Mutex::new(None)), seen: Arc::clone(&seen) };
  let armed = Arc::clone(&reading.handle);
  handle.note_probe(4, Some(Box::new(reading)), ReceiveTimeoutSetting::Undefined);
  *armed.lock() = Some(handle.clone());

  let shared = Arc::downgrade(&handle.shared);

  let reader = handle.clone();
  let read = returns(move || reader.read_snapshot::<Reading>().map(|snapshot| snapshot.value));

  assert_eq!(read, Some(73));
  assert_eq!(*seen.lock(), Some(4));
  drop(handle);
  assert!(shared.upgrade().is_none(), "the snapshot kept the handle's state alive");
}

#[test]
fn note_probe_drops_the_replaced_snapshot_outside_the_lock() {
  let handle = ActorHandle::new();
  let seen = Arc::new(spin::Mutex::new(None));
  let armed = Arc::new(spin::Mutex::new(None));
  let replaced = DropReading { handle: Arc::clone(&armed), seen: Arc::clone(&seen) };
  handle.note_probe(1, Some(Box::new(replaced)), ReceiveTimeoutSetting::Undefined);
  *armed.lock() = Some(handle.clone());

  let writer = handle.clone();
  returns(move || writer.note_probe(2, Some(Box::new(7_u32)), ReceiveTimeoutSetting::Undefined));

  assert_eq!(*seen.lock(), Some((2, Some(7))), "the replaced snapshot's drop reads the new probe and snapshot");
  assert_eq!(handle.read_snapshot::<u32>(), Some(7));
}
