// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2016-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! The delivery stage frees payloads only outside the section of its lock.

use alloc::{boxed::Box, vec::Vec};
use core::sync::atomic::{AtomicBool, Ordering};

use fraktor_actor_kernel::kernel::sync::{Arc, SpinLockFactory};
use fraktor_actor_port::sync::{LockFactory, RawLock};
use fraktor_remote_kernel_domain::system_message::{
  ReplyKind::{Ack, Nack},
  SeqNo,
};

use super::State;
use crate::kernel::{
  sync::LockCell,
  system_message::{delivery::SystemMessageDelivery, SystemMessageReply},
};

/// Reports whether one of its sections runs.
struct WatchedLock {
  lock: Box<dyn RawLock>,
  held: Arc<AtomicBool>,
}

// SAFETY: the wrapped lock runs the section once and alone; only a flag is set around it.
unsafe impl RawLock for WatchedLock {
  fn lock(&self, section: &mut dyn FnMut()) {
    self.lock.lock(&mut || self.watch(section));
  }

  fn try_lock(&self, section: &mut dyn FnMut()) -> bool {
    self.lock.try_lock(&mut || self.watch(section))
  }
}

impl WatchedLock {
  fn watch(&self, section: &mut dyn FnMut()) {
    self.held.store(true, Ordering::SeqCst);
    section();
    self.held.store(false, Ordering::SeqCst);
  }
}

/// Notes at its destruction whether the lock was held.
struct Payload {
  held: Arc<AtomicBool>,
  freed: Arc<LockCell<Vec<bool>>>,
}

impl Drop for Payload {
  fn drop(&mut self) {
    let held = self.held.load(Ordering::SeqCst);
    self.freed.with(|freed| freed.push(held));
  }
}

struct Fixture {
  state: LockCell<State<Payload>>,
  freed: Arc<LockCell<Vec<bool>>>,
}

impl Fixture {
  /// A stage whose two sent messages have no reply yet.
  fn new() -> Self {
    let held = Arc::new(AtomicBool::new(false));
    let freed = Arc::new(LockCell::new(SpinLockFactory.new_lock(), Vec::new()));
    let state = State { delivery: SystemMessageDelivery::new(None, 2, 0, u32::MAX), attached: true, last_ack: 0 };
    let lock = WatchedLock { lock: SpinLockFactory.new_lock(), held: held.clone() };
    let state = LockCell::new(Box::new(lock), state);
    for _ in 0..2 {
      let payload = Arc::new(Payload { held: held.clone(), freed: freed.clone() });
      drop(state.with(|s| s.delivery.push_system(payload, true)));
    }
    Self { state, freed }
  }

  /// Queues both messages for resend, so that their copies outlive the acknowledgement.
  fn queue_resend(self) -> Self {
    assert!(self.state.with(|s| s.delivery.resend_tick()));
    self
  }

  /// For every freed payload, whether the lock was held.
  fn freed(&self) -> Vec<bool> {
    self.freed.with(|freed| freed.clone())
  }
}

#[test]
fn acknowledged_prefix_is_freed_outside_the_lock() {
  let f = Fixture::new();
  assert_eq!(State::apply_reply(&f.state, SystemMessageReply::new(Nack, 9, SeqNo::new(1)), 1), (false, false));
  assert_eq!(f.freed(), [false]);
  assert_eq!(State::apply_reply(&f.state, SystemMessageReply::new(Ack, 9, SeqNo::new(2)), 2), (true, false));
  assert_eq!(f.freed(), [false, false]);
}

#[test]
fn last_reply_of_a_draining_stage_frees_resend_copies_outside_the_lock() {
  let f = Fixture::new().queue_resend();
  assert!(!State::finish(&f.state));
  assert_eq!(State::apply_reply(&f.state, SystemMessageReply::new(Ack, 9, SeqNo::new(2)), 1), (true, true));
  assert_eq!(f.freed(), [false, false]);
}

#[test]
fn upstream_finish_frees_acknowledged_resend_copies_outside_the_lock() {
  let f = Fixture::new().queue_resend();
  State::apply_reply(&f.state, SystemMessageReply::new(Ack, 9, SeqNo::new(2)), 1);
  assert!(f.freed().is_empty());
  assert!(State::finish(&f.state));
  assert_eq!(f.freed(), [false, false]);
}

#[test]
fn stop_frees_acknowledged_resend_copies_outside_the_lock() {
  let f = Fixture::new().queue_resend();
  State::apply_reply(&f.state, SystemMessageReply::new(Ack, 9, SeqNo::new(1)), 1);
  let (_, pending) = State::step(&f.state, |d, released| d.stop_into(released));
  assert_eq!((pending.len(), f.freed()), (1, [false].into()));
  drop(pending);
  assert_eq!(f.freed(), [false, false]);
}

#[test]
fn a_new_incarnation_frees_queued_copies_outside_the_lock() {
  let f = Fixture::new().queue_resend();
  State::apply_reply(&f.state, SystemMessageReply::new(Ack, 9, SeqNo::new(1)), 1);
  let ((), pending) = State::step(&f.state, |d, released| d.observe_incarnation_into(2, released));
  assert_eq!((pending.len(), f.freed()), (1, [false].into()));
}

#[test]
fn a_resend_for_a_new_incarnation_frees_queued_copies_outside_the_lock() {
  let f = Fixture::new().queue_resend();
  State::apply_reply(&f.state, SystemMessageReply::new(Ack, 9, SeqNo::new(2)), 1);
  let (taken, pending) = State::step(&f.state, |d, released| d.resend_into(2, released));
  assert_eq!((taken.is_some(), pending.len(), f.freed()), (true, 0, [false].into()));
}

#[test]
fn a_clear_notice_frees_queued_copies_outside_the_lock() {
  let f = Fixture::new().queue_resend();
  State::apply_reply(&f.state, SystemMessageReply::new(Ack, 9, SeqNo::new(1)), 1);
  let (cleared, pending) = State::step(&f.state, |d, released| d.clear_into(1, 1, released));
  assert_eq!((cleared, pending.len(), f.freed()), (true, 1, [false].into()));
}
