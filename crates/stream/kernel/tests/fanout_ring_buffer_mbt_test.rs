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

//! Replays Quint ring-buffer operations and fanout publisher signals.

extern crate fraktor_actor;

mod support {
  mod stream_mbt;

  pub(super) use stream_mbt::{load, mismatch};
}

use std::{
  collections::BTreeMap,
  sync::{
    atomic::{AtomicBool, AtomicUsize, Ordering},
    Arc, Mutex,
  },
};

use fraktor_stream_domain::buffer::BufferAllocationKind;
use fraktor_stream_kernel::kernel::{
  attributes::SubscriptionTimeoutMode,
  boundary::{FanoutPublisherBridge, Publisher, Subscriber, Subscription},
  buffer::{BufferFactory, ResizableMultiReaderRingBuffer, RingCursor},
  error::{StreamError, SubscriptionTimeoutError},
};
use serde::Deserialize;
use support::{load, mismatch};

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq)]
#[serde(rename_all = "camelCase")]
enum RingAction {
  Init,
  SelectBufferKind,
  SelectZeroSizeBuffer,
  BufWrite,
  BufWriteRejectedFull,
  BufAddSecondCursor,
  BufReadCursor1,
  BufReadCursor2,
  BufRemoveCursor1,
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct RingState {
  sel_kind: i32,
  sel_rejected: bool,
  cap: usize,
  read_ix: u64,
  write_ix: u64,
  c1_active: bool,
  c2_active: bool,
  c1_pos: u64,
  c2_pos: u64,
  expected_used: usize,
  expected_c1_rem: usize,
  expected_c2_rem: usize,
  full_write_checked: bool,
  full_write_accepted: bool,
}

struct Cursor(u64);

impl RingCursor for Cursor {
  fn cursor(&self) -> u64 {
    self.0
  }

  fn set_cursor(&mut self, index: u64) {
    self.0 = index;
  }
}

const FIRST: u8 = 1;
const SECOND: u8 = 2;

struct RingHarness {
  ring: ResizableMultiReaderRingBuffer<u32>,
  readers: BTreeMap<u8, Cursor>,
  next_element: u32,
  first_read: u32,
  second_read: u32,
  selection: Option<BufferAllocationKind>,
  full_write: Option<bool>,
}

impl RingHarness {
  fn new() -> Self {
    let ring = ResizableMultiReaderRingBuffer::new(2, 4).unwrap();
    let readers = BTreeMap::from([(FIRST, Cursor(0))]);
    let selection = BufferFactory::create::<u32>(16, 128).ok().map(|buffer| buffer.allocation_kind());
    Self { ring, readers, next_element: 1, first_read: 1, second_read: 0, selection, full_write: None }
  }

  fn apply(&mut self, action: RingAction) -> RingState {
    self.full_write = None;
    match action {
      | RingAction::Init => *self = Self::new(),
      | RingAction::SelectBufferKind => {
        self.selection = BufferFactory::create::<u32>(256, 128).ok().map(|buffer| buffer.allocation_kind());
      },
      | RingAction::SelectZeroSizeBuffer => {
        self.selection = BufferFactory::create::<u32>(0, 128).ok().map(|buffer| buffer.allocation_kind());
      },
      | RingAction::BufWrite => {
        assert!(self.ring.write(self.next_element, &mut self.readers), "write within ring capacity");
        self.next_element += 1;
      },
      | RingAction::BufWriteRejectedFull => {
        self.full_write = Some(self.ring.write(self.next_element, &mut self.readers))
      },
      | RingAction::BufAddSecondCursor => {
        let mut second = Cursor(0);
        self.ring.init_cursor(&mut second);
        self.readers.insert(SECOND, second);
        self.second_read = self.next_element - u32::try_from(self.ring.len()).expect("bounded ring length");
      },
      | RingAction::BufReadCursor1 => {
        assert_eq!(self.ring.read(FIRST, &mut self.readers).expect("read first cursor"), self.first_read);
        self.first_read += 1;
      },
      | RingAction::BufReadCursor2 => {
        assert_eq!(self.ring.read(SECOND, &mut self.readers).expect("read second cursor"), self.second_read);
        self.second_read += 1;
      },
      | RingAction::BufRemoveCursor1 => {
        let removed = self.readers.remove(&FIRST).expect("first cursor");
        self.ring.on_cursor_removed(&removed, &mut self.readers);
      },
    }
    self.observe()
  }

  fn observe(&self) -> RingState {
    let (first, second) = (self.readers.get(&FIRST), self.readers.get(&SECOND));
    RingState {
      sel_kind: match self.selection {
        | None => -1,
        | Some(BufferAllocationKind::Bounded) => 1,
        | Some(BufferAllocationKind::PowerOfTwoFixed | BufferAllocationKind::ModuloFixed) => 0,
      },
      sel_rejected: self.selection.is_none(),
      cap: self.ring.capacity(),
      read_ix: self.ring.read_ix(),
      write_ix: self.ring.write_ix(),
      c1_active: first.is_some(),
      c2_active: second.is_some(),
      c1_pos: first.map_or(0, RingCursor::cursor),
      c2_pos: second.map_or(0, RingCursor::cursor),
      expected_used: self.ring.len(),
      expected_c1_rem: first.map_or(0, |cursor| self.ring.remaining_for(cursor)),
      expected_c2_rem: second.map_or(0, |cursor| self.ring.remaining_for(cursor)),
      full_write_checked: self.full_write.is_some(),
      full_write_accepted: self.full_write.unwrap_or_default(),
    }
  }
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq)]
#[serde(rename_all = "camelCase")]
enum PublisherAction {
  Init,
  InitWarnPublisher,
  FanoutSubscribe,
  FanoutSubscribeWithDemand,
  FanoutCancelSub,
  BufWrite,
  FanoutUpstreamComplete,
  BufReadCursor1,
  BufReadCursor2,
  FanoutUpstreamFail,
  FanoutTimeoutWarn,
  FanoutTimeoutCancel,
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct PublisherState {
  expected_used: usize,
  sub_count: usize,
  stage_state: i32,
  late_sub_outcome: i32,
  timeout_event: i32,
  during_subscribe_deliveries: usize,
}

#[derive(Default)]
struct RecordingSubscriber {
  items: Mutex<Vec<u32>>,
  completed: Mutex<bool>,
  error: Mutex<Option<StreamError>>,
  sub: Mutex<Option<Arc<dyn Subscription>>>,
  request_on_subscribe: bool,
  inside_subscribe: AtomicBool,
  during_subscribe_deliveries: AtomicUsize,
}

impl RecordingSubscriber {
  fn subscription(&self) -> Arc<dyn Subscription> {
    self.sub.lock().unwrap().as_ref().expect("on_subscribe callback").clone()
  }

  fn terminal(&self) -> i32 {
    match (*self.completed.lock().unwrap(), self.error.lock().unwrap().is_some()) {
      | (false, false) => 0,
      | (true, false) => 1,
      | (false, true) => 2,
      | (true, true) => panic!("subscriber received conflicting terminal signals"),
    }
  }
}

impl Subscriber<u32> for RecordingSubscriber {
  fn on_subscribe(&self, subscription: Arc<dyn Subscription>) -> Result<(), StreamError> {
    assert!(self.sub.lock().unwrap().replace(subscription).is_none(), "duplicate on_subscribe");
    if self.request_on_subscribe {
      self.inside_subscribe.store(true, Ordering::SeqCst);
      self.subscription().request(1)?;
      self.inside_subscribe.store(false, Ordering::SeqCst);
    }
    Ok(())
  }

  fn on_next(&self, element: u32) -> Result<(), StreamError> {
    if self.inside_subscribe.load(Ordering::SeqCst) {
      self.during_subscribe_deliveries.fetch_add(1, Ordering::SeqCst);
    }
    self.items.lock().unwrap().push(element);
    Ok(())
  }

  fn on_error(&self, error: StreamError) -> Result<(), StreamError> {
    assert!(self.error.lock().unwrap().replace(error).is_none(), "duplicate on_error");
    Ok(())
  }

  fn on_complete(&self) -> Result<(), StreamError> {
    let mut completed = self.completed.lock().unwrap();
    assert!(!*completed, "duplicate on_complete");
    *completed = true;
    Ok(())
  }
}

struct PublisherHarness {
  bridge: Arc<FanoutPublisherBridge<u32>>,
  subscribers: [Option<Arc<RecordingSubscriber>>; 2],
  upstream_completed: bool,
  late_sub_outcome: i32,
  timeout_event: i32,
  during_subscribe_deliveries: usize,
}

impl PublisherHarness {
  fn new(mode: SubscriptionTimeoutMode) -> Self {
    let bridge = FanoutPublisherBridge::new(2, 4, mode).unwrap();
    Self {
      bridge,
      subscribers: [None, None],
      upstream_completed: false,
      late_sub_outcome: 0,
      timeout_event: 0,
      during_subscribe_deliveries: 0,
    }
  }

  fn apply(&mut self, action: PublisherAction) -> PublisherState {
    match action {
      | PublisherAction::Init => *self = Self::new(SubscriptionTimeoutMode::Cancel),
      | PublisherAction::InitWarnPublisher => *self = Self::new(SubscriptionTimeoutMode::Warn),
      | PublisherAction::FanoutSubscribe => self.subscribe(false),
      | PublisherAction::FanoutSubscribeWithDemand => self.subscribe(true),
      | PublisherAction::FanoutCancelSub => {
        self
          .subscribers
          .iter_mut()
          .rev()
          .find_map(Option::take)
          .expect("subscriber to cancel")
          .subscription()
          .cancel()
          .expect("cancel");
      },
      | PublisherAction::BufWrite => assert!(self.bridge.push_upstream(7)),
      | PublisherAction::FanoutUpstreamComplete => {
        self.bridge.complete_upstream();
        self.upstream_completed = true;
      },
      | PublisherAction::BufReadCursor1 => self.request_one(0),
      | PublisherAction::BufReadCursor2 => self.request_one(1),
      | PublisherAction::FanoutUpstreamFail => self.bridge.fail_upstream(StreamError::from_message("upstream-boom")),
      | PublisherAction::FanoutTimeoutWarn | PublisherAction::FanoutTimeoutCancel => {
        self.bridge.on_subscription_timeout();
        self.timeout_event = if self.bridge.warn_count() == 1 { 2 } else { i32::from(self.bridge.is_stage_failed()) };
      },
    }
    for slot in &mut self.subscribers {
      if slot.as_ref().is_some_and(|subscriber| subscriber.terminal() != 0) {
        *slot = None;
      }
    }
    PublisherState {
      expected_used: self.bridge.buffered_len(),
      sub_count: self.bridge.subscriber_count(),
      stage_state: if self.bridge.is_stage_failed() { 2 } else { i32::from(self.bridge.is_stage_completed()) },
      late_sub_outcome: self.late_sub_outcome,
      timeout_event: self.timeout_event,
      during_subscribe_deliveries: self.during_subscribe_deliveries,
    }
  }

  fn subscribe(&mut self, request_on_subscribe: bool) {
    let subscriber = Arc::new(RecordingSubscriber { request_on_subscribe, ..RecordingSubscriber::default() });
    self.bridge.subscribe(subscriber.clone()).expect("subscribe");
    drop(subscriber.subscription());
    self.late_sub_outcome = subscriber.terminal();
    self.during_subscribe_deliveries += subscriber.during_subscribe_deliveries.load(Ordering::SeqCst);
    if request_on_subscribe {
      assert_eq!(*subscriber.items.lock().unwrap(), [7]);
    }
    if self.timeout_event == 1 && self.late_sub_outcome == 2 {
      let error = subscriber.error.lock().unwrap();
      assert!(error.as_ref().and_then(|error| error.downcast_ref::<SubscriptionTimeoutError>()).is_some());
    }
    if self.late_sub_outcome == 0 {
      let slot = self.subscribers.iter_mut().find(|slot| slot.is_none()).expect("vacant subscriber slot");
      *slot = Some(subscriber);
    }
  }

  fn request_one(&self, index: usize) {
    let subscriber = self.subscribers[index].as_ref().expect("active subscriber");
    subscriber.subscription().request(1).expect("request");
    assert_eq!(*subscriber.items.lock().unwrap(), [7]);
    assert_eq!(subscriber.terminal(), i32::from(self.upstream_completed));
  }
}

#[test]
fn fanout_ring_buffer_runs_replay() {
  for (run, rows) in load(include_str!("fanout_ring_buffer_traces.json")) {
    let mut harness = RingHarness::new();
    assert_eq!(mismatch(&rows, |action| harness.apply(action)), None, "{run}");
  }
  for (run, rows) in load(include_str!("fanout_publisher_traces.json")) {
    let mut harness = PublisherHarness::new(SubscriptionTimeoutMode::Cancel);
    assert_eq!(mismatch(&rows, |action| harness.apply(action)), None, "{run}");
  }
}

#[test]
fn fanout_ring_buffer_rejects_broken_modes() {
  let full = load(include_str!("fanout_ring_buffer_accept_full_write_traces.json"));
  let mut ring = RingHarness::new();
  let diff = mismatch(&full["ringBufferRejectsWriteWhenFullTest"], |action| ring.apply(action))
    .expect("accepting a write to a full ring must diverge");
  assert_eq!((diff.step, diff.action, diff.actual.full_write_accepted), (6, RingAction::BufWriteRejectedFull, false));
  assert_eq!(diff.expected, RingState { full_write_accepted: true, ..diff.actual });

  let late = load(include_str!("fanout_publisher_late_failure_completes_traces.json"));
  let mut fanout = PublisherHarness::new(SubscriptionTimeoutMode::Cancel);
  let diff = mismatch(&late["fanoutUpstreamFailLateSubscriberTest"], |action| fanout.apply(action))
    .expect("completing a late subscriber after failure must diverge");
  assert_eq!((diff.step, diff.action, diff.actual.late_sub_outcome), (3, PublisherAction::FanoutSubscribe, 2));
  assert_eq!(diff.expected, PublisherState { late_sub_outcome: 1, ..diff.actual });

  let reentrant = load(include_str!("fanout_publisher_reentrant_delivery_traces.json"));
  let mut fanout = PublisherHarness::new(SubscriptionTimeoutMode::Cancel);
  let diff = mismatch(&reentrant["fanoutRequestFromOnSubscribeTest"], |action| fanout.apply(action))
    .expect("delivery during on_subscribe must diverge");
  assert_eq!(
    (diff.step, diff.action, diff.actual.during_subscribe_deliveries),
    (2, PublisherAction::FanoutSubscribeWithDemand, 0)
  );
  assert_eq!(diff.expected, PublisherState { during_subscribe_deliveries: 1, ..diff.actual });
}
