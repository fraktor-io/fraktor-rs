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

//! The queue through which the producers of a hub reach it (`Hub.scala:228-358`).

use core::mem;

use portable_atomic::{AtomicU64, Ordering};

use super::{hub_event::HubEvent, producer_command::ProducerCommand};
use crate::kernel::{
  buffer::{release, ElementBuffer},
  stage::callback::AsyncCallback,
  sync::LockCell,
};

/// Whether the hub still reads its queue.
///
/// A closed queue holds nothing, so an element that comes too late goes at once, also when it holds a
/// sink of this hub.
enum QueueState<T> {
  Open(OpenQueue<T>),
  Closed,
}

struct OpenQueue<T> {
  events: ElementBuffer<HubEvent<T>>,
  elements: usize,
  draining: bool,
  /// The hub has found the queue empty and waits for the next event.
  needs_wakeup: bool,
  wakeup: Option<AsyncCallback<()>>,
}

impl<T> QueueState<T> {
  const fn open(&mut self) -> Option<&mut OpenQueue<T>> {
    match self {
      | Self::Open(queue) => Some(queue),
      | Self::Closed => None,
    }
  }
}

impl<T> OpenQueue<T> {
  /// Whether a new producer can join while `max_total_buffer_size` limits the elements that wait.
  const fn admits(&self, max_total_buffer_size: usize) -> bool {
    !self.draining && (max_total_buffer_size == 0 || self.elements < max_total_buffer_size)
  }
}

pub(super) struct HubQueue<T> {
  state: LockCell<QueueState<T>>,
  /// From this many elements on the hub refuses new producers. Zero is no limit.
  max_total_buffer_size: usize,
  next_id: AtomicU64,
}

impl<T> HubQueue<T> {
  pub(super) fn new(max_total_buffer_size: usize) -> Self {
    let open =
      OpenQueue { events: ElementBuffer::new(), elements: 0, draining: false, needs_wakeup: false, wakeup: None };
    Self { state: LockCell::new(QueueState::Open(open)), max_total_buffer_size, next_id: AtomicU64::new(0) }
  }

  /// Sets how a producer wakes the hub.
  pub(super) fn set_wakeup(&self, wakeup: AsyncCallback<()>) {
    self.state.with(|state| {
      if let Some(queue) = state.open() {
        queue.wakeup = Some(wakeup);
      }
    });
  }

  pub(super) fn next_id(&self) -> u64 {
    self.next_id.fetch_add(1, Ordering::Relaxed)
  }

  /// Registers a producer, and returns whether the hub takes it on (`preStart`, `Hub.scala:384-400`).
  pub(super) fn register(&self, id: u64, callback: AsyncCallback<ProducerCommand>) -> bool {
    self.send(HubEvent::Register { id, callback })
  }

  /// Sends `event` to the hub (`enqueue`), and returns whether the hub takes it. A hub that has ended
  /// takes nothing. An event that it does not take is dropped outside the lock.
  pub(super) fn send(&self, event: HubEvent<T>) -> bool {
    let mut event = Some(event);
    let wakeup = self.state.with(|state| {
      let queue = state.open()?;
      if matches!(event, Some(HubEvent::Register { .. })) && !queue.admits(self.max_total_buffer_size) {
        return None;
      }
      queue.elements += usize::from(matches!(event, Some(HubEvent::Element { .. })));
      if let Some(event) = event.take() {
        queue.events.push_back(event);
      }
      if mem::take(&mut queue.needs_wakeup) {
        queue.wakeup.clone()
      } else {
        None
      }
    });
    if let Some(wakeup) = wakeup {
      wakeup.invoke(());
    }
    event.map(release).is_none()
  }

  /// Takes the next event. When there is none, the next event wakes the hub.
  pub(super) fn poll(&self) -> Option<HubEvent<T>> {
    self.state.with(|state| {
      let queue = state.open()?;
      let event = queue.events.pop_front();
      queue.elements -= usize::from(matches!(event, Some(HubEvent::Element { .. })));
      queue.needs_wakeup = event.is_none();
      event
    })
  }

  /// Refuses every later producer.
  pub(super) fn start_draining(&self) {
    self.state.with(|state| {
      if let Some(queue) = state.open() {
        queue.draining = true;
      }
    });
  }

  /// Whether the hub drains and has read every event.
  pub(super) fn is_drained(&self) -> bool {
    self.state.with(|state| state.open().is_some_and(|queue| queue.draining && queue.events.is_empty()))
  }

  /// Closes the queue and returns the events that the hub has not read.
  pub(super) fn close(&self) -> ElementBuffer<HubEvent<T>> {
    match self.state.with(|state| mem::replace(state, QueueState::Closed)) {
      | QueueState::Open(queue) => queue.events,
      | QueueState::Closed => ElementBuffer::new(),
    }
  }
}
