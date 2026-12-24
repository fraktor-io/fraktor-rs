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

//! The sink stage of a hub (`BroadcastSinkLogic`, `Hub.scala:582-870`).

use alloc::boxed::Box;

use fraktor_actor_kernel::kernel::{
  actor::scheduler::{InlineTaskExecutor, TaskExecutor},
  pattern::detached::DetachedFuture,
};

use super::{
  consumer_event::ConsumerEvent,
  consumer_wheel::ConsumerWheel,
  hub_event::HubEvent,
  ring::{Ring, RingSlot, SharedRing, FIRST_OFFSET},
};
use crate::kernel::{
  error::{StreamDetachedError, StreamError},
  hub::hub_consumer::HubConsumer,
  operators::SharedCore,
  shape::InletId,
  stage::{InHandler, StageContext, StageLogic},
  sync::Arc,
};

const IN: InletId = InletId::new(0);

/// How a hub was configured.
#[derive(Clone, Copy)]
pub(super) struct HubSettings {
  pub(super) start_after: usize,
  pub(super) buffer_size: u32,
}

impl HubSettings {
  /// Half of the buffer, rounded up: how much a consumer reads before it reports its progress.
  pub(super) const fn demand_threshold(self) -> u32 {
    self.buffer_size.div_ceil(2)
  }
}

struct HubCore<T> {
  settings: HubSettings,
  shared: Arc<SharedRing<T>>,
  ring: Arc<Ring<T>>,
  wheel: ConsumerWheel,
  active_consumers: usize,
  /// The offset of the slowest consumer, as far as the hub knows.
  head: u32,
  initialized: bool,
  executor: Option<Arc<dyn TaskExecutor>>,
}

/// Installs the hub on `logic` and returns what its sources share with it.
pub(super) fn install<T: Send + Sync + 'static>(
  logic: &mut StageLogic,
  settings: HubSettings,
  executor: Option<Arc<dyn TaskExecutor>>,
) -> Arc<SharedRing<T>> {
  let ring = Arc::new(Ring::new(settings.buffer_size));
  let shared = Arc::new(SharedRing::new(ring.clone()));
  let core = SharedCore::new(
    HubCore {
      settings,
      shared: shared.clone(),
      ring,
      wheel: ConsumerWheel::new(settings.buffer_size),
      active_consumers: 0,
      head: FIRST_OFFSET,
      initialized: false,
      executor,
    },
    "BroadcastHub",
  );
  let on_event = core.clone();
  let callback = logic.async_callback(move |cx, event| on_event.run(|hub| hub.on_event(event, cx)));
  let started = shared.clone();
  logic.set_pre_start(move |cx| {
    cx.set_keep_going(true);
    started.started(&callback);
    if settings.start_after == 0 {
      cx.pull(IN).map_err(StreamError::from_protocol)?;
    }
    Ok(())
  });
  let stopped = core.clone();
  logic.set_post_stop_fallible(move || {
    stopped.run(|hub| {
      hub.post_stop();
      Ok(())
    })
  });
  logic.set_in_handler(0, Box::new(HubInHandler(core)));
  shared
}

struct HubInHandler<T>(SharedCore<HubCore<T>>);

impl<T: Send + Sync + 'static> InHandler for HubInHandler<T> {
  fn on_push(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    let element = cx.grab::<T>(IN)?;
    self.0.run(|hub| {
      hub.publish(RingSlot::Element(Arc::new(element)));
      if hub.is_full() {
        return Ok(());
      }
      cx.pull(IN).map_err(StreamError::from_protocol)
    })
  }

  // The completion marker takes a slot of the ring, so a full hub completes after the next slot
  // became free.
  fn on_upstream_finish(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    self.0.run(|hub| {
      if !hub.is_full() {
        hub.complete(cx);
      }
      Ok(())
    })
  }

  // The attached consumers hear of the failure from `post_stop`.
  fn on_upstream_failure(&mut self, cx: &mut StageContext<'_>, error: StreamError) -> Result<(), StreamError> {
    self.0.run(|hub| {
      hub.close(Some(error.clone()));
      cx.fail_stage(error);
      Ok(())
    })
  }
}

impl<T: Send + Sync + 'static> HubCore<T> {
  fn on_event(&mut self, event: HubEvent, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    match event {
      | HubEvent::RegistrationPending => self.register_pending(cx),
      | HubEvent::Advance { id, previous } => {
        if let Some(consumer) = self.wheel.remove(id, previous) {
          self.wheel.add(consumer, previous.wrapping_add(self.settings.demand_threshold()));
        }
        self.check_unblock(previous, cx)
      },
      | HubEvent::NeedWakeup { id, previous, current } => {
        if let Some(consumer) = self.wheel.remove(id, previous) {
          let callback = consumer.callback.clone();
          self.wheel.add(consumer, current);
          if current != self.ring.tail() {
            callback.invoke(ConsumerEvent::Wakeup);
          }
        }
        self.check_unblock(previous, cx)
      },
      | HubEvent::Unregister { id, previous, last } => self.unregister(id, previous, last, cx),
    }
  }

  fn register_pending(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    for consumer in self.shared.take_registrations() {
      self.attach(consumer);
    }
    if self.active_consumers >= self.settings.start_after {
      self.initialized = true;
    }
    self.try_pull(cx)
  }

  /// Lets `consumer` read from the head on. A consumer that stopped before it heard of that cannot
  /// unregister itself, so the hub does it.
  fn attach(&mut self, consumer: HubConsumer<ConsumerEvent>) {
    let (id, start_from) = (consumer.id, self.head);
    let callback = consumer.callback.clone();
    self.active_consumers += 1;
    self.wheel.add(consumer, start_from);
    let initialized = callback.invoke_with_feedback(ConsumerEvent::Initialize(start_from));
    let shared = self.shared.clone();
    let dispatcher =
      self.executor.clone().unwrap_or_else(|| Arc::from(Box::new(InlineTaskExecutor::new()) as Box<dyn TaskExecutor>));
    drop(DetachedFuture::start(
      async move {
        let Err(error) = initialized.await else {
          return;
        };
        if error.downcast_ref::<StreamDetachedError>().is_some() {
          shared.tell_hub(HubEvent::Unregister { id, previous: start_from, last: start_from });
        }
      },
      dispatcher,
    ));
  }

  fn unregister(&mut self, id: u64, previous: u32, last: u32, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    if self.wheel.remove(id, previous).is_some() {
      self.active_consumers -= 1;
    }
    if self.active_consumers > 0 {
      return self.check_unblock(previous, cx);
    }
    if cx.is_closed_in(IN) {
      cx.complete_stage();
      return Ok(());
    }
    if self.head == last {
      return Ok(());
    }
    // The next consumer does not see what the last one has read.
    let read = last.wrapping_sub(self.head).min(self.settings.buffer_size);
    for step in 0..read {
      self.ring.clear(self.head.wrapping_add(step));
    }
    self.head = last;
    self.try_pull(cx)
  }

  fn try_pull(&self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    if self.initialized && !cx.is_closed_in(IN) && !cx.has_been_pulled(IN) && !self.is_full() {
      cx.pull(IN).map_err(StreamError::from_protocol)?;
    }
    Ok(())
  }

  /// Whether the slowest consumer is a whole buffer behind.
  fn is_full(&self) -> bool {
    self.ring.tail().wrapping_sub(self.head) == self.settings.buffer_size
  }

  /// Continues with upstream, or with the completion that waited for room, if the consumer that
  /// left the offset `left` was what held the hub back.
  fn check_unblock(&mut self, left: u32, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    if !self.advance_head(left) {
      return Ok(());
    }
    if cx.is_closed_in(IN) {
      self.complete(cx);
      return Ok(());
    }
    self.try_pull(cx)
  }

  fn advance_head(&mut self, left: u32) -> bool {
    if left != self.head {
      return false;
    }
    let tail = self.ring.tail();
    while self.head != tail && self.wheel.is_empty_at(self.head) {
      self.ring.clear(self.head);
      self.head = self.head.wrapping_add(1);
    }
    self.head != left
  }

  /// Publishes `slot`, and then wakes the consumers that wait for it.
  fn publish(&self, slot: RingSlot<T>) {
    let offset = self.ring.tail();
    self.ring.publish(slot);
    self.wheel.wake(offset);
  }

  /// Puts the completion marker behind the last element, and ends when nobody has to read it.
  fn complete(&self, cx: &mut StageContext<'_>) {
    self.publish(RingSlot::Completed);
    if self.active_consumers == 0 {
      cx.complete_stage();
    }
  }

  /// Refuses later consumers, tells the waiting ones, and returns how the hub has ended.
  fn close(&self, failure: Option<StreamError>) -> Option<StreamError> {
    let (registrations, end) = self.shared.close(failure);
    for consumer in registrations {
      consumer.callback.invoke(ConsumerEvent::HubCompleted(end.clone()));
    }
    end
  }

  fn post_stop(&self) {
    let end = self.close(None);
    self.wheel.tell_all_completed(end.as_ref());
  }
}
