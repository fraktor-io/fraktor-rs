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

//! The sink stage of a hub (`PartitionSinkLogic`, `Hub.scala:1293-1489`).

use alloc::{boxed::Box, collections::BTreeSet, vec::Vec};
use core::mem;

use fraktor_stream_domain::hub::PartitionIntake;

use super::{
  consumer_event::ConsumerEvent,
  consumer_info::{unknown_consumer, ConsumerInfo},
  consumer_queues::{ConsumerQueues, Queued, SharedQueues},
  hub_event::HubEvent,
  partition_hub::Partitioner,
};
use crate::kernel::{
  buffer::{release, ElementBuffer},
  error::StreamError,
  hub::hub_consumer::HubConsumer,
  operators::SharedCore,
  shape::InletId,
  stage::{InHandler, StageContext, StageLogic},
  sync::Arc,
};

const IN: InletId = InletId::new(0);

struct HubCore<T> {
  intake: PartitionIntake,
  partitioner: Partitioner<T>,
  shared: Arc<SharedQueues<T>>,
  queues: Arc<ConsumerQueues<T>>,
  /// The attached consumers in the order of their identifiers.
  consumers: Vec<HubConsumer<ConsumerEvent>>,
  needs_wakeup: BTreeSet<u64>,
  /// Elements that came while the partitioner had nobody to choose.
  pending: ElementBuffer<T>,
}

/// Installs the hub on `logic` and returns what its sources share with it.
pub(super) fn install<T: Send + 'static>(
  logic: &mut StageLogic,
  intake: PartitionIntake,
  partitioner: Partitioner<T>,
) -> Arc<SharedQueues<T>> {
  let queues = Arc::new(ConsumerQueues::new());
  let shared = Arc::new(SharedQueues::new(queues.clone()));
  let core = SharedCore::new(
    HubCore {
      intake,
      partitioner,
      shared: shared.clone(),
      queues,
      consumers: Vec::new(),
      needs_wakeup: BTreeSet::new(),
      pending: ElementBuffer::new(),
    },
    "PartitionHub",
  );
  let on_event = core.clone();
  let callback = logic.async_callback(move |cx, event| on_event.run(|hub| hub.on_event(event, cx)));
  let started = shared.clone();
  logic.set_pre_start(move |cx| {
    cx.set_keep_going(true);
    started.started(&callback);
    if intake.asks_at_once() {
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

impl<T: Send + 'static> InHandler for HubInHandler<T> {
  fn on_push(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    let element = cx.grab::<T>(IN)?;
    self.0.run(|hub| {
      hub.publish(element)?;
      if hub.intake.has_room(hub.buffered()) {
        cx.pull(IN).map_err(StreamError::from_protocol)?;
      }
      Ok(())
    })
  }

  // The hub goes on until the attached consumers have read what waits for them. Whoever comes later is
  // attached without a completion mark.
  fn on_upstream_finish(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    self.0.run(|hub| {
      if hub.consumers.is_empty() {
        cx.complete_stage();
        return Ok(());
      }
      let ids: Vec<u64> = hub.consumers.iter().map(|consumer| consumer.id).collect();
      for id in ids {
        hub.send(id, Queued::Completed)?;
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

impl<T: Send + 'static> HubCore<T> {
  fn on_event(&mut self, event: HubEvent, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    match event {
      | HubEvent::RegistrationPending => self.register_pending(cx),
      | HubEvent::NeedWakeup { id } => {
        // Something may have come for the consumer since it looked.
        if self.queues.size(id).is_some_and(|size| size > 0) {
          self.tell(id, ConsumerEvent::Wakeup);
          return Ok(());
        }
        self.needs_wakeup.insert(id);
        self.try_pull(cx)
      },
      | HubEvent::TryPull => self.try_pull(cx),
      | HubEvent::Unregister { id } => self.unregister(id, cx),
    }
  }

  fn register_pending(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    for consumer in self.shared.take_registrations() {
      self.queues.open(consumer.id);
      let callback = consumer.callback.clone();
      let place = self.consumers.partition_point(|other| other.id < consumer.id);
      self.consumers.insert(place, consumer);
      callback.invoke(ConsumerEvent::Initialize);
    }
    self.intake = self.intake.on_registrations(self.consumers.len());
    if self.intake.routes(self.consumers.len()) {
      let mut waiting = mem::take(&mut self.pending);
      while let Some(element) = waiting.pop_front() {
        self.publish(element)?;
      }
    }
    self.try_pull(cx)
  }

  /// Without a consumer nobody makes room, so the hub does not look for it.
  fn unregister(&mut self, id: u64, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    self.consumers.retain(|consumer| consumer.id != id);
    self.needs_wakeup.remove(&id);
    self.queues.close(id);
    if !self.consumers.is_empty() {
      return self.try_pull(cx);
    }
    if cx.is_closed_in(IN) {
      cx.complete_stage();
    }
    Ok(())
  }

  fn buffered(&self) -> usize {
    self.queues.total() + self.pending.len()
  }

  fn try_pull(&self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    if !cx.is_closed_in(IN) && !cx.has_been_pulled(IN) && self.intake.goes_on(self.buffered()) {
      cx.pull(IN).map_err(StreamError::from_protocol)?;
    }
    Ok(())
  }

  /// Sends `element` to the consumer that the partitioner chooses, or keeps it for the first consumer.
  fn publish(&mut self, element: T) -> Result<(), StreamError> {
    if !self.intake.routes(self.consumers.len()) {
      self.pending.push_back(element);
      return Ok(());
    }
    let queue_size = |id| self.queues.size(id);
    match (self.partitioner)(&ConsumerInfo::new(&self.consumers, &queue_size), &element) {
      | Ok(Some(id)) => self.send(id, Queued::Element(element)),
      | unrouted => {
        release(element);
        unrouted.map(|_| ())
      },
    }
  }

  fn send(&mut self, id: u64, item: Queued<T>) -> Result<(), StreamError> {
    if !self.queues.offer(id, item) {
      return Err(unknown_consumer(id));
    }
    if self.needs_wakeup.remove(&id) {
      self.tell(id, ConsumerEvent::Wakeup);
    }
    Ok(())
  }

  fn tell(&self, id: u64, event: ConsumerEvent) {
    if let Ok(place) = self.consumers.binary_search_by_key(&id, |consumer| consumer.id) {
      self.consumers[place].callback.invoke(event);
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

  fn post_stop(&mut self) {
    let end = self.close(None);
    for consumer in &self.consumers {
      consumer.callback.invoke(ConsumerEvent::HubCompleted(end.clone()));
    }
    self.pending.clear();
  }
}
