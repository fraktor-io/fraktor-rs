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

//! The source stage of one consumer (`Hub.scala:879-990`).

use alloc::boxed::Box;

use super::{
  consumer_event::ConsumerEvent,
  hub_consumer::HubConsumer,
  hub_event::HubEvent,
  hub_shared::HubShared,
  ring::{Ring, RingSlot},
};
use crate::kernel::{
  error::StreamError,
  operators::SharedCore,
  shape::OutletId,
  stage::{callback::AsyncCallback, OutHandler, StageContext, StageLogic},
  sync::Arc,
};

const OUT: OutletId = OutletId::new(0);

/// Where a consumer reads. The hub finds a consumer only by the offset that it reported last.
struct Position {
  published: u32,
  offset: u32,
  until_next_advance: u32,
}

struct ConsumerCore<T> {
  id: u64,
  demand_threshold: u32,
  ring: Option<Arc<Ring<T>>>,
  hub: Option<AsyncCallback<HubEvent>>,
  position: Option<Position>,
}

/// Installs a consumer of `hub` on `logic`.
pub(super) fn install<T: Clone + Send + Sync + 'static>(
  logic: &mut StageLogic,
  hub: &Arc<HubShared<T>>,
  demand_threshold: u32,
) {
  let id = hub.next_id();
  let core =
    SharedCore::new(ConsumerCore { id, demand_threshold, ring: None, hub: None, position: None }, "BroadcastHubSource");
  let commanded = core.clone();
  let callback = logic.async_callback(move |cx, event| commanded.run(|consumer| consumer.on_event(event, cx)));
  let ready = core.clone();
  let on_hub_ready = logic.async_callback(move |cx, hub| ready.run(|consumer| consumer.on_hub_ready(hub, cx)));
  let (registering, shared) = (core.clone(), hub.clone());
  // Another consumer's registration may attach this one as soon as it is registered, so the offset
  // may come before the callback of the hub. The consumer reads once it has both.
  logic.set_pre_start(move |cx| match shared.register(HubConsumer { id, callback }) {
    | Ok(ring) => {
      registering.run(|consumer| {
        consumer.ring = Some(ring);
        Ok(())
      })?;
      shared.when_started(on_hub_ready);
      Ok(())
    },
    | Err(Some(failure)) => {
      cx.fail_stage(failure);
      Ok(())
    },
    | Err(None) => {
      cx.complete_stage();
      Ok(())
    },
  });
  let stopped = core.clone();
  logic.set_post_stop_fallible(move || {
    stopped.run(|consumer| {
      consumer.post_stop();
      Ok(())
    })
  });
  logic.set_out_handler(0, Box::new(ConsumerOutHandler(core)));
}

struct ConsumerOutHandler<T>(SharedCore<ConsumerCore<T>>);

impl<T: Clone + Send + Sync + 'static> OutHandler for ConsumerOutHandler<T> {
  fn on_pull(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    self.0.run(|consumer| consumer.serve(cx))
  }
}

impl<T: Clone + Send + Sync + 'static> ConsumerCore<T> {
  fn on_hub_ready(&mut self, hub: AsyncCallback<HubEvent>, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    self.hub = Some(hub.clone());
    self.serve_demand(cx)?;
    hub.invoke(HubEvent::RegistrationPending);
    Ok(())
  }

  fn on_event(&mut self, event: ConsumerEvent, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    match event {
      | ConsumerEvent::HubCompleted(Some(failure)) => {
        cx.fail_stage(failure);
        Ok(())
      },
      | ConsumerEvent::HubCompleted(None) => {
        cx.complete_stage();
        Ok(())
      },
      | ConsumerEvent::Wakeup => self.serve_demand(cx),
      | ConsumerEvent::Initialize(offset) => {
        self.position = Some(Position { published: offset, offset, until_next_advance: self.demand_threshold });
        self.serve_demand(cx)
      },
    }
  }

  fn serve_demand(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    if cx.is_available_out(OUT) {
      self.serve(cx)?;
    }
    Ok(())
  }

  /// Reads the next slot for the demand of downstream (`onPull`, `Hub.scala:940-961`).
  fn serve(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    let (Some(ring), Some(hub), Some(position)) = (&self.ring, &self.hub, &mut self.position) else {
      return Ok(());
    };
    match ring.poll(position.offset) {
      | None => {
        let (previous, current) = (position.published, position.offset);
        hub.invoke(HubEvent::NeedWakeup { id: self.id, previous, current });
        position.published = current;
        position.until_next_advance = self.demand_threshold;
      },
      | Some(RingSlot::Completed) => cx.complete_stage(),
      | Some(RingSlot::Element(element)) => {
        cx.push(OUT, T::clone(&element)).map_err(StreamError::from_protocol)?;
        position.offset = position.offset.wrapping_add(1);
        position.until_next_advance -= 1;
        if position.until_next_advance == 0 {
          position.until_next_advance = self.demand_threshold;
          let previous = position.published;
          position.published = previous.wrapping_add(self.demand_threshold);
          hub.invoke(HubEvent::Advance { id: self.id, previous });
        }
      },
    }
    Ok(())
  }

  /// A consumer that has not heard of its offset is unregistered by the hub instead, which knows it.
  fn post_stop(&mut self) {
    if let (Some(hub), Some(position)) = (&self.hub, &self.position) {
      hub.invoke(HubEvent::Unregister { id: self.id, previous: position.published, last: position.offset });
    }
    drop(self.ring.take());
  }
}
