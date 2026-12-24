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

//! The source stage of one consumer (`Hub.scala:1500-1571`).

use alloc::boxed::Box;

use fraktor_stream_kernel_domain::hub::PartitionIntake;

use super::{
  consumer_event::ConsumerEvent,
  consumer_queues::{ConsumerQueues, Polled, Queued, SharedQueues},
  hub_event::HubEvent,
};
use crate::kernel::{
  error::StreamError,
  hub::hub_consumer::HubConsumer,
  operators::SharedCore,
  shape::OutletId,
  stage::{callback::AsyncCallback, OutHandler, StageContext, StageLogic},
  sync::Arc,
};

const OUT: OutletId = OutletId::new(0);

struct ConsumerCore<T> {
  id: u64,
  intake: PartitionIntake,
  queues: Option<Arc<ConsumerQueues<T>>>,
  hub: Option<AsyncCallback<HubEvent>>,
}

/// Installs a consumer of `hub` on `logic`.
pub(super) fn install<T: Send + 'static>(logic: &mut StageLogic, hub: &Arc<SharedQueues<T>>, intake: PartitionIntake) {
  let id = hub.next_id();
  let core = SharedCore::new(ConsumerCore { id, intake, queues: None, hub: None }, "PartitionHubSource");
  let commanded = core.clone();
  let callback = logic.async_callback(move |cx, event| commanded.run(|consumer| consumer.on_event(event, cx)));
  let ready = core.clone();
  let on_hub_ready = logic.async_callback(move |cx, hub| ready.run(|consumer| consumer.on_hub_ready(hub, cx)));
  let (registering, shared) = (core.clone(), hub.clone());
  logic.set_pre_start(move |cx| match shared.register(HubConsumer { id, callback }) {
    | Ok(queues) => {
      registering.run(|consumer| {
        consumer.queues = Some(queues);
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

impl<T: Send + 'static> OutHandler for ConsumerOutHandler<T> {
  fn on_pull(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    self.0.run(|consumer| consumer.serve(cx))
  }
}

impl<T: Send + 'static> ConsumerCore<T> {
  fn on_hub_ready(&mut self, hub: AsyncCallback<HubEvent>, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    hub.invoke(HubEvent::RegistrationPending);
    self.hub = Some(hub);
    self.serve_demand(cx)
  }

  fn on_event(&mut self, event: ConsumerEvent, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    match event {
      | ConsumerEvent::HubCompleted(Some(failure)) => cx.fail_stage(failure),
      | ConsumerEvent::HubCompleted(None) => cx.complete_stage(),
      | ConsumerEvent::Wakeup | ConsumerEvent::Initialize => return self.serve_demand(cx),
    }
    Ok(())
  }

  fn serve_demand(&self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    if cx.is_available_out(OUT) {
      self.serve(cx)?;
    }
    Ok(())
  }

  /// Takes the next element for the demand of downstream, or asks the hub for a wakeup.
  fn serve(&self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    let (Some(queues), Some(hub)) = (&self.queues, &self.hub) else {
      return Ok(());
    };
    let Polled { item, buffered } = queues.poll(self.id);
    if self.intake.is_half_full(buffered) {
      hub.invoke(HubEvent::TryPull);
    }
    match item {
      | None => hub.invoke(HubEvent::NeedWakeup { id: self.id }),
      | Some(Queued::Completed) => cx.complete_stage(),
      | Some(Queued::Element(element)) => cx.push(OUT, element).map_err(StreamError::from_protocol)?,
    }
    Ok(())
  }

  /// A consumer that does not know the hub yet cannot unregister, and stays attached to it.
  fn post_stop(&mut self) {
    if let Some(hub) = &self.hub {
      hub.invoke(HubEvent::Unregister { id: self.id });
    }
    drop(self.queues.take());
  }
}
