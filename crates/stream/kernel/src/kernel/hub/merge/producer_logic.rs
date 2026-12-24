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

//! The sink stage of one producer (`Hub.scala:374-436`).

use alloc::boxed::Box;

use fraktor_stream_kernel_domain::hub::ProducerDemand;

use super::{hub_event::HubEvent, hub_queue::HubQueue, producer_command::ProducerCommand, ProducerFailed};
use crate::kernel::{
  error::{NormalShutdownError, StreamError},
  operators::SharedCore,
  shape::InletId,
  stage::{InHandler, StageContext, StageLogic},
  sync::Arc,
};

const IN: InletId = InletId::new(0);

struct ProducerCore<T> {
  id: u64,
  queue: Arc<HubQueue<T>>,
  /// Starts with the whole buffer, so that a producer does not wait for the hub.
  demand: ProducerDemand,
}

/// Installs a producer of the hub that reads `queue` on `logic`.
pub(super) fn install<T: Send + 'static>(logic: &mut StageLogic, queue: &Arc<HubQueue<T>>, demand: ProducerDemand) {
  let id = queue.next_id();
  let core = SharedCore::new(ProducerCore { id, queue: queue.clone(), demand }, "MergeHubSink");
  let commanded = core.clone();
  let callback = logic.async_callback(move |cx, command| commanded.run(|producer| producer.on_command(command, cx)));
  let registering = core.clone();
  logic.set_pre_start(move |cx| {
    registering.run(|producer| {
      if producer.queue.register(id, callback) {
        return producer.pull_with_demand(cx);
      }
      cx.complete_stage();
      Ok(())
    })
  });
  let stopped = queue.clone();
  logic.set_post_stop(move || {
    stopped.send(HubEvent::Deregister { id });
  });
  logic.set_in_handler(0, Box::new(ProducerInHandler(core)));
}

struct ProducerInHandler<T>(SharedCore<ProducerCore<T>>);

impl<T: Send + 'static> InHandler for ProducerInHandler<T> {
  fn on_push(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    let element = cx.grab(IN)?;
    self.0.run(|producer| {
      producer.queue.send(HubEvent::Element { id: producer.id, element });
      producer.pull_with_demand(cx)
    })
  }

  // Only the producer fails, and its failure is logged. The hub goes on without it.
  fn on_upstream_failure(&mut self, cx: &mut StageContext<'_>, error: StreamError) -> Result<(), StreamError> {
    if error.downcast_ref::<NormalShutdownError>().is_some() {
      cx.complete_stage();
      return Ok(());
    }
    Err(StreamError::from_error(ProducerFailed::new(error)))
  }
}

impl<T> ProducerCore<T> {
  fn on_command(&mut self, command: ProducerCommand, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    match command {
      | ProducerCommand::Cancel => {
        cx.complete_stage();
        Ok(())
      },
      | ProducerCommand::Demand(more) => {
        self.demand = self.demand.add(more);
        if cx.has_been_pulled(IN) {
          return Ok(());
        }
        self.pull_with_demand(cx)
      },
    }
  }

  fn pull_with_demand(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    let Some(left) = self.demand.take_one() else {
      return Ok(());
    };
    self.demand = left;
    cx.pull(IN).map_err(StreamError::from_protocol)
  }
}
