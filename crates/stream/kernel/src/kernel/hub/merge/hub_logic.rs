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

//! The source stage of a hub (`MergedSourceLogic`, `Hub.scala:227-364`).

use alloc::{boxed::Box, collections::BTreeMap};

use fraktor_stream_domain::hub::DemandSignal;

use super::{hub_event::HubEvent, hub_queue::HubQueue, producer_command::ProducerCommand};
use crate::kernel::{
  buffer::release,
  error::StreamError,
  operators::SharedCore,
  shape::OutletId,
  stage::{callback::AsyncCallback, OutHandler, StageContext, StageLogic},
  sync::Arc,
};

const OUT: OutletId = OutletId::new(0);

/// A producer as its hub knows it (`InputState`, `Hub.scala:211-225`).
struct Input {
  signal: DemandSignal,
  callback: AsyncCallback<ProducerCommand>,
}

struct HubCore<T> {
  queue: Arc<HubQueue<T>>,
  new_signal: DemandSignal,
  inputs: BTreeMap<u64, Input>,
}

/// Installs the hub that reads `queue` on `logic`, and returns the callback that starts its draining.
pub(super) fn install<T: Send + 'static>(
  logic: &mut StageLogic,
  queue: Arc<HubQueue<T>>,
  new_signal: DemandSignal,
) -> AsyncCallback<()> {
  let core = SharedCore::new(HubCore { queue: queue.clone(), new_signal, inputs: BTreeMap::new() }, "MergeHub");
  let woken = core.clone();
  // The hub leaves the events in the queue while downstream has not asked.
  queue.set_wakeup(logic.async_callback(move |cx, ()| {
    if cx.is_available_out(OUT) {
      woken.run(|hub| hub.process_next(cx))?;
    }
    Ok(())
  }));
  let draining = core.clone();
  let drain = logic.async_callback(move |cx, ()| {
    draining.run(|hub| {
      hub.queue.start_draining();
      hub.complete_when_drained(cx);
      Ok(())
    })
  });
  let stopped = core.clone();
  logic.set_post_stop_fallible(move || {
    stopped.run(|hub| {
      hub.post_stop();
      Ok(())
    })
  });
  logic.set_out_handler(0, Box::new(HubOutHandler(core)));
  drain
}

struct HubOutHandler<T>(SharedCore<HubCore<T>>);

impl<T: Send + 'static> OutHandler for HubOutHandler<T> {
  fn on_pull(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    self.0.run(|hub| hub.process_next(cx))
  }
}

impl<T: Send + 'static> HubCore<T> {
  /// Reads the queue up to the next element, or until it is empty (`tryProcessNext`).
  ///
  /// Registrations wait in the queue as elements do. That delays nothing: a registration matters only
  /// for the elements behind it.
  fn process_next(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    while let Some(event) = self.queue.poll() {
      match event {
        | HubEvent::Element { id, element } => {
          if let Some(input) = self.inputs.get_mut(&id) {
            input.on_element();
          }
          return cx.push(OUT, element).map_err(StreamError::from_protocol);
        },
        | HubEvent::Register { id, callback } => {
          self.inputs.insert(id, Input { signal: self.new_signal, callback });
        },
        | HubEvent::Deregister { id } => {
          self.inputs.remove(&id);
          self.complete_when_drained(cx);
        },
      }
    }
    self.complete_when_drained(cx);
    Ok(())
  }

  fn complete_when_drained(&self, cx: &mut StageContext<'_>) {
    if self.inputs.is_empty() && self.queue.is_drained() {
      cx.complete_stage();
    }
  }

  /// Cancels every producer, also those whose registration nobody has read.
  fn post_stop(&self) {
    let mut unread = self.queue.close();
    while let Some(event) = unread.pop_front() {
      match event {
        | HubEvent::Register { callback, .. } => {
          callback.invoke(ProducerCommand::Cancel);
        },
        | event => release(event),
      }
    }
    for input in self.inputs.values() {
      input.callback.invoke(ProducerCommand::Cancel);
    }
  }
}

impl Input {
  fn on_element(&mut self) {
    let (signal, due) = self.signal.on_element();
    self.signal = signal;
    if let Some(demand) = due {
      self.callback.invoke(ProducerCommand::Demand(demand));
    }
  }
}
