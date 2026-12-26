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

//! The source stage of a send queue (`SendQueue`, `SendQueue.scala:54-155`).

use alloc::{boxed::Box, vec, vec::Vec};

use fraktor_actor_kernel::kernel::sync::{Arc, SpinLockFactory};
use fraktor_actor_port::sync::LockFactory;
use fraktor_stream_kernel::kernel::{
  error::StreamError,
  graph_ops::GraphStage,
  shape::{Outlet, OutletId},
  stage::{CreateContext, OutHandler, StageContext, StageLogic},
};

use super::{SendQueue, SendQueueHandle};
use crate::kernel::sync::LockCell;

const OUT: OutletId = OutletId::new(0);

type PostStop<T> = dyn Fn(Vec<T>) + Send + Sync;

/// Emits the messages of a [`SendQueue`] that is injected after the start.
pub(crate) struct SendQueueStage<T> {
  /// Gets the messages that are left when the stage stops.
  post_stop: Arc<PostStop<T>>,
}

impl<T> SendQueueStage<T> {
  pub(crate) fn new(post_stop: impl Fn(Vec<T>) + Send + Sync + 'static) -> Self {
    Self { post_stop: Arc::from(Box::new(post_stop) as Box<PostStop<T>>) }
  }
}

struct Pull<T>(Arc<LockCell<SendQueue<T>>>);

impl<T: Send + 'static> OutHandler for Pull<T> {
  fn on_pull(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    self.0.with(|queue| queue.request(1));
    push_next(&self.0, cx)
  }
}

/// Emits the next message for the outstanding demand (`tryPush`).
fn push_next<T: Send + 'static>(queue: &LockCell<SendQueue<T>>, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
  if !cx.is_available_out(OUT) {
    return Ok(());
  }
  match queue.with(SendQueue::poll_next) {
    | Some(message) => cx.push(OUT, message).map_err(StreamError::from_protocol),
    | None => Ok(()),
  }
}

impl<T: Send + 'static> GraphStage for SendQueueStage<T> {
  type Mat = SendQueueHandle<T>;
  type Shape = Outlet<T>;

  fn inlet_count(&self) -> usize {
    0
  }

  fn outlet_count(&self) -> usize {
    1
  }

  fn shape(&self, stage: usize) -> Self::Shape {
    Outlet::new(stage, OUT.index())
  }

  fn create_logic_and_materialized_value(
    &self,
    _in_connections: Vec<usize>,
    out_connections: Vec<usize>,
    cx: &CreateContext<'_>,
  ) -> Result<(StageLogic, Self::Mat), StreamError> {
    let queue = Arc::new(LockCell::new(SpinLockFactory.new_lock(), SendQueue::new()));
    let mut logic = StageLogic::new(vec![], out_connections);
    logic.set_label("SendQueue");
    logic.set_attributes(cx.inherited());
    let woken = Arc::clone(&queue);
    let wakeup = logic.async_callback(move |cx, ()| push_next(&woken, cx));
    logic.set_out_handler(OUT.index(), Box::new(Pull(Arc::clone(&queue))));
    let (stopped, post_stop) = (Arc::clone(&queue), Arc::clone(&self.post_stop));
    logic.set_post_stop(move || post_stop(stopped.with(SendQueue::stop)));
    Ok((logic, SendQueueHandle::new(queue, wakeup)))
  }
}
