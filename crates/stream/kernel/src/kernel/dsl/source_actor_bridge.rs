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

//! Island-actor bridge for `Source::via_stage` when a [`StreamMaterializer`] has a supervisor
//! (`ActorGraphInterpreter.scala:691`, #2605).

use alloc::{boxed::Box, vec};
use core::{any::type_name, mem};

use crate::{
  async_time::StageTimerRegistry,
  kernel::{
    attributes::Attributes,
    boundary::{Publisher, Subscriber, Subscription},
    error::{SpecViolationError, StreamError},
    interpreter::{Connection, GraphInterpreter},
    materializer::StreamMaterializer,
    operators::TypedFlowStage,
    shape::{InletId, OutletId},
    stage::{
      callback::AsyncCallback, CreateContext, InHandler, MaterializationEnv, OutHandler, StageContext, StageLogic,
    },
    sync::{Arc, LockCell},
  },
};

enum UpEvent<T> {
  Subscribed,
  Next(T),
  Complete,
  Error(StreamError),
}

enum DownEvent {
  Request(u64),
  Cancel,
  Violate(StreamError),
}

/// The one subscription to upstream (`BatchingActorInputBoundary`, `ActorGraphInterpreter.scala:153-328`).
struct UpState {
  sub: Option<Arc<dyn Subscription>>,
  /// The stage has seen `sub`. It asks for elements only after that.
  opened: bool,
  pending_request: u64,
  /// Upstream ended, or the stage needs it no longer.
  closed: bool,
}

impl UpState {
  const fn new() -> Self {
    Self { sub: None, opened: false, pending_request: 0, closed: false }
  }

  /// Keeps the first subscription of a running stage. Gives any other one back, which must be
  /// cancelled (`receiveSubscribe`, `ActorGraphInterpreter.scala:285-295`).
  fn offer(&mut self, subscription: Arc<dyn Subscription>) -> Option<Arc<dyn Subscription>> {
    if self.closed || self.sub.is_some() {
      return Some(subscription);
    }
    self.sub = Some(subscription);
    None
  }

  fn close(&mut self) -> Option<Arc<dyn Subscription>> {
    self.closed = true;
    self.sub.take()
  }
}

/// Cancels the subscription and refuses every later one.
fn cancel_upstream(state: &LockCell<UpState>) {
  if let Some(sub) = state.with(UpState::close) {
    sub.cancel();
  }
}

struct DownState<T> {
  downstream: Option<Arc<dyn Subscriber<T>>>,
  demand: u64,
}

struct ActorUpOut(Arc<LockCell<UpState>>);

impl OutHandler for ActorUpOut {
  fn on_pull(&mut self, _cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    let sub = self.0.with(|s| {
      if s.opened {
        return s.sub.clone();
      }
      s.pending_request = s.pending_request.saturating_add(1);
      None
    });
    if let Some(sub) = sub {
      sub.request(1);
    }
    Ok(())
  }

  fn on_downstream_finish(
    &mut self,
    _cx: &mut StageContext<'_>,
    _cause: Option<StreamError>,
  ) -> Result<(), StreamError> {
    cancel_upstream(&self.0);
    Ok(())
  }
}

struct ActorDownIn<T>(Arc<LockCell<DownState<T>>>);

impl<T: Send + 'static> InHandler for ActorDownIn<T> {
  fn on_push(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    let elem = cx.grab::<T>(InletId::new(0))?;
    let (down, more) = self.0.with(|s| {
      s.demand = s.demand.saturating_sub(1);
      (s.downstream.clone(), s.demand > 0)
    });
    if let Some(down) = down {
      down.on_next(elem);
    }
    if more {
      cx.pull(InletId::new(0)).map_err(StreamError::from_protocol)?;
    }
    Ok(())
  }

  fn on_upstream_finish(&mut self, _cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    if let Some(down) = self.0.with(|s| s.downstream.take()) {
      down.on_complete();
    }
    Ok(())
  }

  fn on_upstream_failure(&mut self, _cx: &mut StageContext<'_>, error: StreamError) -> Result<(), StreamError> {
    if let Some(down) = self.0.with(|s| s.downstream.take()) {
      down.on_error(error);
    }
    Ok(())
  }
}

struct ActorUpSubscriber<T> {
  state: Arc<LockCell<UpState>>,
  events: AsyncCallback<UpEvent<T>>,
}

impl<T: Send + 'static> Subscriber<T> for ActorUpSubscriber<T> {
  fn on_subscribe(&self, subscription: Arc<dyn Subscription>) {
    // A stopped stage hears no event, so the subscription does not travel in one.
    match self.state.with(|s| s.offer(subscription)) {
      | Some(refused) => refused.cancel(),
      | None => self.events.invoke(UpEvent::Subscribed),
    }
  }

  fn on_next(&self, element: T) {
    self.events.invoke(UpEvent::Next(element));
  }

  fn on_error(&self, error: StreamError) {
    self.events.invoke(UpEvent::Error(error));
  }

  fn on_complete(&self) {
    self.events.invoke(UpEvent::Complete);
  }
}

struct ActorDownSubscription(AsyncCallback<DownEvent>);

impl Subscription for ActorDownSubscription {
  fn request(&self, n: i64) {
    match u64::try_from(n) {
      | Ok(add) if add > 0 => self.0.invoke(DownEvent::Request(add)),
      | _ => self.0.invoke(DownEvent::Violate(StreamError::from_error(SpecViolationError::non_positive_request()))),
    }
  }

  fn cancel(&self) {
    self.0.invoke(DownEvent::Cancel);
  }
}

/// Hosts `stage` inside an `ActorGraphInterpreter` child actor under `materializer`'s supervisor,
/// connecting `upstream` and `subscriber` via async callbacks.
pub(super) fn subscribe_hosted<T, S>(
  materializer: &StreamMaterializer,
  upstream: &Arc<dyn Publisher<T>>,
  stage: &S,
  attrs: &Attributes,
  env: &MaterializationEnv,
  subscriber: Arc<dyn Subscriber<T>>,
) -> Result<(), StreamError>
where
  T: Send + 'static,
  S: TypedFlowStage<In = T, Out = T> + 'static,
{
  let up_state = Arc::new(LockCell::new(UpState::new()));
  let mut up_stage = StageLogic::new(vec![], vec![0]);
  up_stage.set_label("source-bridge");
  up_stage.set_out_handler(0, Box::new(ActorUpOut(Arc::clone(&up_state))));
  let up_stop = Arc::clone(&up_state);
  up_stage.set_post_stop(move || cancel_upstream(&up_stop));
  let up_cb_state = Arc::clone(&up_state);
  let up_cb = up_stage.async_callback(move |cx, event: UpEvent<T>| match event {
    | UpEvent::Subscribed => {
      let (sub, demand) = up_cb_state.with(|s| {
        s.opened = true;
        (s.sub.clone(), mem::take(&mut s.pending_request))
      });
      if let Some(sub) = sub.filter(|_| demand > 0) {
        sub.request(i64::try_from(demand).unwrap_or(i64::MAX));
      }
      Ok(())
    },
    | UpEvent::Next(elem) => {
      if cx.is_closed_out(OutletId::new(0)) {
        return Ok(());
      }
      if let Err(error) = cx.push(OutletId::new(0), elem) {
        cancel_upstream(&up_cb_state);
        cx.fail(OutletId::new(0), StreamError::from_protocol(error));
      }
      Ok(())
    },
    | UpEvent::Complete => {
      drop(up_cb_state.with(UpState::close));
      cx.complete(OutletId::new(0));
      Ok(())
    },
    | UpEvent::Error(error) => {
      drop(up_cb_state.with(UpState::close));
      cx.fail(OutletId::new(0), error);
      Ok(())
    },
  });

  let timers = materializer.supervisor().and_then(|sup| materializer.effective_clock(sup)).map(StageTimerRegistry::new);
  let mut stage_env = env.clone();
  if let Some(ref registry) = timers {
    stage_env = stage_env.with_timers(registry.clone());
  }
  let (mut mid_stage, _mat) =
    stage.create_logic_and_materialized_value(0, 1, &CreateContext::new(attrs, &stage_env).with_stage_id(1))?;
  mid_stage.complete_with(type_name::<S>(), attrs);

  let down_state = Arc::new(LockCell::new(DownState { downstream: Some(Arc::clone(&subscriber)), demand: 0 }));
  let mut down_stage = StageLogic::new(vec![1], vec![]);
  down_stage.set_label("sink-bridge");
  down_stage.set_in_handler(0, Box::new(ActorDownIn(Arc::clone(&down_state))));
  let down_stop = Arc::clone(&down_state);
  down_stage.set_post_stop(move || {
    if let Some(down) = down_stop.with(|s| s.downstream.take()) {
      down.on_error(StreamError::from_message("AbruptTerminationException: Stream terminated abruptly"));
    }
  });
  let down_cb_state = Arc::clone(&down_state);
  let down_cb = down_stage.async_callback(move |cx, event: DownEvent| match event {
    | DownEvent::Request(add) => {
      down_cb_state.with(|s| s.demand = s.demand.saturating_add(add));
      let inlet = InletId::new(0);
      if !cx.has_been_pulled(inlet) && !cx.is_closed_in(inlet) && cx.pull(inlet).is_err() {
        cx.cancel(inlet, None);
      }
      Ok(())
    },
    | DownEvent::Cancel => {
      drop(down_cb_state.with(|s| s.downstream.take()));
      cx.cancel(InletId::new(0), None);
      Ok(())
    },
    | DownEvent::Violate(error) => {
      cx.cancel(InletId::new(0), None);
      if let Some(down) = down_cb_state.with(|s| s.downstream.take()) {
        down.on_error(error);
      }
      Ok(())
    },
  });

  let interpreter = GraphInterpreter::new(
    vec![up_stage, mid_stage, down_stage],
    vec![Connection::new(Some((0, 0)), Some((1, 0))), Connection::new(Some((1, 0)), Some((2, 0)))],
  );
  let down_sub: Box<dyn Subscription> = Box::new(ActorDownSubscription(down_cb));
  subscriber.on_subscribe(Arc::from(down_sub));
  if let Err(err) = materializer.materialize_interpreter_with_attributes(interpreter, timers.clone(), attrs) {
    if let Some(registry) = timers.as_ref() {
      registry.clear_all();
    }
    if let Some(down) = down_state.with(|s| s.downstream.take()) {
      down.on_error(err);
    }
    return Ok(());
  }
  let up_sub: Box<dyn Subscriber<T>> = Box::new(ActorUpSubscriber { state: up_state, events: up_cb });
  upstream.subscribe(Arc::from(up_sub));
  Ok(())
}
