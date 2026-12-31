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

//! Output of an island that a sink module subscribes to (`OutputBoundaryPublisher`,
//! `ActorOutputBoundary`, `ActorGraphInterpreter.scala:362-607`).

use alloc::{boxed::Box, vec, vec::Vec};
use core::{any::Any, mem};

use super::{
  subscriber_boundary_event::SubscriberBoundaryEvent, NoopSubscription, Publisher, Subscriber, Subscription,
};
use crate::kernel::{
  error::{AbruptTerminationError, AdditionalSubscriberError, SpecViolationError, StreamError},
  shape::InletId,
  stage::{callback::AsyncCallback, InHandler, StageContext, StageLogic},
  sync::{Arc, LockCell},
};

const IN: InletId = InletId::new(0);

type ErasedSubscriber = Arc<dyn Subscriber<Box<dyn Any + Send>>>;

/// The one subscriber that the output of an island serves.
enum Downstream {
  Unsubscribed,
  /// Waits for the actor of the island to send `on_subscribe`.
  Pending(ErasedSubscriber),
  Subscribed(ErasedSubscriber),
  Cancelled,
}

struct OutputState {
  downstream: Downstream,
  demand: u64,
  /// How the island ended its output: `Some(None)` completed it.
  ended: Option<Option<StreamError>>,
}

/// Stage logic of the boundary and the publisher in front of it.
pub(crate) struct PublisherOutputBoundary {
  state: Arc<LockCell<OutputState>>,
  to_island: AsyncCallback<SubscriberBoundaryEvent>,
}

struct BoundarySubscription {
  to_island: AsyncCallback<SubscriberBoundaryEvent>,
}

struct OutputInHandler {
  state: Arc<LockCell<OutputState>>,
}

impl PublisherOutputBoundary {
  /// Builds the boundary that takes the elements of `in_connection`, and its publisher.
  pub(crate) fn build(in_connection: usize) -> (StageLogic, Arc<dyn Publisher<Box<dyn Any + Send>>>) {
    let state = Arc::new(LockCell::new(OutputState { downstream: Downstream::Unsubscribed, demand: 0, ended: None }));
    let mut logic = StageLogic::new(vec![in_connection], Vec::new());
    logic.set_label("PublisherOutputBoundary");
    logic.set_in_handler(0, Box::new(OutputInHandler { state: state.clone() }));
    let (event_state, abort_state, stop_state) = (state.clone(), state.clone(), state.clone());
    let to_island = logic.async_callback(move |cx, event| handle_event(&event_state, cx, event));
    logic.set_boundary_abort(move |reason| end(&abort_state, Some(reason)));
    logic.set_post_stop_fallible(move || {
      // Does nothing after a regular end; a boundary that stops otherwise leaves no subscriber waiting.
      let reason = AbruptTerminationError::new("Upstream island terminated abruptly");
      end(&stop_state, Some(StreamError::from_error(reason)))
    });
    let publisher: Box<dyn Publisher<Box<dyn Any + Send>>> = Box::new(Self { state, to_island });
    (logic, Arc::from(publisher))
  }
}

impl Publisher<Box<dyn Any + Send>> for PublisherOutputBoundary {
  fn subscribe(&self, subscriber: ErasedSubscriber) -> Result<(), StreamError> {
    let refusal = self.state.with(|st| {
      if let Some(reason) = &st.ended {
        return Some(reason.clone());
      }
      if !matches!(st.downstream, Downstream::Unsubscribed) {
        return Some(Some(StreamError::from_error(AdditionalSubscriberError::new("PublisherOutputBoundary"))));
      }
      st.downstream = Downstream::Pending(subscriber.clone());
      None
    });
    match refusal {
      | Some(reason) => refuse(&subscriber, reason)?,
      | None => self.to_island.invoke_boundary(SubscriberBoundaryEvent::SubscribePending(self.to_island.clone())),
    }
    Ok(())
  }
}

impl Subscription for BoundarySubscription {
  fn request(&self, n: i64) -> Result<(), StreamError> {
    self.to_island.invoke_boundary(SubscriberBoundaryEvent::RequestMore(n));
    Ok(())
  }

  fn cancel(&self) -> Result<(), StreamError> {
    self.to_island.invoke_boundary(SubscriberBoundaryEvent::Cancel);
    Ok(())
  }
}

impl InHandler for OutputInHandler {
  fn on_push(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    let Some(element) = cx.grab_any(IN) else {
      return Ok(());
    };
    let subscriber = self.state.with(|st| {
      st.demand = st.demand.saturating_sub(1);
      match &st.downstream {
        | Downstream::Subscribed(subscriber) if st.ended.is_none() => Some(subscriber.clone()),
        | _ => None,
      }
    });
    if let Some(subscriber) = subscriber {
      deliver(&self.state, subscriber, |subscriber| subscriber.on_next(element))?;
    }
    pull_on_demand(&self.state, cx)
  }

  fn on_upstream_finish(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    end(&self.state, None)?;
    cx.complete_stage();
    Ok(())
  }

  fn on_upstream_failure(&mut self, cx: &mut StageContext<'_>, error: StreamError) -> Result<(), StreamError> {
    end(&self.state, Some(error))?;
    cx.complete_stage();
    Ok(())
  }
}

// A subscriber that rejects a signal must be detached before stage failure runs postStop.
fn deliver(
  state: &LockCell<OutputState>,
  subscriber: ErasedSubscriber,
  signal: impl FnOnce(&ErasedSubscriber) -> Result<(), StreamError>,
) -> Result<(), StreamError> {
  StreamError::catching(|| signal(&subscriber)).flatten().inspect_err(|_| {
    let detached = state.with(|st| mem::replace(&mut st.downstream, Downstream::Cancelled));
    StreamError::run_cleanup(move || (detached, subscriber));
  })
}

fn handle_event(
  state: &Arc<LockCell<OutputState>>,
  cx: &mut StageContext<'_>,
  event: SubscriberBoundaryEvent,
) -> Result<(), StreamError> {
  match event {
    | SubscriberBoundaryEvent::SubscribePending(to_island) => {
      let pending = state.with(|st| {
        let Downstream::Pending(subscriber) = &st.downstream else {
          return None;
        };
        let subscriber = subscriber.clone();
        st.downstream = Downstream::Subscribed(subscriber.clone());
        Some(subscriber)
      });
      if let Some(subscriber) = pending {
        let subscription: Box<dyn Subscription> = Box::new(BoundarySubscription { to_island });
        deliver(state, subscriber, |subscriber| subscriber.on_subscribe(Arc::from(subscription)))?;
      }
      Ok(())
    },
    | SubscriberBoundaryEvent::RequestMore(n) => match u64::try_from(n) {
      | Ok(n) if n > 0 => {
        state.with(|st| st.demand = st.demand.saturating_add(n));
        pull_on_demand(state, cx)
      },
      | _ => {
        let violation = StreamError::from_error(SpecViolationError::non_positive_request());
        cx.cancel(IN, Some(violation.clone()));
        end(state, Some(violation))
      },
    },
    | SubscriberBoundaryEvent::Cancel => {
      let released = state.with(|st| mem::replace(&mut st.downstream, Downstream::Cancelled));
      StreamError::run_cleanup(move || released);
      cx.cancel_stage(None);
      Ok(())
    },
  }
}

fn pull_on_demand(state: &Arc<LockCell<OutputState>>, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
  let demanded = state.with(|st| st.demand > 0 && st.ended.is_none());
  if demanded && !cx.is_closed_in(IN) && !cx.has_been_pulled(IN) {
    cx.pull(IN).map_err(StreamError::from_protocol)?;
  }
  Ok(())
}

/// Ends the output once; a subscriber that still waits gets its subscription first.
fn end(state: &Arc<LockCell<OutputState>>, reason: Option<StreamError>) -> Result<(), StreamError> {
  let downstream = state.with(|st| {
    if st.ended.is_some() || matches!(st.downstream, Downstream::Cancelled) {
      return Downstream::Cancelled;
    }
    st.ended = Some(reason.clone());
    mem::replace(&mut st.downstream, Downstream::Cancelled)
  });
  match downstream {
    | Downstream::Subscribed(subscriber) => finish(&subscriber, reason),
    | Downstream::Pending(subscriber) => refuse(&subscriber, reason),
    | Downstream::Unsubscribed | Downstream::Cancelled => Ok(()),
  }
}

fn refuse(subscriber: &ErasedSubscriber, reason: Option<StreamError>) -> Result<(), StreamError> {
  let cancelled: Box<dyn Subscription> = Box::new(NoopSubscription);
  subscriber.on_subscribe(Arc::from(cancelled))?;
  finish(subscriber, reason)
}

fn finish(subscriber: &ErasedSubscriber, reason: Option<StreamError>) -> Result<(), StreamError> {
  match reason {
    | Some(error) => subscriber.on_error(error),
    | None => subscriber.on_complete(),
  }
}
