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

//! Reusable stream `Source` blueprint (`Source.single`, `Source.failed`, `Source.fromPublisher`,
//! `SourceSpec.scala:56-64`).

use alloc::{boxed::Box, collections::VecDeque, string::String, vec, vec::Vec};
use core::{any::type_name, fmt, mem, time::Duration};

use fraktor_actor_kernel::kernel::actor::{
  actor_system::WeakActorSystem,
  logging::{marker::LogMarkerAdapter, LogMarker, LogPublisher},
  scheduler::{FnSchedulerTask, SchedulerTask},
};

use fraktor_actor_port::{execution_host, DeadlineJob};

use super::{RunnableGraph, Sink};
use crate::kernel::{
  attributes::Attributes,
  boundary::{ActorOutputBoundary, NoopSubscription, Publisher, RetainedPublisher, Subscriber, Subscription},
  error::{AbruptTerminationError, SpecViolationError, StreamError},
  interpreter::{Connection, GraphInterpreter},
  materializer::StreamMaterializer,
  operators::{LogStage, LogWithMarkerStage, TypedFlowStage},
  shape::{InletId, OutletId},
  stage::{CreateContext, InHandler, MaterializationEnv, OutHandler, StageContext, StageLogic},
  sync::{Arc, LockCell},
};

type BoxedBuildPublisherFn<Out> = Box<dyn Fn(&StreamMaterializer, &Attributes) -> Arc<dyn Publisher<Out>>>;
type BuildPublisherFn<Out> = Arc<dyn Fn(&StreamMaterializer, &Attributes) -> Arc<dyn Publisher<Out>>>;

fn shutdown_rejected_publisher<Out: Send + 'static>() -> Arc<dyn Publisher<Out>> {
  let boundary = ActorOutputBoundary::new();
  boundary.fail_upstream(StreamError::from_message("IllegalStateException: Materializer has been shut down"));
  boundary
}

fn retain_output_boundary<Out: Send + 'static>(
  boundary: &Arc<ActorOutputBoundary<Out>>,
  mat: &StreamMaterializer,
  attrs: &Attributes,
) {
  let name = attrs.name_lifted().unwrap_or_else(|| String::from("source"));
  let weak_boundary = Arc::downgrade(boundary);
  let on_shutdown: Box<dyn FnOnce() + Send> = Box::new(move || {
    if let Some(b) = weak_boundary.upgrade() {
      b.abort(StreamError::from_error(AbruptTerminationError::new("StreamMaterializer shut down abruptly")));
    }
  });
  if let Ok((registry, token)) = mat.retain_boundary(name, boundary.clone(), Some(on_shutdown)) {
    boundary.set_retention(registry, token);
  }
}

/// A reusable stream producer blueprint emitting elements of type `Out`.
pub struct Source<Out> {
  attributes: Attributes,
  build: BuildPublisherFn<Out>,
}

impl<Out> Clone for Source<Out> {
  fn clone(&self) -> Self {
    Self { attributes: self.attributes.clone(), build: self.build.clone() }
  }
}

impl<Out: Send + 'static> Source<Out> {
  /// Emits exactly one `element` upon demand and then completes (`Source.single`,
  /// `SourceSpec.scala:56-64`).
  #[must_use]
  pub fn single(element: Out) -> Self
  where
    Out: Clone,
  {
    let build: BoxedBuildPublisherFn<Out> = Box::new(move |mat, attrs| {
      if mat.is_shutdown() {
        return shutdown_rejected_publisher();
      }
      let boundary = ActorOutputBoundary::new();
      boundary.offer_upstream(element.clone());
      boundary.complete_upstream();
      retain_output_boundary(&boundary, mat, attrs);
      let publisher: Arc<dyn Publisher<Out>> = boundary;
      publisher
    });
    Self { attributes: Attributes::none(), build: Arc::from(build) }
  }

  /// Emits each element of `elements` in order upon demand and then completes.
  #[must_use]
  pub fn from_vec(elements: Vec<Out>) -> Self
  where
    Out: Clone,
  {
    let elements = Arc::new(elements);
    let build: BoxedBuildPublisherFn<Out> = Box::new(move |mat, attrs| {
      if mat.is_shutdown() {
        return shutdown_rejected_publisher();
      }
      let boundary = ActorOutputBoundary::new();
      for element in elements.iter().cloned() {
        boundary.offer_upstream(element);
      }
      boundary.complete_upstream();
      retain_output_boundary(&boundary, mat, attrs);
      let publisher: Arc<dyn Publisher<Out>> = boundary;
      publisher
    });
    Self { attributes: Attributes::none(), build: Arc::from(build) }
  }

  /// Emits `elements` and then fails with `error`.
  #[must_use]
  pub fn from_vec_then_fail(elements: Vec<Out>, error: StreamError) -> Self
  where
    Out: Clone,
  {
    let elements = Arc::new(elements);
    let build: BoxedBuildPublisherFn<Out> = Box::new(move |mat, attrs| {
      if mat.is_shutdown() {
        return shutdown_rejected_publisher();
      }
      let boundary = ActorOutputBoundary::new();
      for element in elements.iter().cloned() {
        boundary.offer_upstream(element);
      }
      boundary.fail_after_pending_elements(error.clone());
      retain_output_boundary(&boundary, mat, attrs);
      let publisher: Arc<dyn Publisher<Out>> = boundary;
      publisher
    });
    Self { attributes: Attributes::none(), build: Arc::from(build) }
  }

  /// Fails immediately with `error` (`Source.failed`).
  #[must_use]
  pub fn failed(error: StreamError) -> Self {
    let build: BoxedBuildPublisherFn<Out> = Box::new(move |mat, attrs| {
      if mat.is_shutdown() {
        return shutdown_rejected_publisher();
      }
      let boundary = ActorOutputBoundary::new();
      boundary.fail_upstream(error.clone());
      retain_output_boundary(&boundary, mat, attrs);
      let publisher: Arc<dyn Publisher<Out>> = boundary;
      publisher
    });
    Self { attributes: Attributes::none(), build: Arc::from(build) }
  }

  /// Adapts an existing [`Publisher`] into a `Source` (`Source.fromPublisher`).
  #[must_use]
  pub fn from_publisher(publisher: Arc<dyn Publisher<Out>>) -> Self {
    let build: BoxedBuildPublisherFn<Out> = Box::new(move |mat, _attrs| {
      if mat.is_shutdown() {
        return shutdown_rejected_publisher();
      }
      let wrapped: Box<dyn Publisher<Out>> =
        Box::new(RetainedPublisher::new(publisher.clone(), mat.registry_weak(), mat.shutdown_flag_arc()));
      Arc::from(wrapped)
    });
    Self { attributes: Attributes::none(), build: Arc::from(build) }
  }

  /// Defers source construction until materialization, exposing the materializer and
  /// inherited [`Attributes`] (`Source.fromMaterializer`, `Source.scala:400`).
  #[must_use]
  pub fn from_materializer(
    factory: impl Fn(&StreamMaterializer, &Attributes) -> Result<Self, StreamError> + 'static,
  ) -> Self {
    let build: BoxedBuildPublisherFn<Out> = Box::new(move |mat, outer_attrs| {
      if mat.is_shutdown() {
        return shutdown_rejected_publisher();
      }
      match factory(mat, outer_attrs) {
        | Ok(inner) => {
          let merged = outer_attrs.and(&inner.attributes);
          (inner.build)(mat, &merged)
        },
        | Err(err) => {
          let boundary = ActorOutputBoundary::new();
          boundary.fail_upstream(err);
          retain_output_boundary(&boundary, mat, outer_attrs);
          let publisher: Arc<dyn Publisher<Out>> = boundary;
          publisher
        },
      }
    });
    Self { attributes: Attributes::none(), build: Arc::from(build) }
  }

  /// Returns this source's own [`Attributes`].
  #[must_use]
  pub const fn attributes(&self) -> &Attributes {
    &self.attributes
  }

  /// Replaces this source's attributes (`Source.withAttributes`).
  #[must_use]
  pub fn with_attributes(mut self, attributes: Attributes) -> Self {
    self.attributes = attributes;
    self
  }

  /// Combines `attributes` onto this source (`Source.addAttributes`).
  #[must_use]
  pub fn add_attributes(mut self, attributes: Attributes) -> Self {
    self.attributes = self.attributes.and(&attributes);
    self
  }

  /// Adds a [`NameAttribute`](crate::kernel::attributes::NameAttribute) (`Source.named`).
  #[must_use]
  pub fn named(self, name: impl Into<String>) -> Self {
    self.add_attributes(Attributes::name(name))
  }

  /// Marks this source with an
  /// [`AsyncBoundaryAttribute`](crate::kernel::attributes::AsyncBoundaryAttribute)
  /// (`Source.async`).
  #[must_use]
  pub fn async_boundary(self) -> Self {
    self.add_attributes(Attributes::async_boundary())
  }

  /// Connects this `Source` to `sink`, returning a reusable [`RunnableGraph`].
  #[must_use]
  pub fn to_mat<Mat: 'static>(self, sink: Sink<Out, Mat>) -> RunnableGraph<Mat> {
    let source_attrs = self.attributes;
    let build = self.build;
    RunnableGraph::with_attr_runner(Attributes::none(), move |materializer, graph_attrs| {
      let effective = graph_attrs.and(&source_attrs);
      let publisher = build(materializer, &effective);
      sink.materialize_with_attrs(publisher, materializer, graph_attrs)
    })
  }

  /// Connects this `Source` to `sink` and immediately materializes it (`Source.runWith`).
  #[must_use]
  pub fn run_with<Mat: 'static>(&self, sink: &Sink<Out, Mat>, materializer: &StreamMaterializer) -> Mat {
    let effective = materializer.default_attributes().and(&self.attributes);
    let publisher = (self.build)(materializer, &effective);
    sink.materialize_with_attrs(publisher, materializer, materializer.default_attributes())
  }

  /// Pipes elements through a reusable [`TypedFlowStage`] on a [`GraphInterpreter`].
  #[must_use]
  pub fn via_stage<S>(self, stage: S) -> Self
  where
    S: TypedFlowStage<In = Out, Out = Out> + Clone + 'static,
  {
    let upstream_build = self.build;
    let upstream_attrs = self.attributes;
    let build: BoxedBuildPublisherFn<Out> = Box::new(move |mat, outer_attrs| {
      if mat.is_shutdown() {
        return shutdown_rejected_publisher();
      }
      let effective = outer_attrs.and(&upstream_attrs);
      let upstream = upstream_build(mat, &effective);
      let env = match mat.supervisor() {
        | Some(supervisor) => MaterializationEnv::empty().with_supervisor(supervisor.clone()),
        | None => MaterializationEnv::empty(),
      };
      let publisher: Box<dyn Publisher<Out>> = Box::new(StagePublisher {
        upstream,
        stage: stage.clone(),
        attrs: outer_attrs.clone(),
        env,
        materializer: mat.with_attributes(Attributes::none()),
      });
      Arc::from(publisher)
    });
    Self { attributes: Attributes::none(), build: Arc::from(build) }
  }

  /// Logs each element, completion, failure, and cancellation (`Source.log`).
  #[must_use]
  pub fn log(self, name: impl Into<String>) -> Self
  where
    Out: fmt::Display,
  {
    self.via_stage(LogStage::new(name))
  }

  /// Logs each element using a custom value extractor (`Source.log(name, extract)`).
  #[must_use]
  pub fn log_with_extract<U: fmt::Display>(
    self,
    name: impl Into<String>,
    extract: impl Fn(&Out) -> U + Send + Sync + 'static,
  ) -> Self {
    self.via_stage(LogStage::with_extract(name, extract))
  }

  /// Logs each element using a custom [`LogPublisher`] (`Source.log(name)(log)`).
  #[must_use]
  pub fn log_with_adapter(self, name: impl Into<String>, adapter: LogPublisher) -> Self
  where
    Out: fmt::Display,
  {
    self.via_stage(LogStage::new(name).with_adapter(adapter))
  }

  /// Logs each element using a custom extractor and [`LogPublisher`].
  #[must_use]
  pub fn log_with_extract_and_adapter<U: fmt::Display>(
    self,
    name: impl Into<String>,
    extract: impl Fn(&Out) -> U + Send + Sync + 'static,
    adapter: LogPublisher,
  ) -> Self {
    self.via_stage(LogStage::with_extract(name, extract).with_adapter(adapter))
  }

  /// Logs each element with a [`LogMarker`], plus completion, failure, and cancellation
  /// (`Source.logWithMarker`).
  #[must_use]
  pub fn log_with_marker(
    self,
    name: impl Into<String>,
    marker: impl Fn(&Out) -> LogMarker + Send + Sync + 'static,
  ) -> Self
  where
    Out: fmt::Display,
  {
    self.via_stage(LogWithMarkerStage::new(name, marker))
  }

  /// Logs each element with a [`LogMarker`] and custom value extractor
  /// (`Source.logWithMarker(name, marker, extract)`).
  #[must_use]
  pub fn log_with_marker_and_extract<U: fmt::Display>(
    self,
    name: impl Into<String>,
    marker: impl Fn(&Out) -> LogMarker + Send + Sync + 'static,
    extract: impl Fn(&Out) -> U + Send + Sync + 'static,
  ) -> Self {
    self.via_stage(LogWithMarkerStage::with_extract(name, marker, extract))
  }

  /// Logs each element with a [`LogMarker`] using a custom [`LogMarkerAdapter`]
  /// (`Source.logWithMarker(name, marker)(log)`).
  #[must_use]
  pub fn log_with_marker_and_adapter(
    self,
    name: impl Into<String>,
    marker: impl Fn(&Out) -> LogMarker + Send + Sync + 'static,
    adapter: LogMarkerAdapter,
  ) -> Self
  where
    Out: fmt::Display,
  {
    self.via_stage(LogWithMarkerStage::new(name, marker).with_adapter(adapter))
  }

  /// Logs each element with a [`LogMarker`], custom extractor, and [`LogMarkerAdapter`].
  #[must_use]
  pub fn log_with_marker_and_extract_and_adapter<U: fmt::Display>(
    self,
    name: impl Into<String>,
    marker: impl Fn(&Out) -> LogMarker + Send + Sync + 'static,
    extract: impl Fn(&Out) -> U + Send + Sync + 'static,
    adapter: LogMarkerAdapter,
  ) -> Self {
    self.via_stage(LogWithMarkerStage::with_extract(name, marker, extract).with_adapter(adapter))
  }
}

enum BridgeUpAction {
  Request,
  Cancel,
}

enum BridgeDownSignal<T> {
  Next(T),
  Complete,
  Error(StreamError),
}

struct BridgeOutHandler {
  up_actions: Arc<LockCell<VecDeque<BridgeUpAction>>>,
}

impl OutHandler for BridgeOutHandler {
  fn on_pull(&mut self, _cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    self.up_actions.with(|q| q.push_back(BridgeUpAction::Request));
    Ok(())
  }

  fn on_downstream_finish(
    &mut self,
    _cx: &mut StageContext<'_>,
    _cause: Option<StreamError>,
  ) -> Result<(), StreamError> {
    self.up_actions.with(|q| q.push_back(BridgeUpAction::Cancel));
    Ok(())
  }
}

struct BridgeInHandler<T> {
  down_signals: Arc<LockCell<VecDeque<BridgeDownSignal<T>>>>,
  demand: Arc<LockCell<u64>>,
}

impl<T: Send + 'static> InHandler for BridgeInHandler<T> {
  fn on_push(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    let elem = cx.grab::<T>(InletId::new(0))?;
    self.down_signals.with(|q| q.push_back(BridgeDownSignal::Next(elem)));
    let more = self.demand.with(|d| {
      *d = d.saturating_sub(1);
      *d > 0
    });
    if more {
      cx.pull(InletId::new(0)).map_err(StreamError::from_protocol)?;
    }
    Ok(())
  }

  fn on_upstream_finish(&mut self, _cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    self.down_signals.with(|q| q.push_back(BridgeDownSignal::Complete));
    Ok(())
  }

  fn on_upstream_failure(&mut self, _cx: &mut StageContext<'_>, error: StreamError) -> Result<(), StreamError> {
    self.down_signals.with(|q| q.push_back(BridgeDownSignal::Error(error)));
    Ok(())
  }
}

struct StageBridgeState<T> {
  pending: VecDeque<DriveOp<T>>,
  idle: Option<BridgeDriver<T>>,
}

struct BridgeDriver<T> {
  system: Option<WeakActorSystem>,
  stop_timer: Option<DeadlineJob>,
  interpreter: GraphInterpreter,
  upstream_sub: Option<Arc<dyn Subscription>>,
  downstream: Option<Arc<dyn Subscriber<T>>>,
  up_actions: Arc<LockCell<VecDeque<BridgeUpAction>>>,
  down_signals: Arc<LockCell<VecDeque<BridgeDownSignal<T>>>>,
  demand: Arc<LockCell<u64>>,
}

enum DriveOp<T> {
  Subscribe(Arc<dyn Subscription>),
  Wake,
  Timer,
  Push(T),
  Fail(StreamError),
  Complete,
  Request(u64),
  Cancel,
  Violate(StreamError),
}

impl<T: Send + 'static> StageBridgeState<T> {
  fn drive(shared: &Arc<LockCell<Self>>, op: DriveOp<T>) {
    // Only one caller owns the interpreter. Reentrant callbacks append work and return.
    let Some(mut driver) = shared.with(|state| {
      state.pending.push_back(op);
      state.idle.take()
    }) else {
      return;
    };
    loop {
      if let Some(next) = shared.with(|state| state.pending.pop_front()) {
        driver.apply(next);
        driver.interpreter.execute(100_000);
        driver.arm_cancellation(shared);
        continue;
      }
      if driver.dispatch() {
        continue;
      }
      let Some(active) = shared.with(|state| {
        if state.pending.is_empty() {
          state.idle = Some(driver);
          None
        } else {
          Some(driver)
        }
      }) else {
        return;
      };
      driver = active;
    }
  }
}

impl<T: Send + 'static> BridgeDriver<T> {
  fn apply(&mut self, op: DriveOp<T>) {
    if self.interpreter.is_finished() {
      if let DriveOp::Subscribe(sub) = op {
        sub.cancel();
      }
      return;
    }
    match op {
      | DriveOp::Subscribe(sub) => self.upstream_sub = Some(sub),
      | DriveOp::Wake => {
        self.interpreter.clear_async_wake();
        self.interpreter.run_async_inputs(usize::MAX, 100_000);
      },
      | DriveOp::Timer => {
        if self.stop_timer.take().is_some() {
          self.interpreter.fire_cancellation_timer(1, InletId::new(0));
        }
      },
      | DriveOp::Push(elem) => {
        let up_actions = self.up_actions.clone();
        let _step = self.interpreter.with_stage_context(0, |cx| {
          let outlet = OutletId::new(0);
          // Downstream already cancelled: the element is dropped, as upstream was told to stop.
          if cx.is_closed_out(outlet) {
            return;
          }
          if let Err(error) = cx.push(outlet, elem) {
            up_actions.with(|q| q.push_back(BridgeUpAction::Cancel));
            cx.fail(outlet, StreamError::from_protocol(error));
          }
        });
      },
      | DriveOp::Fail(err) => {
        self.upstream_sub = None;
        let _step = self.interpreter.with_stage_context(0, |cx| cx.fail(OutletId::new(0), err));
      },
      | DriveOp::Complete => {
        self.upstream_sub = None;
        let _step = self.interpreter.with_stage_context(0, |cx| cx.complete(OutletId::new(0)));
      },
      | DriveOp::Request(add) => {
        self.demand.with(|d| *d = d.saturating_add(add));
        let _step = self.interpreter.with_stage_context(2, |cx| {
          let inlet = InletId::new(0);
          if !cx.has_been_pulled(inlet) && !cx.is_closed_in(inlet) && cx.pull(inlet).is_err() {
            cx.cancel(inlet, None);
          }
        });
      },
      | DriveOp::Cancel => {
        self.downstream = None;
        let _step = self.interpreter.with_stage_context(2, |cx| cx.cancel(InletId::new(0), None));
      },
      | DriveOp::Violate(error) => {
        let _step = self.interpreter.with_stage_context(2, |cx| cx.cancel(InletId::new(0), None));
        drop(self.down_signals.with(mem::take));
        self.down_signals.with(|q| q.push_back(BridgeDownSignal::Error(error)));
      },
    }
  }

  fn arm_cancellation(&mut self, shared: &Arc<LockCell<StageBridgeState<T>>>) {
    let Some(delay) = self.interpreter.cancellation_delay(1) else {
      return;
    };
    if self.interpreter.is_finished() || self.interpreter.pending_cancellation_timers().is_empty() {
      if let Some(stop) = self.stop_timer.take() {
        stop();
      }
      return;
    }
    if self.stop_timer.is_some() {
      return;
    }
    match self.schedule_cancellation(shared, delay) {
      | Ok(stop) => self.stop_timer = Some(stop),
      | Err(error) => {
        self.interpreter.try_abort(error.clone());
        self.up_actions.with(|actions| {
          actions.clear();
          actions.push_back(BridgeUpAction::Cancel);
        });
        drop(self.down_signals.with(mem::take));
        if self.downstream.is_some() {
          self.down_signals.with(|q| q.push_back(BridgeDownSignal::Error(error)));
        }
      },
    }
  }

  fn schedule_cancellation(
    &self,
    shared: &Arc<LockCell<StageBridgeState<T>>>,
    delay: Duration,
  ) -> Result<DeadlineJob, StreamError> {
    let target = Arc::downgrade(shared);
    let deliver = move || {
      if let Some(state) = target.upgrade() {
        StageBridgeState::drive(&state, DriveOp::Timer);
      }
    };
    if let Some(system) = &self.system {
      let task: Box<dyn SchedulerTask> = Box::new(FnSchedulerTask::run_on_close(deliver));
      let handle = system
        .scheduler()
        .schedule_once(delay, Arc::from(task), system.default_task_executor())
        .map_err(StreamError::from_error)?;
      return Ok(Box::new(move || {
        handle.cancel();
      }));
    }
    let timer = execution_host()
      .deadline_timer()
      .ok_or_else(|| StreamError::from_message("AfterDelay requires a host deadline timer"))?;
    Ok(timer.schedule_after(delay, Box::new(move || Some(Box::new(deliver)))))
  }

  fn dispatch(&mut self) -> bool {
    if let Some(signal) = self.down_signals.with(VecDeque::pop_front) {
      match signal {
        | BridgeDownSignal::Next(elem) => {
          if let Some(down) = &self.downstream {
            down.on_next(elem);
          }
        },
        | BridgeDownSignal::Complete => {
          if let Some(down) = self.downstream.take() {
            down.on_complete();
          }
        },
        | BridgeDownSignal::Error(err) => {
          if let Some(down) = self.downstream.take() {
            down.on_error(err);
          }
        },
      }
      return true;
    }
    if let Some(sub) = &self.upstream_sub {
      if let Some(action) = self.up_actions.with(VecDeque::pop_front) {
        match action {
          | BridgeUpAction::Request if self.downstream.is_some() => sub.request(1),
          | BridgeUpAction::Request => {},
          | BridgeUpAction::Cancel => {
            sub.cancel();
            self.upstream_sub = None;
          },
        }
        return true;
      }
    }
    false
  }
}

struct StageBridgeHandle<T>(Arc<LockCell<StageBridgeState<T>>>);

impl<T: Send + 'static> Subscriber<T> for StageBridgeHandle<T> {
  fn on_subscribe(&self, subscription: Arc<dyn Subscription>) {
    StageBridgeState::drive(&self.0, DriveOp::Subscribe(subscription));
  }

  fn on_next(&self, element: T) {
    StageBridgeState::drive(&self.0, DriveOp::Push(element));
  }

  fn on_error(&self, error: StreamError) {
    StageBridgeState::drive(&self.0, DriveOp::Fail(error));
  }

  fn on_complete(&self) {
    StageBridgeState::drive(&self.0, DriveOp::Complete);
  }
}

impl<T: Send + 'static> Subscription for StageBridgeHandle<T> {
  fn request(&self, n: i64) {
    match u64::try_from(n) {
      | Ok(add) if add > 0 => StageBridgeState::drive(&self.0, DriveOp::Request(add)),
      | _ => StageBridgeState::drive(
        &self.0,
        DriveOp::Violate(StreamError::from_error(SpecViolationError::non_positive_request())),
      ),
    }
  }

  fn cancel(&self) {
    StageBridgeState::drive(&self.0, DriveOp::Cancel);
  }
}

struct StagePublisher<T, S> {
  upstream: Arc<dyn Publisher<T>>,
  stage: S,
  attrs: Attributes,
  env: MaterializationEnv,
  materializer: StreamMaterializer,
}

impl<T: Send + 'static, S: TypedFlowStage<In = T, Out = T> + 'static> Publisher<T> for StagePublisher<T, S> {
  fn subscribe(&self, subscriber: Arc<dyn Subscriber<T>>) {
    if self.materializer.supervisor().is_some() {
      if let Err(error) = super::source_actor_bridge::subscribe_hosted(
        &self.materializer,
        &self.upstream,
        &self.stage,
        &self.attrs,
        &self.env,
        Arc::clone(&subscriber),
      ) {
        reject(&subscriber, error);
      }
      return;
    }
    let up_actions = Arc::new(LockCell::new(VecDeque::new()));
    let down_signals = Arc::new(LockCell::new(VecDeque::new()));
    let demand = Arc::new(LockCell::new(0));
    let mut up_stage = StageLogic::new(vec![], vec![0]);
    up_stage.set_label("source-bridge");
    up_stage.set_out_handler(0, Box::new(BridgeOutHandler { up_actions: up_actions.clone() }));
    let (mut mid_stage, _mat) =
      match self.stage.create_logic_and_materialized_value(0, 1, &CreateContext::new(&self.attrs, &self.env)) {
        | Ok(pair) => pair,
        | Err(error) => {
          reject(&subscriber, error);
          return;
        },
      };
    mid_stage.complete_with(type_name::<S>(), &self.attrs);
    let mut down_stage = StageLogic::new(vec![1], vec![]);
    down_stage.set_label("sink-bridge");
    down_stage
      .set_in_handler(0, Box::new(BridgeInHandler { down_signals: down_signals.clone(), demand: demand.clone() }));
    let mut interpreter = GraphInterpreter::new(
      vec![up_stage, mid_stage, down_stage],
      vec![Connection::new(Some((0, 0)), Some((1, 0))), Connection::new(Some((1, 0)), Some((2, 0)))],
    );
    if let Some(supervisor) = self.env.supervisor() {
      interpreter = interpreter.with_error_log_of(supervisor, supervisor.actor_ref().path());
    }
    let shared = Arc::new(LockCell::new(StageBridgeState { pending: VecDeque::new(), idle: None }));
    let weak = Arc::downgrade(&shared);
    let wake: Box<dyn Fn() + Send + Sync> = Box::new(move || {
      if let Some(state) = weak.upgrade() {
        StageBridgeState::drive(&state, DriveOp::Wake);
      }
    });
    interpreter.bind_async_waker(Arc::from(wake));
    interpreter.init();
    let driver = BridgeDriver {
      interpreter,
      system: self.env.supervisor().map(|supervisor| supervisor.system().clone()),
      stop_timer: None,
      upstream_sub: None,
      downstream: Some(subscriber.clone()),
      up_actions,
      down_signals,
      demand,
    };
    shared.with(|state| state.idle = Some(driver));
    // Downstream is subscribed first, so an upstream that fails while subscribing cannot signal
    // `on_error` before `on_subscribe` (Reactive Streams rule 1.9).
    let down_sub: Box<dyn Subscription> = Box::new(StageBridgeHandle(shared.clone()));
    subscriber.on_subscribe(Arc::from(down_sub));
    let up_sub: Box<dyn Subscriber<T>> = Box::new(StageBridgeHandle(shared.clone()));
    self.upstream.subscribe(Arc::from(up_sub));
    StageBridgeState::drive(&shared, DriveOp::Wake);
  }
}

/// Fails `subscriber` before any element flows, after handing it a subscription first.
fn reject<T>(subscriber: &Arc<dyn Subscriber<T>>, error: StreamError) {
  let noop: Box<dyn Subscription> = Box::new(NoopSubscription);
  subscriber.on_subscribe(Arc::from(noop));
  subscriber.on_error(error);
}
