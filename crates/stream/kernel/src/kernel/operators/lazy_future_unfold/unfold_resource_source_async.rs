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

//! `Source.unfoldResourceAsync` (`UnfoldResourceSourceAsync.scala:34-165`).

use alloc::{boxed::Box, vec, vec::Vec};
use core::{
  future::Future,
  task::{Context, Poll, Waker},
};

use fraktor_actor_kernel::kernel::{
  actor::scheduler::{InlineTaskExecutor, TaskExecutor},
  pattern::detached::DetachedFuture,
};
use fraktor_stream_kernel_domain::supervision::SupervisionDirective;

use crate::{
  async_map::StageFuture,
  kernel::{
    attributes::{Attributes, DispatcherAttribute},
    dsl::Source,
    error::StreamError,
    graph_ops::{GraphFragment, GraphStage},
    operators::SourceStage,
    shape::{Outlet, OutletId},
    stage::{CreateContext, OutHandler, StageContext, StageLogic, WakeGate},
    stage_actor::StreamSupervisor,
    supervision::SupervisionDecider,
    sync::{Arc, LockCell},
    traversal::NotUsed,
  },
};

const OUT: OutletId = OutletId::new(0);

type CreateFn<R> = Arc<dyn Fn() -> StageFuture<R> + Send + Sync>;
type ReadFn<R, T> = Arc<dyn Fn(&R) -> StageFuture<Option<T>> + Send + Sync>;
type CloseFn<R> = Arc<dyn Fn(R) -> StageFuture<()> + Send + Sync>;

/// A source that opens a resource asynchronously, reads elements from it one asynchronous read
/// at a time until a read yields `None`, and then closes it.
///
/// Under the `Restart` directive a failed read closes the resource and opens a new one once the
/// close completes. A read still in flight when the stage stops closes the resource only once it
/// completes.
pub struct UnfoldResourceSourceAsync<R, T> {
  create: CreateFn<R>,
  read:   ReadFn<R, T>,
  close:  CloseFn<R>,
}

impl<R, T> UnfoldResourceSourceAsync<R, T> {
  /// Creates the source from the `create`, `read` and `close` functions of its resource.
  #[must_use]
  pub fn new(
    create: impl Fn() -> StageFuture<R> + Send + Sync + 'static,
    read: impl Fn(&R) -> StageFuture<Option<T>> + Send + Sync + 'static,
    close: impl Fn(R) -> StageFuture<()> + Send + Sync + 'static,
  ) -> Self {
    Self { create: Arc::new(create), read: Arc::new(read), close: Arc::new(close) }
  }

  /// Wraps this stage into a [`Source`] preserving its default `IODispatcher` attributes and
  /// async island isolation (`UnfoldResourceSourceAsync.scala:44`, `Stages.scala:147`).
  #[must_use]
  pub fn into_source(self) -> Source<T>
  where
    R: Send + 'static,
    T: Send + 'static, {
    Source::from_graph(GraphFragment::from_stage(self))
  }
}

/// What the one asynchronous step in flight yields: the stage never starts a second one before
/// it ends. A failed read is a `Read`, as only reads are supervised.
enum Step<R, T> {
  Created(R),
  Read(Result<Option<T>, StreamError>),
  ClosedForRestart,
  ClosedAtEnd,
}

struct Slots<R, T> {
  resource: Option<R>,
  step:     Option<StageFuture<Step<R, T>>>,
  wake:     Option<(Waker, WakeGate)>,
}

struct ResourceCore<R, T> {
  create:   CreateFn<R>,
  read:     ReadFn<R, T>,
  close:    CloseFn<R>,
  decider:  SupervisionDecider,
  executor: Option<Arc<dyn TaskExecutor>>,
  slots:    LockCell<Slots<R, T>>,
}

impl<R: Send + 'static, T: Send + 'static> ResourceCore<R, T> {
  fn start(
    &self,
    cx: &mut StageContext<'_>,
    step: impl Future<Output = Result<Step<R, T>, StreamError>> + Send + 'static,
  ) -> Result<(), StreamError> {
    self.keep(Box::pin(step));
    self.poll_step(cx)
  }

  fn keep(&self, step: StageFuture<Step<R, T>>) {
    drop(self.slots.with(|slots| slots.step.replace(step)));
  }

  fn create_resource(&self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    let created = (self.create)();
    self.start(cx, async move { created.await.map(Step::Created) })
  }

  fn close_resource(&self, cx: &mut StageContext<'_>, resource: R, then: Step<R, T>) -> Result<(), StreamError> {
    let closed = (self.close)(resource);
    self.start(cx, async move { closed.await.map(|()| then) })
  }

  fn poll_step(&self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    let Some((mut step, waker)) = self.slots.with(|slots| {
      let (waker, gate) = slots.wake.as_ref()?;
      gate.reopen();
      Some((slots.step.take()?, waker.clone()))
    }) else {
      return Ok(());
    };
    let Poll::Ready(outcome) = step.as_mut().poll(&mut Context::from_waker(&waker)) else {
      self.keep(step);
      return Ok(());
    };
    drop(step);
    match outcome {
      | Ok(Step::Created(resource)) => {
        drop(self.slots.with(|slots| slots.resource.replace(resource)));
        if cx.is_available_out(OUT) {
          return self.read_next(cx);
        }
      },
      | Ok(Step::Read(result)) => return self.handle(cx, result),
      | Ok(Step::ClosedForRestart) => return self.create_resource(cx),
      | Ok(Step::ClosedAtEnd) => cx.complete_stage(),
      | Err(error) => cx.fail_stage(error),
    }
    Ok(())
  }

  /// Starts a read of the open resource (`onPull`). Without one the stage is opening or closing
  /// it, and the open resource is read once it is there.
  fn read_next(&self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    let Some(resource) = self.slots.with(|slots| slots.resource.take()) else {
      return Ok(());
    };
    let read = (self.read)(&resource);
    drop(self.slots.with(|slots| slots.resource.replace(resource)));
    self.start(cx, async move { Ok(Step::Read(read.await)) })
  }

  fn handle(&self, cx: &mut StageContext<'_>, result: Result<Option<T>, StreamError>) -> Result<(), StreamError> {
    let error = match result {
      | Ok(Some(element)) => return cx.push(OUT, element).map_err(StreamError::from_protocol),
      | Ok(None) => {
        let resource = self.slots.with(|slots| slots.resource.take());
        let resource =
          resource.ok_or_else(|| StreamError::from_message("Reached end of data but there is no open resource"))?;
        return self.close_resource(cx, resource, Step::ClosedAtEnd);
      },
      | Err(error) => error,
    };
    match self.decider.decide(&error) {
      | SupervisionDirective::Stop => cx.fail_stage(error),
      | SupervisionDirective::Restart => {
        return match self.slots.with(|slots| slots.resource.take()) {
          | Some(resource) => self.close_resource(cx, resource, Step::ClosedForRestart),
          | None => self.create_resource(cx),
        };
      },
      | SupervisionDirective::Resume => return self.read_next(cx),
    }
    Ok(())
  }

  /// Leaves the resource to be closed once the step in flight ends (`postStop`).
  fn stop(&self) {
    struct CloseOnDrop<R: Send + 'static> {
      resource: Option<R>,
      close:    CloseFn<R>,
    }
    impl<R: Send + 'static> Drop for CloseOnDrop<R> {
      fn drop(&mut self) {
        if let Some(resource) = self.resource.take() {
          let close = self.close.clone();
          // `close` is called inside the detached run, which catches its panic: this drop may be part
          // of the unwinding after a panic of the read.
          drop(DetachedFuture::start(
            async move {
              drop(close(resource).await);
            },
            Arc::from(Box::new(InlineTaskExecutor::new()) as Box<dyn TaskExecutor>),
          ));
        }
      }
    }

    let (resource, step) = self.slots.with(|slots| (slots.resource.take(), slots.step.take()));
    if resource.is_none() && step.is_none() {
      return;
    }
    let close = self.close.clone();
    let dispatcher =
      self.executor.clone().unwrap_or_else(|| Arc::from(Box::new(InlineTaskExecutor::new()) as Box<dyn TaskExecutor>));
    drop(DetachedFuture::start(
      async move {
        let mut guard = CloseOnDrop { resource, close: close.clone() };
        let finished = match step {
          | Some(step) => step.await.ok(),
          | None => None,
        };
        let created = match finished {
          | Some(Step::Created(resource)) => Some(resource),
          | _ => None,
        };
        if let Some(resource) = guard.resource.take().or(created) {
          drop(close(resource).await);
        }
      },
      dispatcher,
    ));
  }
}

struct ResourceOut<R, T>(Arc<ResourceCore<R, T>>);

impl<R: Send + 'static, T: Send + 'static> OutHandler for ResourceOut<R, T> {
  fn on_pull(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    self.0.read_next(cx)
  }
}

impl<R: Send + 'static, T: Send + 'static> SourceStage for UnfoldResourceSourceAsync<R, T> {
  type Mat = NotUsed;

  fn initial_attributes(&self) -> Attributes {
    Attributes::name("unfoldResourceSourceAsync")
      .and_attribute(DispatcherAttribute::blocking_io_or_override(&Attributes::none()))
  }

  fn create_logic_and_materialized_value(
    &self,
    out_conn: usize,
    cx: &CreateContext<'_>,
  ) -> Result<(StageLogic, Self::Mat), StreamError> {
    let mut logic = StageLogic::new(Vec::new(), vec![out_conn]);
    logic.set_label("UnfoldResourceSourceAsync");
    logic.set_attributes(cx.inherited());
    let decider = cx.inherited().supervision_decider();
    let executor = cx.env().supervisor().map(StreamSupervisor::task_executor);
    let core = Arc::new(ResourceCore {
      create: self.create.clone(),
      read: self.read.clone(),
      close: self.close.clone(),
      decider,
      executor,
      slots: LockCell::new(Slots { resource: None, step: None, wake: None }),
    });
    let woken = core.clone();
    let callback = logic.async_callback(move |cx, ()| woken.poll_step(cx));
    let wake = Some(callback.waker(()));
    core.slots.with(|slots| slots.wake = wake);
    let starting = core.clone();
    logic.set_pre_start(move |cx| starting.create_resource(cx));
    let stopping = core.clone();
    logic.set_post_stop(move || stopping.stop());
    logic.set_out_handler(0, Box::new(ResourceOut(core)));
    Ok((logic, NotUsed))
  }
}

impl<R: Send + 'static, T: Send + 'static> GraphStage for UnfoldResourceSourceAsync<R, T> {
  type Mat = NotUsed;
  type Shape = Outlet<T>;

  fn initial_attributes(&self) -> Attributes {
    SourceStage::initial_attributes(self)
  }

  fn inlet_count(&self) -> usize {
    0
  }

  fn outlet_count(&self) -> usize {
    1
  }

  fn shape(&self, stage: usize) -> Self::Shape {
    Outlet::new(stage, 0)
  }

  fn create_logic_and_materialized_value(
    &self,
    _in_connections: Vec<usize>,
    out_connections: Vec<usize>,
    cx: &CreateContext<'_>,
  ) -> Result<(StageLogic, Self::Mat), StreamError> {
    SourceStage::create_logic_and_materialized_value(self, out_connections[0], cx)
  }
}
