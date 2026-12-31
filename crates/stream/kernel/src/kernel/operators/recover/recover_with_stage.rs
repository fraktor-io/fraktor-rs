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

//! `recoverWith` / `recoverWithRetries` operator (`Ops.scala:2355-2435`).

use alloc::{boxed::Box, vec};
use core::future;

use fraktor_stream_domain::supervision::RecoverWithBudget;

use super::{recover_source::RecoverSourceKind, RecoverSource};
use crate::kernel::{
  async_map::StageFuture,
  attributes::Attributes,
  buffer::release,
  dsl::{Sink, Source},
  error::StreamError,
  operators::{lazy_future_unfold::FutureSource, FlowStage, SharedCore, TypedFlowStage},
  shape::{InletId, OutletId},
  stage::{CreateContext, InOutHandler, StageContext, StageLogic},
  substream::sink::{SubSink, SubSinkInlet, SubSinkInletHandler},
  sync::{Arc, LockCell},
  traversal::NotUsed,
};

const OUT: OutletId = OutletId::new(0);

type BoxedRecoverWithFn<T> = Box<dyn Fn(&StreamError) -> Option<RecoverSource<T>> + Send + Sync>;
type RecoverWithFn<T> = Arc<dyn Fn(&StreamError) -> Option<RecoverSource<T>> + Send + Sync>;
type SwitchedIter<T> = Box<dyn Iterator<Item = Result<T, StreamError>> + Send>;

/// Switches to an alternative source on a matching upstream failure, at most `max_retries`
/// times (negative means unlimited, `Flow.recoverWithRetries`).
pub struct RecoverWithStage<T> {
  max_retries: i32,
  pf: RecoverWithFn<T>,
  attributes: Attributes,
}

impl<T> Clone for RecoverWithStage<T> {
  fn clone(&self) -> Self {
    Self { max_retries: self.max_retries, pf: self.pf.clone(), attributes: self.attributes.clone() }
  }
}

impl<T: Send + 'static> RecoverWithStage<T> {
  /// `recoverWith(pf)`: unlimited retries (`Flow.scala:1084`).
  #[must_use]
  pub fn new(pf: impl Fn(&StreamError) -> Option<RecoverSource<T>> + Send + Sync + 'static) -> Self {
    Self::with_retries(-1, pf)
  }

  /// `recoverWithRetries(max_retries, pf)`.
  #[must_use]
  pub fn with_retries(
    max_retries: i32,
    pf: impl Fn(&StreamError) -> Option<RecoverSource<T>> + Send + Sync + 'static,
  ) -> Self {
    let boxed: BoxedRecoverWithFn<T> = Box::new(pf);
    Self { max_retries, pf: Arc::from(boxed), attributes: Attributes::none() }
  }

  /// Adds `attributes` to this operator.
  #[must_use]
  pub fn with_attributes(mut self, attributes: Attributes) -> Self {
    self.attributes = self.attributes.and(&attributes);
    self
  }
}

/// State of one `recoverWith` stage.
struct RecoverWithCore<T> {
  pf: RecoverWithFn<T>,
  budget: RecoverWithBudget,
  switched: Option<SwitchedIter<T>>,
  peeked: Option<T>,
  /// The inlet of an alternative that runs as a source of its own (`sinkIn`).
  sub: Option<SubSinkInlet<T>>,
}

/// Outcome of pulling the switched alternative source.
enum Advance {
  /// Nothing more to do until the next downstream pull.
  Idle,
  /// The alternative source failed; recover from this error again.
  Failed(StreamError),
}

impl<T: Send + 'static> RecoverWithCore<T> {
  /// Recovers from `error`, iterating over immediately failing alternatives instead of
  /// recursing (`Ops.scala:2373-2414`, `@tailrec onFailure`).
  fn on_failure(
    &mut self,
    cx: &mut StageContext<'_>,
    shared: &SharedCore<Self>,
    error: StreamError,
  ) -> Result<(), StreamError> {
    let mut error = error;
    loop {
      if !self.budget.can_retry() {
        cx.fail_stage(error);
        return Ok(());
      }
      let pf = &self.pf;
      let source = match StreamError::catching(|| pf(&error)) {
        | Ok(Some(source)) => source,
        | Ok(None) => {
          cx.fail_stage(error);
          return Ok(());
        },
        | Err(panic) => {
          cx.fail_stage(panic);
          return Ok(());
        },
      };
      release(error);
      let kind = source.materialize_kind();
      release(source);
      let kind = match kind {
        | Ok(kind) => kind,
        | Err(panic) => {
          cx.fail_stage(panic);
          return Ok(());
        },
      };
      match kind {
        | RecoverSourceKind::Empty => {
          cx.complete_stage();
          return Ok(());
        },
        | RecoverSourceKind::Presented(elements) => {
          cx.emit_multiple(OUT, elements).map_err(StreamError::from_protocol)?;
          cx.complete_stage();
          return Ok(());
        },
        | RecoverSourceKind::Failed(next) => {
          self.record_attempt();
          error = next;
        },
        | RecoverSourceKind::MaterializationFailure(mat_error) => {
          self.record_attempt();
          cx.fail_stage(mat_error);
          return Ok(());
        },
        | RecoverSourceKind::Switched(elements) => {
          self.record_attempt();
          self.switched = Some(elements);
          self.peeked = None;
          match self.advance(cx)? {
            | Advance::Idle => return Ok(()),
            | Advance::Failed(next) => error = next,
          }
        },
        | RecoverSourceKind::Pending(future) => {
          self.record_attempt();
          return self.switch_to(cx, shared, future);
        },
      }
    }
  }

  /// Runs the pending `future` as a source in the island of this stage, which it feeds from now on
  /// (`switchTo`, `Ops.scala:2420-2435`).
  fn switch_to(
    &mut self,
    cx: &mut StageContext<'_>,
    shared: &SharedCore<Self>,
    future: StageFuture<T>,
  ) -> Result<(), StreamError> {
    let sub = SubSinkInlet::new(cx, "RecoverWithSink", Switched(shared.clone()));
    self.sub = Some(sub.clone());
    if let Err(error) = Self::run_future(cx, future, sub.sink()) {
      self.sub = None;
      cx.fail_stage(error);
      return Ok(());
    }
    if cx.is_available_out(OUT) {
      sub.pull()?;
    }
    Ok(())
  }

  fn run_future(cx: &StageContext<'_>, future: StageFuture<T>, sink: SubSink<T>) -> Result<(), StreamError> {
    let once = LockCell::new(Some(future));
    let source = FutureSource::new(move || {
      let ended = || StreamError::from_message("the future of an alternative source runs once");
      once.with(Option::take).unwrap_or_else(|| Box::pin(future::ready(Err(ended()))))
    });
    let source: Source<T, NotUsed> = Source::from_stage("futureSource", source);
    let graph = source.to(Sink::from_stage(sink));
    let host = cx
      .sub_fusing_materializer()
      .ok_or_else(|| StreamError::from_message("recoverWith needs a materializer that runs its island"))?;
    host.materialize_graph(&graph.closed()?).map(drop)
  }

  fn record_attempt(&mut self) {
    if let Ok(next) = self.budget.record_retry() {
      self.budget = next;
    }
  }

  /// Reads the next item of the switched source, ending the switch on termination.
  fn next_switched(&mut self) -> Option<Result<T, StreamError>> {
    let elements = self.switched.as_mut()?;
    let item = match StreamError::catching(|| elements.next()) {
      | Ok(item) => item,
      | Err(panic) => Some(Err(panic)),
    };
    if !matches!(item, Some(Ok(_))) {
      release(self.switched.take());
    }
    item
  }

  /// Pushes one element of the switched source when downstream has demand, then looks one
  /// element ahead so that the end of the source completes the stage without further demand.
  fn advance(&mut self, cx: &mut StageContext<'_>) -> Result<Advance, StreamError> {
    if !cx.is_available_out(OUT) {
      return Ok(Advance::Idle);
    }
    let element = match self.peeked.take() {
      | Some(element) => element,
      | None => match self.next_switched() {
        | Some(Ok(element)) => element,
        | Some(Err(error)) => return Ok(Advance::Failed(error)),
        | None => {
          cx.complete_stage();
          return Ok(Advance::Idle);
        },
      },
    };
    cx.push(OUT, element).map_err(StreamError::from_protocol)?;
    match self.next_switched() {
      | Some(Ok(next)) => self.peeked = Some(next),
      | Some(Err(error)) => return Ok(Advance::Failed(error)),
      | None => cx.complete_stage(),
    }
    Ok(Advance::Idle)
  }

  fn drive(&mut self, cx: &mut StageContext<'_>, shared: &SharedCore<Self>) -> Result<(), StreamError> {
    match self.advance(cx)? {
      | Advance::Idle => Ok(()),
      | Advance::Failed(error) => self.on_failure(cx, shared, error),
    }
  }

  fn is_switched(&self) -> bool {
    self.switched.is_some() || self.peeked.is_some()
  }
}

/// Handler of both ports of the stage.
struct Ports<T>(SharedCore<RecoverWithCore<T>>);

impl<T: Send + 'static> InOutHandler for Ports<T> {
  fn on_push(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    let elem = cx.grab_boxed::<T>(InletId::new(0))?;
    cx.push_any(OUT, elem).map_err(StreamError::from_protocol)
  }

  fn on_upstream_failure(&mut self, cx: &mut StageContext<'_>, error: StreamError) -> Result<(), StreamError> {
    self.0.run(|core| core.on_failure(cx, &self.0, error))
  }

  fn on_pull(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    self.0.run(|core| match &core.sub {
      | Some(sub) => sub.pull(),
      | None if core.is_switched() => core.drive(cx, &self.0),
      | None => cx.pull(InletId::new(0)).map_err(StreamError::from_protocol),
    })
  }

  fn on_downstream_finish(&mut self, cx: &mut StageContext<'_>, cause: Option<StreamError>) -> Result<(), StreamError> {
    self.0.run(|core| {
      match &core.sub {
        | Some(sub) => sub.cancel(cause),
        | None => cx.cancel_stage(cause),
      }
      Ok(())
    })
  }
}

/// Handler of the inlet behind an alternative that runs as a source of its own (`sinkIn`,
/// `Ops.scala:2421-2430`). Its completion completes the stage.
struct Switched<T>(SharedCore<RecoverWithCore<T>>);

impl<T: Send + 'static> SubSinkInletHandler<T> for Switched<T> {
  fn on_push(&mut self, cx: &mut StageContext<'_>, inlet: &SubSinkInlet<T>) -> Result<(), StreamError> {
    cx.push(OUT, inlet.grab()?).map_err(StreamError::from_protocol)
  }

  fn on_upstream_failure(
    &mut self,
    cx: &mut StageContext<'_>,
    _inlet: &SubSinkInlet<T>,
    error: StreamError,
  ) -> Result<(), StreamError> {
    self.0.run(|core| {
      core.sub = None;
      core.on_failure(cx, &self.0, error)
    })
  }
}

impl<T: Send + 'static> TypedFlowStage for RecoverWithStage<T> {
  type In = T;
  type Out = T;
}

impl<T: Send + 'static> FlowStage for RecoverWithStage<T> {
  type Mat = NotUsed;

  fn create_logic_and_materialized_value(
    &self,
    in_conn: usize,
    out_conn: usize,
    cx: &CreateContext<'_>,
  ) -> Result<(StageLogic, Self::Mat), StreamError> {
    let effective = cx.inherited().and(&self.attributes);
    let core = RecoverWithCore {
      pf: self.pf.clone(),
      budget: RecoverWithBudget::new(self.max_retries),
      switched: None,
      peeked: None,
      sub: None,
    };
    let mut logic = StageLogic::new(vec![in_conn], vec![out_conn]);
    logic.set_label("recoverWith");
    logic.set_attributes(&effective);
    logic.set_in_out_handler(Box::new(Ports(SharedCore::new(core, "recoverWith"))));
    Ok((logic, NotUsed))
  }
}
