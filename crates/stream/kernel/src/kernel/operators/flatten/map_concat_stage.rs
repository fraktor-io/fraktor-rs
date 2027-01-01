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

//! `mapConcat` operator (`MapConcat.scala:36-88`).

use alloc::{boxed::Box, vec};
use core::{error::Error, marker::PhantomData};

use fraktor_stream_domain::{operators::MapConcatStep, supervision::SupervisionOutcome};

use crate::kernel::{
  buffer::release,
  error::StreamError,
  operators::{FlowStage, TypedFlowStage},
  shape::{InletId, OutletId},
  stage::{CreateContext, InOutHandler, StageContext, StageLogic},
  supervision::SupervisionDecider,
  sync::Arc,
  traversal::NotUsed,
};

type MakeHandler = dyn Fn(SupervisionDecider) -> Box<dyn InOutHandler> + Send + Sync;

const IN: InletId = InletId::new(0);
const OUT: OutletId = OutletId::new(0);

/// Turns each element into an iterator and emits what it yields, one element per demand.
///
/// The next element is pulled when the iterator has ended. The supervision strategy decides about a failure
/// of the function and of the iterator. An iterator that failed stays until the next element replaces it, and
/// upstream cannot complete the stage while that iterator has more elements.
pub struct MapConcatStage<In, Out> {
  make_handler: Arc<MakeHandler>,
  _elements: PhantomData<fn(In) -> Out>,
}

impl<In, Out> Clone for MapConcatStage<In, Out> {
  fn clone(&self) -> Self {
    Self { make_handler: self.make_handler.clone(), _elements: PhantomData }
  }
}

impl<In: Send + 'static, Out: Send + 'static> MapConcatStage<In, Out> {
  /// Creates a reusable `mapConcat(f)` operator; a panic of `f` or of its iterator is supervised.
  #[must_use]
  pub fn new<It>(f: impl Fn(In) -> It + Send + Sync + 'static) -> Self
  where
    It: IntoIterator<Item = Out> + 'static,
    It::IntoIter: Send + 'static,
  {
    Self::from_expansion(move |element| Ok(f(element).into_iter().map(Ok)))
  }

  /// Like [`new`](Self::new); an `Err` of `f` or of its iterator is supervised like a thrown exception on
  /// every host.
  #[must_use]
  pub fn try_new<It, E>(f: impl Fn(In) -> Result<It, E> + Send + Sync + 'static) -> Self
  where
    It: IntoIterator<Item = Result<Out, E>> + 'static,
    It::IntoIter: Send + 'static,
    E: Error + Send + Sync + 'static,
  {
    Self::from_expansion(move |element| {
      let elements = f(element).map_err(StreamError::from_error)?;
      Ok(elements.into_iter().map(|element| element.map_err(StreamError::from_error)))
    })
  }

  fn from_expansion<It>(expand: impl Fn(In) -> Result<It, StreamError> + Send + Sync + 'static) -> Self
  where
    It: Iterator<Item = Result<Out, StreamError>> + Send + 'static,
  {
    let expand = Arc::new(expand);
    let make_handler: Box<MakeHandler> = Box::new(move |decider| {
      Box::new(MapConcatHandler { expand: expand.clone(), current: None, ready: None, decider, _input: PhantomData })
    });
    Self { make_handler: Arc::from(make_handler), _elements: PhantomData }
  }
}

struct MapConcatHandler<F, It: Iterator, In> {
  expand: Arc<F>,
  current: Option<It>,
  /// What the iterator has answered ahead of the demand (`hasNext`).
  ready: Option<It::Item>,
  decider: SupervisionDecider,
  _input: PhantomData<fn(In)>,
}

impl<F, It, In, Out> MapConcatHandler<F, It, In>
where
  It: Iterator<Item = Result<Out, StreamError>>,
  Out: Send + 'static,
{
  /// A failure counts as an element and waits for the demand, as in Pekko, where `hasNext` does not make
  /// the element.
  fn has_next(&mut self) -> bool {
    if self.ready.is_none() {
      if let Some(iterator) = self.current.as_mut() {
        self.ready = StreamError::catching(|| iterator.next()).unwrap_or_else(|panic| Some(Err(panic)));
        if self.ready.is_none() {
          release(self.current.take());
        }
      }
    }
    self.ready.is_some()
  }

  /// `tryPushAndPull` (`MapConcat.scala:59-68`).
  fn meet_demand(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    let step = MapConcatStep::on_demand(self.has_next(), cx.is_closed_in(IN));
    self.perform(cx, step)
  }

  /// `handleException` (`MapConcat.scala:70-78`).
  fn fail(&mut self, cx: &mut StageContext<'_>, error: StreamError) -> Result<(), StreamError> {
    let (directive, error) = self.decider.judge(error)?;
    let outcome = SupervisionOutcome::resolve(directive);
    match MapConcatStep::after_failure(outcome, cx.is_closed_in(IN), cx.has_been_pulled(IN)) {
      | MapConcatStep::Fail => cx.fail_stage(error),
      | step => {
        release(error);
        return self.perform(cx, step);
      },
    }
    Ok(())
  }

  fn perform(&mut self, cx: &mut StageContext<'_>, step: MapConcatStep) -> Result<(), StreamError> {
    match step {
      | MapConcatStep::PushNext => match self.ready.take() {
        | Some(Ok(element)) => {
          cx.push(OUT, element).map_err(StreamError::from_protocol)?;
          // An open upstream does not look ahead, so the iterator runs only on demand.
          if cx.is_closed_in(IN) {
            let step = MapConcatStep::behind_closed_upstream(self.has_next());
            return self.perform(cx, step);
          }
        },
        | Some(Err(error)) => return self.fail(cx, error),
        | None => {},
      },
      | MapConcatStep::Pull => return cx.pull(IN).map_err(StreamError::from_protocol),
      | MapConcatStep::Complete => cx.complete_stage(),
      // `fail` has the error and handles its step itself.
      | MapConcatStep::Wait | MapConcatStep::Fail => {},
    }
    Ok(())
  }
}

impl<F, It, In, Out> InOutHandler for MapConcatHandler<F, It, In>
where
  F: Fn(In) -> Result<It, StreamError> + Send + Sync,
  It: Iterator<Item = Result<Out, StreamError>> + Send,
  In: Send + 'static,
  Out: Send + 'static,
{
  fn on_push(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    let element = cx.grab::<In>(IN)?;
    match StreamError::catching(|| (self.expand)(element)).unwrap_or_else(Err) {
      | Ok(iterator) => {
        release(self.current.replace(iterator));
        self.ready = None;
        self.meet_demand(cx)
      },
      | Err(error) => self.fail(cx, error),
    }
  }

  fn on_upstream_finish(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    let step = MapConcatStep::behind_closed_upstream(self.has_next());
    self.perform(cx, step)
  }

  fn on_pull(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    self.meet_demand(cx)
  }
}

impl<In: Send + 'static, Out: Send + 'static> TypedFlowStage for MapConcatStage<In, Out> {
  type In = In;
  type Out = Out;
}

impl<In: Send + 'static, Out: Send + 'static> FlowStage for MapConcatStage<In, Out> {
  type Mat = NotUsed;

  fn create_logic_and_materialized_value(
    &self,
    in_conn: usize,
    out_conn: usize,
    cx: &CreateContext<'_>,
  ) -> Result<(StageLogic, Self::Mat), StreamError> {
    let decider = cx.inherited().supervision_decider();
    let mut logic = StageLogic::new(vec![in_conn], vec![out_conn]);
    logic.set_label("mapConcat");
    logic.set_supervision_decider(decider.clone());
    logic.set_attributes(cx.inherited());
    logic.set_in_out_handler((self.make_handler)(decider));
    Ok((logic, NotUsed))
  }
}
