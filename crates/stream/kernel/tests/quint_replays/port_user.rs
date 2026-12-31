// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2015-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! A stage that does at each of its ports only what a test tells it, and shows what it sees there.

use std::sync::{Arc, Mutex, MutexGuard};

use fraktor_stream_kernel::kernel::{
  error::StreamError,
  graph_ops::GraphStage,
  shape::{InletId, OutletId},
  stage::{callback::AsyncCallback, CreateContext, InHandler, OutHandler, StageContext, StageLogic},
  traversal::NotUsed,
};

const IN: InletId = InletId::new(0);
const OUT: OutletId = OutletId::new(0);

/// What the stage does next.
pub(crate) enum Act {
  Ask,
  /// Asks unless the input is closed or has been asked.
  AskAgain,
  Cancel(StreamError),
  CancelWithoutCause,
  Give(u32),
  /// Completes together with the element.
  GiveTheLast(u32),
  Complete,
  Fail(StreamError),
  /// Says whether the stage goes on when all its ports are closed.
  KeepGoing(bool),
  /// Runs a function of the test in the turn of the stage.
  Call(Box<dyn FnOnce() + Send>),
  /// Does each of them in turn, before the stages behind this one run.
  All(Vec<Act>),
}

/// What the stage has seen. The two sides are independent of each other.
#[derive(Default)]
pub(crate) struct Sight {
  /// The elements that it has got.
  pub(crate) got: usize,
  /// The last of them, or 0.
  pub(crate) last: u32,
  /// How its input ended: "completed", "failed" or, by itself, "left".
  pub(crate) input_end: Option<&'static str>,
  /// The error with which its input failed.
  pub(crate) failure: Option<StreamError>,
  /// Its output has a demand.
  pub(crate) asked: bool,
  /// How its output ended: "cancelled" or, by itself, "ended".
  pub(crate) output_end: Option<&'static str>,
  /// The cause with which its output was cancelled.
  pub(crate) cancel_cause: Option<StreamError>,
  acts: Option<AsyncCallback<Act>>,
  /// Looks at the sight in the very call of the handler that has changed it.
  watch: Option<Watch>,
}

type Watch = Box<dyn Fn(&Sight) + Send>;

/// The stage and the hand of the test that moves it. It is materialized once.
#[derive(Clone, Default)]
pub(crate) struct PortUser(Arc<Mutex<Sight>>);

impl PortUser {
  pub(crate) fn sight(&self) -> MutexGuard<'_, Sight> {
    self.0.lock().expect("sight")
  }

  pub(crate) fn act(&self, act: Act) {
    let acts = self.sight().acts.clone();
    acts.expect("the stage was materialized").invoke(act);
  }

  /// Calls `watch` from every later handler call of the stage.
  pub(crate) fn watch(&self, watch: impl Fn(&Sight) + Send + 'static) {
    self.sight().watch = Some(Box::new(watch));
  }

  /// Writes down what a handler has seen.
  fn see(&self, change: impl FnOnce(&mut Sight)) {
    let mut sight = self.sight();
    change(&mut sight);
    if let Some(watch) = &sight.watch {
      watch(&sight);
    }
  }

  /// The stage with the ports of `shape`.
  pub(crate) const fn stage<S>(self, ports: (usize, usize), shape: fn(usize) -> S) -> PortUserStage<S> {
    PortUserStage { user: self, ports, shape }
  }

  /// Does `act` at a port of the stage that `cx` belongs to.
  pub(crate) fn perform(&self, cx: &mut StageContext<'_>, act: Act) -> Result<(), StreamError> {
    match act {
      | Act::Ask => cx.pull(IN).map_err(StreamError::from_protocol)?,
      | Act::AskAgain if cx.is_closed_in(IN) || cx.has_been_pulled(IN) => {},
      | Act::AskAgain => cx.pull(IN).map_err(StreamError::from_protocol)?,
      | Act::Cancel(cause) => self.leave(cx, Some(cause)),
      | Act::CancelWithoutCause => self.leave(cx, None),
      | Act::Give(element) => {
        self.sight().asked = false;
        cx.push(OUT, element).map_err(StreamError::from_protocol)?;
      },
      | Act::GiveTheLast(element) => {
        self.perform(cx, Act::Give(element))?;
        self.perform(cx, Act::Complete)?;
      },
      | Act::Complete => {
        self.sight().output_end = Some("ended");
        cx.complete(OUT);
      },
      | Act::Fail(error) => {
        self.sight().output_end = Some("ended");
        cx.fail(OUT, error);
      },
      | Act::KeepGoing(on) => cx.set_keep_going(on),
      | Act::Call(call) => call(),
      | Act::All(acts) => return acts.into_iter().try_for_each(|act| self.perform(cx, act)),
    }
    Ok(())
  }

  /// A stage without a materializer. The test moves it with [`Self::perform`].
  pub(crate) fn logic(&self, inlets: Vec<usize>, outlets: Vec<usize>) -> StageLogic {
    let (has_inlet, has_outlet) = (!inlets.is_empty(), !outlets.is_empty());
    let mut logic = StageLogic::new(inlets, outlets);
    if has_inlet {
      logic.set_in_handler(0, Box::new(self.clone()));
    }
    if has_outlet {
      logic.set_out_handler(0, Box::new(self.clone()));
    }
    logic
  }

  fn leave(&self, cx: &mut StageContext<'_>, cause: Option<StreamError>) {
    self.sight().input_end = Some("left");
    cx.cancel(IN, cause);
  }
}

impl InHandler for PortUser {
  fn on_push(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    let element = cx.grab::<u32>(IN)?;
    self.see(|sight| {
      sight.got += 1;
      sight.last = element;
    });
    Ok(())
  }

  fn on_upstream_finish(&mut self, _cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    self.see(|sight| sight.input_end = Some("completed"));
    Ok(())
  }

  fn on_upstream_failure(&mut self, _cx: &mut StageContext<'_>, error: StreamError) -> Result<(), StreamError> {
    self.see(|sight| {
      sight.input_end = Some("failed");
      sight.failure = Some(error);
    });
    Ok(())
  }
}

impl OutHandler for PortUser {
  fn on_pull(&mut self, _cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    self.see(|sight| sight.asked = true);
    Ok(())
  }

  fn on_downstream_finish(
    &mut self,
    _cx: &mut StageContext<'_>,
    cause: Option<StreamError>,
  ) -> Result<(), StreamError> {
    self.see(|sight| {
      sight.output_end = Some("cancelled");
      sight.cancel_cause = cause;
    });
    Ok(())
  }
}

pub(crate) struct PortUserStage<S> {
  user: PortUser,
  ports: (usize, usize),
  shape: fn(usize) -> S,
}

impl<S: 'static> GraphStage for PortUserStage<S> {
  type Mat = NotUsed;
  type Shape = S;

  fn inlet_count(&self) -> usize {
    self.ports.0
  }

  fn outlet_count(&self) -> usize {
    self.ports.1
  }

  fn shape(&self, stage: usize) -> S {
    (self.shape)(stage)
  }

  fn create_logic_and_materialized_value(
    &self,
    inlets: Vec<usize>,
    outlets: Vec<usize>,
    _: &CreateContext<'_>,
  ) -> Result<(StageLogic, NotUsed), StreamError> {
    let mut logic = self.user.logic(inlets, outlets);
    let user = self.user.clone();
    let acts = logic.async_callback(move |cx, act| user.perform(cx, act));
    self.user.sight().acts = Some(acts);
    Ok((logic, NotUsed))
  }
}
