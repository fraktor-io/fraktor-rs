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

//! Switching to the most recent inner source (`impl/fusing/Switch.scala`).

#[cfg(test)]
#[path = "switch_stage_test.rs"]
mod tests;

use alloc::{boxed::Box, vec};
use core::marker::PhantomData;

use super::{switch_sub_sink::SubDemand, SwitchSubSink};
use crate::kernel::{
  error::StreamError,
  operators::{FlowStage, SharedCore},
  shape::{InletId, OutletId},
  stage::{callback::AsyncCallback, CreateContext, InHandler, OutHandler, StageContext, StageLogic},
  substream::SubstreamEvent,
  sync::{Arc, LockCell},
  traversal::NotUsed,
};

const IN: InletId = InletId::new(0);
const OUT: OutletId = OutletId::new(0);

// `None` is an empty source, which replaces the current source without being materialized.
type InnerSource<T> = Option<Box<dyn FnOnce(SwitchSubSink<T>) + Send>>;
type SubEvents<T> = AsyncCallback<(u64, SubstreamEvent<T>)>;

/// Emits the elements of the most recent inner source and cancels the previous one
/// (`Flow.switchMap`).
///
/// Each inlet element is an `Option<Box<dyn FnOnce(SwitchSubSink<T>) + Send>>`. `Some`
/// materializes an inner source by handing it its [`SwitchSubSink`], and `None` stands for an
/// empty source. Upstream is never backpressured. The stage completes once upstream has finished
/// and the last inner source has completed.
pub struct SwitchStage<T> {
  element: PhantomData<fn() -> T>,
}

impl<T> SwitchStage<T> {
  /// Creates the stage.
  #[must_use]
  pub const fn new() -> Self {
    Self { element: PhantomData }
  }
}

impl<T> Default for SwitchStage<T> {
  fn default() -> Self {
    Self::new()
  }
}

struct Current<T> {
  generation: u64,
  demand: Arc<LockCell<SubDemand>>,
  element: Option<T>,
  closed: bool,
}

impl<T> Current<T> {
  fn pull(&self) {
    if let Some(waker) = self.demand.with(SubDemand::pull) {
      waker.wake();
    }
  }
}

// Releasing the current source, on a switch, a removal or a stop, cancels it (`cancelCurrentSource`).
impl<T> Drop for Current<T> {
  fn drop(&mut self) {
    if let Some(waker) = self.demand.with(SubDemand::cancel) {
      waker.wake();
    }
  }
}

struct Switch<T> {
  current: Option<Current<T>>,
  generation: u64,
}

impl<T: Send + 'static> Switch<T> {
  const fn new() -> Self {
    Self { current: None, generation: 0 }
  }

  fn switch_to(
    &mut self,
    cx: &mut StageContext<'_>,
    source: InnerSource<T>,
    events: &SubEvents<T>,
  ) -> Result<(), StreamError> {
    self.current = None;
    if let Some(materialize) = source {
      self.generation =
        self.generation.checked_add(1).ok_or_else(|| StreamError::from_message("switch generation exhausted"))?;
      let demand = Arc::new(LockCell::new(SubDemand::pulled()));
      let sink = SwitchSubSink::new(self.generation, Arc::downgrade(&demand), events.clone());
      self.current = Some(Current { generation: self.generation, demand, element: None, closed: false });
      materialize(sink);
    }
    if !cx.has_been_pulled(IN) && !cx.is_closed_in(IN) {
      cx.pull(IN).map_err(StreamError::from_protocol)?;
    }
    Ok(())
  }

  fn remove_current(&mut self, cx: &mut StageContext<'_>) {
    self.current = None;
    if cx.is_closed_in(IN) {
      cx.complete_stage();
    }
  }

  fn push_out(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    let Some(current) = self.current.as_mut() else {
      return Ok(());
    };
    let Some(element) = current.element.take() else {
      return Ok(());
    };
    cx.push(OUT, element).map_err(StreamError::from_protocol)?;
    if current.closed {
      self.remove_current(cx);
    } else {
      current.pull();
    }
    Ok(())
  }

  fn on_sub_event(
    &mut self,
    cx: &mut StageContext<'_>,
    generation: u64,
    event: SubstreamEvent<T>,
  ) -> Result<(), StreamError> {
    // The stage drops what a superseded source sends, and what the current one sends after closing
    // (`SubSinkInlet` ignores everything once closed).
    let Some(current) = self.current.as_mut().filter(|current| current.generation == generation && !current.closed)
    else {
      drop(event);
      return Ok(());
    };
    match event {
      | SubstreamEvent::Element(element) => {
        if cx.is_available_out(OUT) {
          cx.push(OUT, element).map_err(StreamError::from_protocol)?;
          current.pull();
        } else {
          current.element = Some(element);
        }
      },
      | SubstreamEvent::Complete => {
        current.closed = true;
        if current.element.is_none() {
          self.remove_current(cx);
        }
      },
      | SubstreamEvent::Fail(error) => cx.fail_stage(error),
    }
    Ok(())
  }
}

struct Input<T> {
  core: SharedCore<Switch<T>>,
  events: SubEvents<T>,
}

impl<T: Send + 'static> InHandler for Input<T> {
  fn on_push(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    let source = cx.grab::<InnerSource<T>>(IN)?;
    self.core.run(|switch| switch.switch_to(cx, source, &self.events))
  }

  fn on_upstream_finish(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    self.core.run(|switch| {
      if switch.current.is_none() {
        cx.complete_stage();
      }
      Ok(())
    })
  }
}

struct Output<T>(SharedCore<Switch<T>>);

impl<T: Send + 'static> OutHandler for Output<T> {
  fn on_pull(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    self.0.run(|switch| switch.push_out(cx))
  }
}

fn switch_logic<T: Send + 'static>(
  core: &SharedCore<Switch<T>>,
  in_conn: usize,
  out_conn: usize,
  cx: &CreateContext<'_>,
) -> StageLogic {
  let mut logic = StageLogic::new(vec![in_conn], vec![out_conn]);
  logic.set_label("switch");
  logic.set_cancellation_strategy(cx.inherited().effective_cancellation_strategy());
  let wake = core.clone();
  let events = logic.async_callback(move |cx, (generation, event): (u64, SubstreamEvent<T>)| {
    wake.run(|switch| switch.on_sub_event(cx, generation, event))
  });
  logic.set_pre_start(|cx| cx.pull(IN).map_err(StreamError::from_protocol));
  logic.set_in_handler(0, Box::new(Input { core: core.clone(), events }));
  logic.set_out_handler(0, Box::new(Output(core.clone())));
  let stop = core.clone();
  logic.set_post_stop_fallible(move || {
    stop.run(|switch| {
      switch.current = None;
      Ok(())
    })
  });
  logic
}

impl<T: Send + 'static> FlowStage for SwitchStage<T> {
  type Mat = NotUsed;

  fn create_logic_and_materialized_value(
    &self,
    in_conn: usize,
    out_conn: usize,
    cx: &CreateContext<'_>,
  ) -> Result<(StageLogic, Self::Mat), StreamError> {
    let core = SharedCore::new(Switch::<T>::new(), "switch");
    Ok((switch_logic(&core, in_conn, out_conn, cx), NotUsed))
  }
}
