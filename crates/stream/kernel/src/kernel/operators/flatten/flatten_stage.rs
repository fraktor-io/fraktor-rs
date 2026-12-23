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

//! Bounded flattening of asynchronous inner sources (StreamOfStreams.scala and
//! FlattenConcat.scala).

use alloc::{boxed::Box, collections::VecDeque, vec};
use core::{
  marker::PhantomData,
  mem,
  num::NonZeroUsize,
  task::{Context, Poll, Waker},
};

use super::SourceDemand;
use crate::kernel::{
  error::StreamError,
  operators::{FlowStage, SharedCore},
  shape::{InletId, OutletId},
  stage::{callback::AsyncCallback, CreateContext, InHandler, OutHandler, StageContext, StageLogic, WakeGate},
  traversal::NotUsed,
};

const IN: InletId = InletId::new(0);
const OUT: OutletId = OutletId::new(0);

/// An inner source, pushed as one element to the inlet of a [`FlattenStage`].
///
/// Each poll gives one element, and `Ok(None)` ends the source without one. The source may give an
/// element only for [`SourceDemand::Asked`]; an element without a request fails it. It may end or
/// fail at any time. Dropping it cancels it.
pub type FlattenSource<T> =
  Box<dyn FnMut(&mut Context<'_>, SourceDemand) -> Poll<Result<Option<T>, StreamError>> + Send>;

/// Flattens a bounded number of asynchronous sources into a single outlet.
///
/// The elements of its inlet are the inner sources, each a [`FlattenSource<T>`].
pub struct FlattenStage<T> {
  width: NonZeroUsize,
  ordered: bool,
  element: PhantomData<fn() -> T>,
}

impl<T> FlattenStage<T> {
  /// Allows any ready source to satisfy the next request.
  #[must_use]
  pub const fn merge(breadth: NonZeroUsize) -> Self {
    Self { width: breadth, ordered: false, element: PhantomData }
  }

  /// Starts sources concurrently but drains each in arrival order.
  ///
  /// Only the first source is asked for elements, one for each request from downstream. The source
  /// after it is asked once as soon as it becomes the first (`FlattenConcat.scala:229-258,334-337`).
  #[must_use]
  pub const fn concat(parallelism: NonZeroUsize) -> Self {
    Self { width: parallelism, ordered: true, element: PhantomData }
  }
}

struct Slot<T> {
  id: u64,
  source: FlattenSource<T>,
  waker: Waker,
  gate: WakeGate,
  /// `Asked` while the source owes an element, like an inlet that has been pulled.
  demand: SourceDemand,
  next: Poll<Result<Option<T>, StreamError>>,
  /// The source ended behind another one of an ordered stage, which looks at it only once
  /// downstream requests (`FlattenConcat.scala:235-243,286-291`).
  ended_waiting: bool,
}

impl<T> Slot<T> {
  fn poll(&mut self, waiting: bool) {
    if self.next.is_pending() {
      self.gate.reopen();
      self.next = (self.source)(&mut Context::from_waker(&self.waker), self.demand);
      if self.demand == SourceDemand::Idle && matches!(self.next, Poll::Ready(Ok(Some(_)))) {
        // Pekko fails the side that pushes without a pull (`GraphStage.scala:872-893`).
        self.next = Poll::Ready(Err(StreamError::from_message("the inner source gave an element without a request")));
      }
      match &self.next {
        | Poll::Ready(Ok(Some(_))) => self.demand = SourceDemand::Idle,
        | Poll::Ready(_) => self.ended_waiting = waiting,
        | Poll::Pending => {},
      }
    }
  }

  /// Asks the source for an element unless it owes one, holds one, or has ended.
  fn ask(&mut self) {
    if self.next.is_pending() && self.demand == SourceDemand::Idle {
      self.demand = SourceDemand::Asked;
      self.poll(false);
    }
  }
}

struct Queue<T> {
  slots: VecDeque<Slot<T>>,
  next_id: u64,
  width: NonZeroUsize,
  ordered: bool,
}

impl<T: Send + 'static> Queue<T> {
  fn ready(&self, demand: bool) -> Option<usize> {
    self.slots.iter().take(if self.ordered { 1 } else { self.slots.len() }).position(|slot| match &slot.next {
      | Poll::Pending => false,
      | Poll::Ready(Ok(Some(_))) => demand,
      | Poll::Ready(_) => demand || !slot.ended_waiting,
    })
  }

  fn attach(&mut self, mut slot: Slot<T>, demand: bool) {
    let waiting = self.ordered && !self.slots.is_empty();
    if !self.ordered || (demand && !waiting) {
      slot.ask();
    } else {
      slot.poll(waiting);
    }
    self.slots.push_back(slot);
  }

  fn wake(&mut self, id: u64) {
    if let Some(index) = self.slots.iter().position(|slot| slot.id == id) {
      self.slots[index].poll(self.ordered && index > 0);
    }
  }

  fn ask_first(&mut self) {
    if let Some(first) = self.slots.front_mut() {
      first.ask();
    }
  }

  /// Puts back a source that has just emitted. An unordered stage asks it again at once
  /// (`StreamOfStreams.scala:216-221`), an ordered one only looks whether it has ended.
  fn keep(&mut self, mut slot: Slot<T>) {
    if self.ordered {
      slot.poll(false);
      self.slots.push_front(slot);
    } else {
      slot.ask();
      self.slots.push_back(slot);
    }
  }

  fn drain(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    loop {
      let demand = cx.is_available_out(OUT);
      if self.ordered && demand {
        self.ask_first();
      }
      let Some(mut slot) = self.ready(demand).and_then(|index| self.slots.remove(index)) else {
        break;
      };
      match mem::replace(&mut slot.next, Poll::Pending) {
        | Poll::Ready(Ok(Some(value))) => {
          cx.push(OUT, value).map_err(StreamError::from_protocol)?;
          self.keep(slot);
        },
        | Poll::Ready(Ok(None)) => {
          if self.ordered {
            self.ask_first();
          }
        },
        | Poll::Ready(Err(error)) => {
          cx.fail_stage(error);
          return Ok(());
        },
        | Poll::Pending => return Err(StreamError::from_message("substream not ready")),
      }
    }
    if cx.is_closed_in(IN) {
      if self.slots.is_empty() {
        cx.complete_stage();
      }
    } else if self.slots.len() < self.width.get() && !cx.has_been_pulled(IN) {
      cx.pull(IN).map_err(StreamError::from_protocol)?;
    }
    Ok(())
  }
}

struct Input<T> {
  queue: SharedCore<Queue<T>>,
  callback: AsyncCallback<u64>,
}

impl<T: Send + 'static> InHandler for Input<T> {
  fn on_push(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    let source = cx.grab::<FlattenSource<T>>(IN)?;
    self.queue.run(|q| {
      if q.slots.len() == q.width.get() {
        return Err(StreamError::from_message("flatten capacity exceeded"));
      }
      let id = q.next_id;
      q.next_id = id.checked_add(1).ok_or_else(|| StreamError::from_message("substream id exhausted"))?;
      let (waker, gate) = self.callback.waker(id);
      let slot =
        Slot { id, source, waker, gate, demand: SourceDemand::Idle, next: Poll::Pending, ended_waiting: false };
      q.attach(slot, cx.is_available_out(OUT));
      q.drain(cx)
    })
  }

  fn on_upstream_finish(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    self.queue.run(|q| q.drain(cx))
  }
}

struct Output<T>(SharedCore<Queue<T>>);

impl<T: Send + 'static> OutHandler for Output<T> {
  fn on_pull(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    self.0.run(|q| q.drain(cx))
  }
}

impl<T: Send + 'static> FlowStage for FlattenStage<T> {
  type Mat = NotUsed;

  fn create_logic_and_materialized_value(
    &self,
    in_conn: usize,
    out_conn: usize,
    cx: &CreateContext<'_>,
  ) -> Result<(StageLogic, Self::Mat), StreamError> {
    let label = if self.ordered { "flattenConcat" } else { "flattenMerge" };
    let queue = SharedCore::new(
      Queue::<T> { slots: VecDeque::new(), next_id: 0, width: self.width, ordered: self.ordered },
      label,
    );
    let mut logic = StageLogic::new(vec![in_conn], vec![out_conn]);
    logic.set_label(label);
    logic.set_cancellation_strategy(cx.inherited().effective_cancellation_strategy());
    let wake = queue.clone();
    let callback = logic.async_callback(move |cx, id: u64| {
      wake.run(|q| {
        q.wake(id);
        q.drain(cx)
      })
    });
    logic.set_in_handler(0, Box::new(Input { queue: queue.clone(), callback }));
    logic.set_out_handler(0, Box::new(Output(queue.clone())));
    logic.set_post_stop_fallible(move || {
      queue.run(|q| {
        q.slots.clear();
        Ok(())
      })
    });
    Ok((logic, NotUsed))
  }
}
