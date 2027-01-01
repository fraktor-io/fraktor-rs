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

//! Bounded flattening of inner sources, which are read where they show their elements and run through
//! [`SubSinkInlet`] otherwise (`StreamOfStreams.scala:127-259`, `FlattenConcat.scala:72-343`).

use alloc::{boxed::Box, collections::VecDeque, vec};
use core::{marker::PhantomData, num::NonZeroUsize};

use fraktor_actor_kernel::kernel::drop_one_by_one::DropOneByOne;

use super::{FlattenInput, FlattenSubSource};
use crate::kernel::{
  attributes::Attributes,
  buffer::release,
  error::StreamError,
  operators::{
    flatten::{inner_arrival::InnerArrival, inner_source::InnerSource, PresentedInner},
    FlowStage, SharedCore, TypedFlowStage,
  },
  shape::{InletId, OutletId},
  stage::{CreateContext, InHandler, OutHandler, StageContext, StageLogic},
  substream::sink::{SubSinkInlet, SubSinkInletHandler},
  traversal::NotUsed,
};

#[cfg(test)]
#[path = "flatten_stage_test.rs"]
mod tests;

const IN: InletId = InletId::new(0);
const OUT: OutletId = OutletId::new(0);

/// Flattens a bounded number of inner sources into a single outlet using [`SubSinkInlet`].
///
/// The elements of its inlet are inner sources ([`FlattenInput`]), such as [`Source`](crate::kernel::dsl::Source).
/// The stage reads those that show what they have ([`FlattenInput::value_presented`]), and runs the others.
pub struct FlattenStage<T, S = FlattenSubSource<T>> {
  width: NonZeroUsize,
  ordered: bool,
  ports: PhantomData<fn(S) -> T>,
}

impl<T, S> FlattenStage<T, S> {
  /// Satisfies each request with the element that arrived first, whichever source it came from
  /// (`FlattenMerge`, `StreamOfStreams.scala:89-93,214-231`).
  #[must_use]
  pub const fn merge(breadth: NonZeroUsize) -> Self {
    Self { width: breadth, ordered: false, ports: PhantomData }
  }

  /// Starts sources concurrently but drains each in arrival order (`FlattenConcat`,
  /// `FlattenConcat.scala:75-138,225-340`).
  ///
  /// Only the first source is pulled for elements, one for each request from downstream. The
  /// source after it is pulled once as soon as it becomes the first (`FlattenConcat.scala:334-337`).
  #[must_use]
  pub const fn concat(parallelism: NonZeroUsize) -> Self {
    Self { width: parallelism, ordered: true, ports: PhantomData }
  }
}

struct Slot<T> {
  id: u64,
  inner: InnerSource<T>,
  failure: Option<StreamError>,
}

// A failure may come from the user, and so may the element in the inlet.
impl<T> Drop for Slot<T> {
  fn drop(&mut self) {
    release(self.failure.take());
  }
}

struct Queue<T> {
  slots: DropOneByOne<VecDeque<Slot<T>>>,
  /// The sources of a merge that hold an element, in the order in which the elements arrived
  /// (`queue`, `StreamOfStreams.scala:67,216-224`).
  ready: VecDeque<u64>,
  next_id: u64,
  width: NonZeroUsize,
  ordered: bool,
}

impl<T: Send + 'static> Queue<T> {
  fn is_head(&self, id: u64) -> bool {
    self.slots.front().is_some_and(|slot| slot.id == id)
  }

  /// Whether an element, or a source of a concatenation, waits for demand already (`queue.nonEmpty`).
  fn waits(&self) -> bool {
    if self.ordered {
      !self.slots.is_empty()
    } else {
      !self.ready.is_empty()
    }
  }

  fn next_id(&mut self) -> Result<u64, StreamError> {
    if self.slots.len() == self.width.get() {
      return Err(StreamError::from_message("flatten capacity exceeded"));
    }
    let id = self.next_id;
    self.next_id = id.checked_add(1).ok_or_else(|| StreamError::from_message("substream id exhausted"))?;
    Ok(id)
  }

  /// `StreamOfStreams.scala:107-205`, `FlattenConcat.scala:72-78,139-216` — take a source that shows what it has.
  fn add_presented(&mut self, cx: &mut StageContext<'_>, presented: PresentedInner<T>) -> Result<(), StreamError> {
    match InnerArrival::decide(presented, self.ordered, cx.is_available_out(OUT), self.waits()) {
      | InnerArrival::Discard => {},
      | InnerArrival::Emit(mut inner) => {
        if let Some(element) = inner.take_element()? {
          cx.push(OUT, element).map_err(StreamError::from_protocol)?;
        }
        if inner.is_closed() {
          release(inner);
        } else {
          self.enqueue_shown(inner, None)?;
        }
      },
      | InnerArrival::Enqueue(inner, failure) => self.enqueue_shown(inner, failure)?,
      | InnerArrival::Fail(error) => {
        cx.fail_stage(error);
        return Ok(());
      },
    }
    self.try_pull_outer(cx)
  }

  /// `queue.enqueue(..)`. In a merge the source is ready, and waits behind the elements that are there.
  fn enqueue_shown(&mut self, inner: InnerSource<T>, failure: Option<StreamError>) -> Result<(), StreamError> {
    let id = self.next_id()?;
    self.slots.push_back(Slot { id, inner, failure });
    if !self.ordered {
      self.ready.push_back(id);
    }
    Ok(())
  }

  fn try_pull_outer(&self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    if !cx.is_closed_in(IN) && !cx.has_been_pulled(IN) && self.slots.len() < self.width.get() {
      cx.pull(IN).map_err(StreamError::from_protocol)?;
    }
    Ok(())
  }

  /// `FlattenConcat.scala:87-122` — push from the current head source or advance if closed.
  fn push_out_ordered(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    let Some(head) = self.slots.front_mut() else {
      if cx.is_closed_in(IN) {
        cx.complete_stage();
      } else if !cx.has_been_pulled(IN) {
        cx.pull(IN).map_err(StreamError::from_protocol)?;
      }
      return Ok(());
    };
    let element = head.inner.take_element()?;
    let (emits, closed) = (element.is_some(), head.inner.is_closed());
    if let Some(element) = element {
      cx.push(OUT, element).map_err(StreamError::from_protocol)?;
    }
    match (closed, emits) {
      | (true, _) => self.handle_head_closed_ordered(cx),
      | (false, true) => Ok(()),
      | (false, false) => head.inner.try_pull(),
    }
  }

  /// `FlattenConcat.scala:117-122` — a failure that waited behind the head counts now.
  fn handle_head_closed_ordered(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    if let Some(error) = self.slots.front_mut().and_then(|slot| slot.failure.take()) {
      cx.fail_stage(error);
      return Ok(());
    }
    self.remove_head_ordered(cx)
  }

  /// `FlattenConcat.scala:293-338` — dequeue head, pull outer if needed, and drive the new head.
  fn remove_head_ordered(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    release(self.slots.pop_front());
    if cx.is_closed_in(IN) {
      if self.slots.is_empty() {
        cx.complete_stage();
      } else {
        self.try_pull_next_ordered(cx)?;
      }
    } else {
      if !self.slots.is_empty() {
        self.try_pull_next_ordered(cx)?;
      }
      self.try_pull_outer(cx)?;
    }
    Ok(())
  }

  fn try_pull_next_ordered(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    if cx.is_available_out(OUT) {
      self.push_out_ordered(cx)
    } else if let Some(next) = self.slots.front() {
      next.inner.try_pull()
    } else {
      Ok(())
    }
  }

  /// `StreamOfStreams.scala:233-246` — resume outer pull and complete if drained.
  fn after_remove_unordered(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    if cx.is_closed_in(IN) {
      if self.slots.is_empty() {
        cx.complete_stage();
      }
    } else {
      self.try_pull_outer(cx)?;
    }
    Ok(())
  }

  fn on_downstream_pull(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    if self.ordered {
      return self.push_out_ordered(cx);
    }
    while let Some(id) = self.ready.pop_front() {
      if self.push_out_unordered(cx, id)? {
        return Ok(());
      }
    }
    self.try_pull_outer(cx)
  }

  /// `StreamOfStreams.scala:89-105` — push the element of source `id`, then ask it again, put it behind the
  /// others, or free its slot. Returns whether there was an element.
  fn push_out_unordered(&mut self, cx: &mut StageContext<'_>, id: u64) -> Result<bool, StreamError> {
    let Some(idx) = self.slots.iter().position(|slot| slot.id == id) else {
      return Err(StreamError::from_message("a ready source has no slot"));
    };
    let inner = &mut self.slots[idx].inner;
    let element = inner.take_element()?;
    let emits = element.is_some();
    if let Some(element) = element {
      cx.push(OUT, element).map_err(StreamError::from_protocol)?;
    }
    if inner.is_closed() {
      release(self.slots.remove(idx));
      self.after_remove_unordered(cx)?;
    } else if matches!(inner, InnerSource::Shown(_)) {
      self.ready.push_back(id);
    } else {
      inner.try_pull()?;
    }
    Ok(emits)
  }
}

struct SlotHandler<T> {
  id: u64,
  queue: SharedCore<Queue<T>>,
}

impl<T: Send + 'static> SubSinkInletHandler<T> for SlotHandler<T> {
  fn on_push(&mut self, cx: &mut StageContext<'_>, inlet: &SubSinkInlet<T>) -> Result<(), StreamError> {
    self.queue.run(|q| {
      if q.ordered {
        if cx.is_available_out(OUT) && q.is_head(self.id) {
          let elem = inlet.grab()?;
          cx.push(OUT, elem).map_err(StreamError::from_protocol)?;
          if inlet.is_closed() {
            q.handle_head_closed_ordered(cx)?;
          }
        }
      } else if cx.is_available_out(OUT) {
        q.push_out_unordered(cx, self.id)?;
      } else {
        q.ready.push_back(self.id);
      }
      Ok(())
    })
  }

  fn on_upstream_finish(&mut self, cx: &mut StageContext<'_>, inlet: &SubSinkInlet<T>) -> Result<(), StreamError> {
    if inlet.is_available() {
      return Ok(());
    }
    self.queue.run(|q| {
      if q.ordered {
        if q.is_head(self.id) {
          q.remove_head_ordered(cx)?;
        }
      } else if let Some(idx) = q.slots.iter().position(|slot| slot.id == self.id) {
        release(q.slots.remove(idx));
        q.after_remove_unordered(cx)?;
      }
      Ok(())
    })
  }

  fn on_upstream_failure(
    &mut self,
    cx: &mut StageContext<'_>,
    _inlet: &SubSinkInlet<T>,
    error: StreamError,
  ) -> Result<(), StreamError> {
    self.queue.run(|q| {
      if q.ordered && !q.is_head(self.id) {
        if let Some(slot) = q.slots.iter_mut().find(|slot| slot.id == self.id) {
          slot.failure = Some(error);
        }
      } else {
        cx.fail_stage(error);
      }
      Ok(())
    })
  }
}

struct Input<T, S> {
  queue: SharedCore<Queue<T>>,
  attributes: Attributes,
  source: PhantomData<fn(S)>,
}

impl<T: Send + 'static, S: FlattenInput<T>> InHandler for Input<T, S> {
  fn on_push(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    let source = cx.grab::<S>(IN)?;
    if let Some(presented) = source.value_presented() {
      release(source);
      return self.queue.run(|q| q.add_presented(cx, presented));
    }
    let sink = self.queue.run(|q| {
      let id = q.next_id()?;
      let name = if q.ordered { "FlattenConcatSink" } else { "FlattenMergeSink" };
      let inlet = SubSinkInlet::new(cx, name, SlotHandler { id, queue: self.queue.clone() });
      let should_pull = !q.ordered || (cx.is_available_out(OUT) && !q.waits());
      if should_pull {
        inlet.pull()?;
      }
      let sink = inlet.sink();
      q.slots.push_back(Slot { id, inner: InnerSource::Running(inlet), failure: None });
      q.try_pull_outer(cx)?;
      Ok(sink)
    })?;
    source.run_into(sink, cx, &self.attributes)
  }

  fn on_upstream_finish(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    self.queue.run(|q| {
      if q.slots.is_empty() {
        cx.complete_stage();
      }
      Ok(())
    })
  }
}

struct Output<T>(SharedCore<Queue<T>>);

impl<T: Send + 'static> OutHandler for Output<T> {
  fn on_pull(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    self.0.run(|q| q.on_downstream_pull(cx))
  }
}

impl<T: Send + 'static, S: FlattenInput<T>> TypedFlowStage for FlattenStage<T, S> {
  type In = S;
  type Out = T;
}

impl<T: Send + 'static, S: FlattenInput<T>> FlowStage for FlattenStage<T, S> {
  type Mat = NotUsed;

  fn create_logic_and_materialized_value(
    &self,
    in_conn: usize,
    out_conn: usize,
    cx: &CreateContext<'_>,
  ) -> Result<(StageLogic, Self::Mat), StreamError> {
    let label = if self.ordered { "flattenConcat" } else { "flattenMerge" };
    let queue = SharedCore::new(
      Queue::<T> {
        slots: DropOneByOne(VecDeque::new()),
        ready: VecDeque::new(),
        next_id: 0,
        width: self.width,
        ordered: self.ordered,
      },
      label,
    );
    let mut logic = StageLogic::new(vec![in_conn], vec![out_conn]);
    logic.set_label(label);
    logic.set_attributes(cx.inherited());
    let input = Input { queue: queue.clone(), attributes: cx.inherited().clone(), source: PhantomData::<fn(S)> };
    logic.set_in_handler(0, Box::new(input));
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
