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

//! Bounded flattening of inner sources through [`SubSinkInlet`]
//! (`StreamOfStreams.scala:214-259`, `FlattenConcat.scala:75-138,225-340`).

use alloc::{boxed::Box, collections::VecDeque, vec};
use core::{marker::PhantomData, num::NonZeroUsize};

use crate::kernel::{
  error::{NoMoreElementsNeededError, StreamError},
  operators::{FlowStage, SharedCore},
  shape::{InletId, OutletId},
  stage::{CreateContext, InHandler, OutHandler, StageContext, StageLogic},
  substream::sink::{SubSink, SubSinkInlet, SubSinkInletHandler},
  traversal::NotUsed,
};

const IN: InletId = InletId::new(0);
const OUT: OutletId = OutletId::new(0);

/// Binder for an inner source pushed to the inlet of a [`FlattenStage`].
///
/// The stage creates a [`SubSinkInlet`] for each inner source and hands its [`SubSink`] to this
/// binder so the inner source is wired into the substream sink.
pub type FlattenSubSource<T> = Box<dyn FnOnce(SubSink<T>) -> Result<(), StreamError> + Send>;

/// Flattens a bounded number of inner sources into a single outlet using [`SubSinkInlet`].
///
/// The elements of its inlet are inner source binders ([`FlattenSubSource<T>`]).
pub struct FlattenStage<T> {
  width: NonZeroUsize,
  ordered: bool,
  element: PhantomData<fn() -> T>,
}

impl<T> FlattenStage<T> {
  /// Allows any ready source to satisfy the next request (`FlattenMerge`,
  /// `StreamOfStreams.scala:214-259`).
  #[must_use]
  pub const fn merge(breadth: NonZeroUsize) -> Self {
    Self { width: breadth, ordered: false, element: PhantomData }
  }

  /// Starts sources concurrently but drains each in arrival order (`FlattenConcat`,
  /// `FlattenConcat.scala:75-138,225-340`).
  ///
  /// Only the first source is pulled for elements, one for each request from downstream. The
  /// source after it is pulled once as soon as it becomes the first (`FlattenConcat.scala:334-337`).
  #[must_use]
  pub const fn concat(parallelism: NonZeroUsize) -> Self {
    Self { width: parallelism, ordered: true, element: PhantomData }
  }
}

struct Slot<T> {
  id: u64,
  inlet: SubSinkInlet<T>,
  failure: Option<StreamError>,
}

struct Queue<T> {
  slots: VecDeque<Slot<T>>,
  next_id: u64,
  width: NonZeroUsize,
  ordered: bool,
}

impl<T: Send + 'static> Queue<T> {
  fn is_head(&self, id: u64) -> bool {
    self.slots.front().is_some_and(|slot| slot.id == id)
  }

  fn try_pull_inlet(inlet: &SubSinkInlet<T>) -> Result<(), StreamError> {
    if !inlet.is_closed() && !inlet.has_been_pulled() {
      inlet.pull()?;
    }
    Ok(())
  }

  fn try_pull_outer(&self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    if !cx.is_closed_in(IN) && !cx.has_been_pulled(IN) && self.slots.len() < self.width.get() {
      cx.pull(IN).map_err(StreamError::from_protocol)?;
    }
    Ok(())
  }

  fn cancel_inflight(&mut self, cause: Option<StreamError>) {
    while let Some(slot) = self.slots.pop_front() {
      slot.inlet.cancel(cause.clone());
    }
  }

  fn cancel_inflight_no_more_elements(&mut self) {
    self.cancel_inflight(Some(StreamError::from_error(NoMoreElementsNeededError)));
  }

  fn fail_and_cancel_inflight(&mut self, cx: &mut StageContext<'_>, error: StreamError) {
    self.cancel_inflight_no_more_elements();
    cx.fail_stage(error);
  }

  /// `FlattenConcat.scala:102-122` — push from the current head source or advance if closed.
  fn push_out_ordered(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    loop {
      let Some(head) = self.slots.front() else {
        if cx.is_closed_in(IN) {
          cx.complete_stage();
        } else if !cx.has_been_pulled(IN) {
          cx.pull(IN).map_err(StreamError::from_protocol)?;
        }
        return Ok(());
      };
      if head.inlet.is_available() {
        let elem = head.inlet.grab()?;
        let closed = head.inlet.is_closed();
        cx.push(OUT, elem).map_err(StreamError::from_protocol)?;
        if closed {
          self.handle_head_closed_ordered(cx)?;
        }
        return Ok(());
      }
      if head.inlet.is_closed() {
        if self.handle_head_closed_ordered(cx)? {
          continue;
        }
        return Ok(());
      }
      Self::try_pull_inlet(&head.inlet)?;
      return Ok(());
    }
  }

  /// Returns `true` if the head was removed without failing and another source may be ready.
  fn handle_head_closed_ordered(&mut self, cx: &mut StageContext<'_>) -> Result<bool, StreamError> {
    let failure = self.slots.front_mut().and_then(|slot| slot.failure.take());
    if let Some(error) = failure {
      self.fail_and_cancel_inflight(cx, error);
      return Ok(false);
    }
    self.remove_head_ordered(cx)?;
    Ok(false)
  }

  /// `FlattenConcat.scala:293-338` — dequeue head, pull outer if needed, and drive the new head.
  fn remove_head_ordered(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    drop(self.slots.pop_front());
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
      Self::try_pull_inlet(&next.inlet)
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
    if let Some(idx) = self.slots.iter().position(|slot| slot.inlet.is_available()) {
      let elem = self.slots[idx].inlet.grab()?;
      let closed = self.slots[idx].inlet.is_closed();
      cx.push(OUT, elem).map_err(StreamError::from_protocol)?;
      if closed {
        let removed = self.slots.remove(idx);
        if let Some(error) = removed.and_then(|s| s.failure) {
          self.fail_and_cancel_inflight(cx, error);
          return Ok(());
        }
        self.after_remove_unordered(cx)?;
      } else {
        Self::try_pull_inlet(&self.slots[idx].inlet)?;
      }
      return Ok(());
    }
    if self.slots.is_empty() {
      if cx.is_closed_in(IN) {
        cx.complete_stage();
      } else {
        self.try_pull_outer(cx)?;
      }
    }
    Ok(())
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
        let elem = inlet.grab()?;
        cx.push(OUT, elem).map_err(StreamError::from_protocol)?;
        if !inlet.is_closed() {
          Queue::try_pull_inlet(inlet)?;
        }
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
        drop(q.slots.remove(idx));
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
      if q.ordered {
        if let Some(slot) = q.slots.iter_mut().find(|slot| slot.id == self.id) {
          slot.failure = Some(error.clone());
        }
        if q.is_head(self.id) {
          q.fail_and_cancel_inflight(cx, error);
        }
      } else {
        q.fail_and_cancel_inflight(cx, error);
      }
      Ok(())
    })
  }
}

struct Input<T> {
  queue: SharedCore<Queue<T>>,
}

impl<T: Send + 'static> InHandler for Input<T> {
  fn on_push(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    let binder = cx.grab::<FlattenSubSource<T>>(IN)?;
    let sink = self.queue.run(|q| {
      if q.slots.len() == q.width.get() {
        return Err(StreamError::from_message("flatten capacity exceeded"));
      }
      let id = q.next_id;
      q.next_id = id.checked_add(1).ok_or_else(|| StreamError::from_message("substream id exhausted"))?;
      let inlet = SubSinkInlet::new(cx, SlotHandler { id, queue: self.queue.clone() });
      let should_pull = !q.ordered || (cx.is_available_out(OUT) && q.slots.is_empty());
      if should_pull {
        inlet.pull()?;
      }
      let sink = inlet.sink();
      q.slots.push_back(Slot { id, inlet, failure: None });
      q.try_pull_outer(cx)?;
      Ok(sink)
    })?;
    binder(sink)
  }

  fn on_upstream_finish(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    self.queue.run(|q| {
      if q.slots.is_empty() {
        cx.complete_stage();
      }
      Ok(())
    })
  }

  fn on_upstream_failure(&mut self, cx: &mut StageContext<'_>, error: StreamError) -> Result<(), StreamError> {
    self.queue.run(|q| {
      q.fail_and_cancel_inflight(cx, error);
      Ok(())
    })
  }
}

struct Output<T>(SharedCore<Queue<T>>);

impl<T: Send + 'static> OutHandler for Output<T> {
  fn on_pull(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    self.0.run(|q| q.on_downstream_pull(cx))
  }

  fn on_downstream_finish(&mut self, cx: &mut StageContext<'_>, cause: Option<StreamError>) -> Result<(), StreamError> {
    self.0.run(|q| {
      let effective = cause.clone().or_else(|| Some(StreamError::from_error(NoMoreElementsNeededError)));
      q.cancel_inflight(effective);
      cx.cancel_stage(cause);
      Ok(())
    })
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
    logic.set_attributes(cx.inherited());
    logic.set_in_handler(0, Box::new(Input { queue: queue.clone() }));
    logic.set_out_handler(0, Box::new(Output(queue.clone())));
    logic.set_post_stop_fallible(move || {
      queue.run(|q| {
        q.cancel_inflight_no_more_elements();
        Ok(())
      })
    });
    Ok((logic, NotUsed))
  }
}
