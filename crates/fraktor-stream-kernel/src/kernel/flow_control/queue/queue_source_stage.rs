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

//! Reusable stage blueprint for `Source.queue(bufferSize, overflowStrategy, maxConcurrentOffers)`
//! (`QueueSource.scala:42-237`).

use alloc::{boxed::Box, collections::VecDeque, vec};
use core::marker::PhantomData;

use super::{
  offer_future::OfferPromise,
  source_queue_with_complete::{InboxOffer, QueueInput},
  QueueOfferResult, SourceQueueWithComplete,
};
use crate::kernel::{
  error::{AbruptStageTerminationError, BufferOverflowError, StreamError},
  operators::{OverflowStrategy, SharedCore, SourceStage},
  shape::OutletId,
  stage::{callback::FeedbackPromise, CreateContext, OutHandler, StageContext, StageLogic},
};

const OUT: OutletId = OutletId::new(0);
const TOO_MANY_OFFERS: &str =
  "IllegalStateException: You have to wait for previous offer to be resolved to send another request";

/// Reusable backpressured source queue stage (`QueueSource`).
pub struct QueueSourceStage<T> {
  max_buffer: usize,
  overflow_strategy: OverflowStrategy,
  max_concurrent_offers: usize,
  _element: PhantomData<fn() -> T>,
}

impl<T> Clone for QueueSourceStage<T> {
  fn clone(&self) -> Self {
    Self {
      max_buffer: self.max_buffer,
      overflow_strategy: self.overflow_strategy,
      max_concurrent_offers: self.max_concurrent_offers,
      _element: PhantomData,
    }
  }
}

impl<T> QueueSourceStage<T> {
  /// Creates a `QueueSourceStage` with the given capacity, overflow strategy, and concurrent offer limit.
  ///
  /// # Panics
  ///
  /// Panics if `max_concurrent_offers == 0` (`QueueSource.scala:49`).
  #[must_use]
  pub fn new(max_buffer: usize, overflow_strategy: OverflowStrategy, max_concurrent_offers: usize) -> Self {
    assert!(max_concurrent_offers > 0, "maxConcurrentOffers must be greater than 0");
    Self { max_buffer, overflow_strategy, max_concurrent_offers, _element: PhantomData }
  }
}

struct QueueState<T> {
  buffer: VecDeque<T>,
  pending_offers: VecDeque<(T, OfferPromise)>,
  terminating: bool,
  max_buffer: usize,
  overflow_strategy: OverflowStrategy,
  max_concurrent_offers: usize,
  watch_completion: FeedbackPromise,
}

impl<T: Send + 'static> QueueState<T> {
  fn handle_offer(&mut self, mut inbox: InboxOffer<T>, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    let Some((elem, promise)) = inbox.take() else {
      return Ok(());
    };
    if self.terminating {
      drop(elem);
      promise.complete(Ok(QueueOfferResult::Dropped));
    } else if self.max_buffer == 0 {
      if cx.is_available_out(OUT) {
        cx.push(OUT, elem).map_err(StreamError::from_protocol)?;
        promise.complete(Ok(QueueOfferResult::Enqueued));
      } else if self.pending_offers.len() < self.max_concurrent_offers {
        self.pending_offers.push_back((elem, promise));
      } else {
        self.handle_overflow(elem, promise, cx, true);
      }
    } else if self.buffer.len() < self.max_buffer {
      if self.buffer.is_empty() && cx.is_available_out(OUT) {
        cx.push(OUT, elem).map_err(StreamError::from_protocol)?;
      } else {
        self.buffer.push_back(elem);
      }
      promise.complete(Ok(QueueOfferResult::Enqueued));
    } else {
      self.handle_overflow(elem, promise, cx, false);
    }
    Ok(())
  }

  fn handle_overflow(&mut self, elem: T, promise: OfferPromise, cx: &mut StageContext<'_>, zero_buf: bool) {
    match self.overflow_strategy {
      | OverflowStrategy::Backpressure if !zero_buf && self.pending_offers.len() < self.max_concurrent_offers => {
        self.pending_offers.push_back((elem, promise));
      },
      | OverflowStrategy::Backpressure => {
        drop(elem);
        promise.complete(Err(StreamError::from_message(TOO_MANY_OFFERS)));
      },
      | OverflowStrategy::Fail => {
        drop(elem);
        let err = StreamError::from_error(BufferOverflowError::new(u32::try_from(self.max_buffer).unwrap_or(u32::MAX)));
        promise.complete(Ok(QueueOfferResult::Failure(err.clone())));
        self.watch_completion.complete(Err(err.clone()));
        cx.fail_stage(err);
      },
      | OverflowStrategy::DropHead | OverflowStrategy::DropBuffer if zero_buf => {
        if let Some((dropped, old_promise)) = self.pending_offers.pop_front() {
          drop(dropped);
          old_promise.complete(Ok(QueueOfferResult::Dropped));
        }
        self.pending_offers.push_back((elem, promise));
      },
      | OverflowStrategy::DropTail if zero_buf => {
        drop(elem);
        promise.complete(Ok(QueueOfferResult::Dropped));
      },
      | OverflowStrategy::DropHead | OverflowStrategy::DropTail | OverflowStrategy::DropBuffer => {
        match self.overflow_strategy {
          | OverflowStrategy::DropHead => drop(self.buffer.pop_front()),
          | OverflowStrategy::DropTail => drop(self.buffer.pop_back()),
          | _ => self.buffer.clear(),
        }
        self.buffer.push_back(elem);
        promise.complete(Ok(QueueOfferResult::Enqueued));
      },
    }
  }

  fn finish_if_drained(&self, cx: &mut StageContext<'_>) {
    if self.terminating && self.buffer.is_empty() && self.pending_offers.is_empty() {
      self.watch_completion.complete(Ok(()));
      cx.complete_stage();
    }
  }

  fn handle_pull(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    if let Some(elem) = self.buffer.pop_front() {
      cx.push(OUT, elem).map_err(StreamError::from_protocol)?;
      if let Some((pending_elem, pending_promise)) = self.pending_offers.pop_front() {
        self.buffer.push_back(pending_elem);
        pending_promise.complete(Ok(QueueOfferResult::Enqueued));
      }
    } else if let Some((pending_elem, pending_promise)) = self.pending_offers.pop_front() {
      cx.push(OUT, pending_elem).map_err(StreamError::from_protocol)?;
      pending_promise.complete(Ok(QueueOfferResult::Enqueued));
    }
    self.finish_if_drained(cx);
    Ok(())
  }

  fn handle_downstream_finish(&mut self, cx: &mut StageContext<'_>) {
    self.buffer.clear();
    for (elem, promise) in self.pending_offers.drain(..) {
      drop(elem);
      promise.complete(Ok(QueueOfferResult::QueueClosed));
    }
    self.watch_completion.complete(Ok(()));
    cx.complete_stage();
  }
}

struct QueueOutHandler<T>(SharedCore<QueueState<T>>);

impl<T: Send + 'static> OutHandler for QueueOutHandler<T> {
  fn on_pull(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    self.0.run(|state| state.handle_pull(cx))
  }

  fn on_downstream_finish(&mut self, cx: &mut StageContext<'_>, cause: Option<StreamError>) -> Result<(), StreamError> {
    drop(cause);
    self.0.run(|state| {
      state.handle_downstream_finish(cx);
      Ok(())
    })
  }
}

impl<T: Send + 'static> SourceStage for QueueSourceStage<T> {
  type Mat = SourceQueueWithComplete<T>;

  fn create_logic_and_materialized_value(
    &self,
    out_conn: usize,
    cx: &CreateContext<'_>,
  ) -> Result<(StageLogic, Self::Mat), StreamError> {
    let watch_completion = FeedbackPromise::new();
    let state = SharedCore::new(
      QueueState::<T> {
        buffer: VecDeque::new(),
        pending_offers: VecDeque::new(),
        terminating: false,
        max_buffer: self.max_buffer,
        overflow_strategy: self.overflow_strategy,
        max_concurrent_offers: self.max_concurrent_offers,
        watch_completion: watch_completion.clone(),
      },
      "queueSource",
    );
    let mut logic = StageLogic::new(vec![], vec![out_conn]);
    logic.set_label("queueSource");
    logic.set_cancellation_strategy(cx.inherited().effective_cancellation_strategy());
    let cb_state = state.clone();
    let callback = logic.async_callback(move |stage_cx, input: QueueInput<T>| {
      cb_state.run(|inner| match input {
        | QueueInput::Offer(inbox) => inner.handle_offer(inbox, stage_cx),
        | QueueInput::Completion => {
          inner.terminating = true;
          inner.finish_if_drained(stage_cx);
          Ok(())
        },
        | QueueInput::Failure(err) => {
          inner.watch_completion.complete(Err(err.clone()));
          stage_cx.fail_stage(err);
          Ok(())
        },
      })
    });
    logic.set_out_handler(0, Box::new(QueueOutHandler(state)));
    let stop_watch = watch_completion.clone();
    logic.set_post_stop_fallible(move || {
      stop_watch.complete(Err(StreamError::from_error(AbruptStageTerminationError::new("Stage stopped abruptly"))));
      Ok(())
    });
    Ok((logic, SourceQueueWithComplete::new(callback, watch_completion)))
  }
}
