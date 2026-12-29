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

//! What a source queue tells at its end, and what it does without a buffer (`QueueSource.scala:71-134`).

use alloc::{boxed::Box, string::ToString, vec};

use super::QueueSourceStage;
use crate::kernel::{
  attributes::Attributes,
  error::{AbruptTerminationError, BufferOverflowError, StreamDetachedError, StreamError},
  flow_control::queue::{OfferFuture, QueueOfferResult, SourceQueueWithComplete},
  interpreter::{Connection, GraphInterpreter},
  operators::{OverflowStrategy, SourceStage},
  shape::InletId,
  stage::{CreateContext, InHandler, MaterializationEnv, StageContext, StageLogic},
};

const IN: InletId = InletId::new(0);

struct Ignoring;

impl InHandler for Ignoring {
  fn on_push(&mut self, _: &mut StageContext<'_>) -> Result<(), StreamError> {
    Ok(())
  }
}

/// A queue in front of a receiver that does nothing by itself.
fn running_queue(buffer: usize, strategy: OverflowStrategy) -> (GraphInterpreter, SourceQueueWithComplete<u32>) {
  let (attributes, env) = (Attributes::none(), MaterializationEnv::empty());
  let (logic, queue) = QueueSourceStage::new(buffer, strategy, 1)
    .create_logic_and_materialized_value(0, &CreateContext::new(&attributes, &env))
    .expect("a queue");
  let mut receiver = StageLogic::new(vec![0], vec![]);
  receiver.set_in_handler(0, Box::new(Ignoring));
  let mut graph = GraphInterpreter::new(vec![logic, receiver], vec![Connection::new(Some((0, 0)), Some((1, 0)))]);
  graph.init();
  (graph, queue)
}

fn is_dropped(offer: &OfferFuture) -> bool {
  matches!(offer.value(), Some(Ok(QueueOfferResult::Dropped)))
}

/// `postStop` fails the completion with `StreamDetachedException` (`QueueSource.scala:71-74`).
#[test]
fn an_abrupt_stop_detaches_the_queue_and_its_offers() {
  let (mut graph, queue) = running_queue(1, OverflowStrategy::Backpressure);
  let (watch, unhandled) = (queue.watch_completion(), queue.offer(1));

  graph.try_abort(StreamError::from_error(AbruptTerminationError::new("abrupt".to_string())));

  let error = watch.value().expect("an end").expect_err("a failure");
  assert!(error.downcast_ref::<StreamDetachedError>().is_some(), "got {error}");
  for offer in [unhandled, queue.offer(2)] {
    let error = offer.value().expect("an answer").expect_err("a failure");
    assert!(error.downcast_ref::<StreamDetachedError>().is_some(), "got {error}");
  }
}

/// The receiver's cause does not count here (`QueueSource.scala:191-195`).
#[test]
fn a_failure_behind_the_queue_completes_the_watch() {
  let (mut graph, queue) = running_queue(1, OverflowStrategy::Backpressure);
  let (watch, first, waiting) = (queue.watch_completion(), queue.offer(1), queue.offer(2));
  graph.run_async_inputs(2, 16);
  assert!(matches!(first.value(), Some(Ok(QueueOfferResult::Enqueued))) && waiting.value().is_none());

  graph.with_stage_context(1, |cx| cx.cancel(IN, Some(StreamError::from_message("oops")))).expect("the receiver");
  graph.execute(16);

  assert!(matches!(watch.value(), Some(Ok(()))));
  assert!(matches!(waiting.value(), Some(Ok(QueueOfferResult::QueueClosed))));
}

/// Without a buffer the strategy decides on the offer that waits (`QueueSource.scala:136-172`).
#[test]
fn a_queue_without_a_buffer_applies_its_strategy_to_the_waiting_offer() {
  for (strategy, drops_the_first) in
    [(OverflowStrategy::DropHead, true), (OverflowStrategy::DropBuffer, true), (OverflowStrategy::DropTail, false)]
  {
    let (mut graph, queue) = running_queue(0, strategy);
    let (first, second) = (queue.offer(1), queue.offer(2));
    graph.run_async_inputs(2, 16);
    assert_eq!((is_dropped(&first), is_dropped(&second)), (drops_the_first, !drops_the_first), "{strategy:?}");
  }
}

/// The offer that waited gets no answer (`QueueSource.scala:158-162`).
#[test]
fn a_queue_without_a_buffer_fails_on_the_second_offer() {
  let (mut graph, queue) = running_queue(0, OverflowStrategy::Fail);
  let (watch, first, second) = (queue.watch_completion(), queue.offer(1), queue.offer(2));
  graph.run_async_inputs(2, 16);

  assert!(first.value().is_none());
  let Some(Ok(QueueOfferResult::Failure(error))) = second.value() else { panic!("the second offer should fail") };
  assert!(error.downcast_ref::<BufferOverflowError>().is_some());
  let watched = watch.value().expect("an end").expect_err("a failure");
  assert!(watched.downcast_ref::<BufferOverflowError>().is_some());
}

#[test]
#[should_panic(expected = "maxConcurrentOffers must be greater than 0")]
fn a_queue_without_concurrent_offers_is_refused() {
  drop(QueueSourceStage::<u32>::new(1, OverflowStrategy::Backpressure, 0));
}
