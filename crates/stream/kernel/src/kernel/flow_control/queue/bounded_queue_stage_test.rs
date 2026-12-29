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

//! How a bounded source queue tells its end (`BoundedSourceQueue.scala:64-74,153-160`).

use alloc::{boxed::Box, string::ToString, sync::Arc, vec};

use super::BoundedQueueStage;
use crate::kernel::{
  attributes::Attributes,
  error::{AbruptTerminationError, NoMoreElementsNeededError, StreamDetachedError, StreamError},
  flow_control::queue::{BoundedSourceQueue, QueueError, QueueOfferResult},
  interpreter::{Connection, GraphInterpreter},
  operators::SourceStage,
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

/// A queue of two elements, in front of a receiver that does nothing by itself.
fn running_queue() -> (GraphInterpreter, BoundedSourceQueue<Arc<()>>) {
  let (attributes, env) = (Attributes::none(), MaterializationEnv::empty());
  let (logic, queue) = BoundedQueueStage::new(2)
    .create_logic_and_materialized_value(0, &CreateContext::new(&attributes, &env))
    .expect("a queue");
  let mut receiver = StageLogic::new(vec![0], vec![]);
  receiver.set_in_handler(0, Box::new(Ignoring));
  let mut graph = GraphInterpreter::new(vec![logic, receiver], vec![Connection::new(Some((0, 0)), Some((1, 0)))]);
  graph.init();
  (graph, queue)
}

fn receiver_cancels(graph: &mut GraphInterpreter, cause: Option<StreamError>) {
  graph.with_stage_context(1, |cx| cx.cancel(IN, cause)).expect("the receiver");
  graph.execute(16);
}

fn failure(queue: &BoundedSourceQueue<Arc<()>>) -> StreamError {
  match queue.offer(Arc::new(())) {
    | QueueOfferResult::Failure(error) => error,
    | other => panic!("the queue should have failed, but it answered {other:?}"),
  }
}

/// `onDownstreamFinish` stores the cause itself (`BoundedSourceQueue.scala:64-67`).
#[test]
fn a_failure_behind_the_queue_is_the_answer_to_later_offers() {
  let (mut graph, queue) = running_queue();
  let (element, cause) = (Arc::new(()), StreamError::from_message("oops"));
  assert!(matches!(queue.offer(element.clone()), QueueOfferResult::Enqueued));

  receiver_cancels(&mut graph, Some(cause.clone()));

  let error = failure(&queue);
  assert!(error.same_instance(&cause), "expected the cause of the cancellation, got {error}");
  assert!(graph.is_completed() && queue.is_completed());
  assert_eq!((queue.size(), Arc::strong_count(&element)), (0, 1), "the queue lets go of its elements");
}

/// A cancellation without a cause is `NoMoreElementsNeeded` (`GraphStage.scala:768`).
#[test]
fn a_receiver_that_needs_no_more_is_the_answer_to_later_offers() {
  let (mut graph, queue) = running_queue();

  receiver_cancels(&mut graph, None);

  let error = failure(&queue);
  assert!(error.downcast_ref::<NoMoreElementsNeededError>().is_some(), "got {error}");
}

/// Only the first end counts (`BoundedSourceQueue.scala:153-160`).
#[test]
fn a_cancellation_does_not_replace_an_earlier_end() {
  let (mut completed, closed) = running_queue();
  assert!(matches!(closed.offer(Arc::new(())), QueueOfferResult::Enqueued));
  closed.complete().expect("the first end");
  receiver_cancels(&mut completed, Some(StreamError::from_message("oops")));
  assert!(matches!(closed.offer(Arc::new(())), QueueOfferResult::QueueClosed));
  assert_eq!(closed.size(), 0);

  let (mut failing, failed) = running_queue();
  let cause = StreamError::from_message("the queue failed");
  failed.fail(cause.clone()).expect("the first end");
  receiver_cancels(&mut failing, Some(StreamError::from_message("oops")));
  assert!(failure(&failed).same_instance(&cause));
}

/// `fail(ex)` (`BoundedSourceQueue.scala:142-147`).
#[test]
fn the_failure_of_the_holder_is_the_answer_to_later_offers() {
  let (mut graph, queue) = running_queue();
  let cause = StreamError::from_message("the queue failed");
  queue.fail(cause.clone()).expect("the first end");
  graph.run_async_inputs(1, 16);

  assert!(graph.is_completed());
  assert!(failure(&queue).same_instance(&cause));
  let again = queue.complete().expect_err("the queue is over");
  assert_eq!(again.downcast_ref(), Some(&QueueError::AlreadyCompleted));
}

/// `postStop` (`BoundedSourceQueue.scala:69-74`).
#[test]
fn an_abrupt_stop_detaches_the_queue() {
  let (mut graph, queue) = running_queue();
  assert!(matches!(queue.offer(Arc::new(())), QueueOfferResult::Enqueued));

  graph.try_abort(StreamError::from_error(AbruptTerminationError::new("abrupt".to_string())));

  assert_eq!((queue.is_completed(), queue.size()), (true, 0));
  assert!(failure(&queue).downcast_ref::<StreamDetachedError>().is_some());
}

#[test]
#[should_panic(expected = "bufferSize must be greater than 0")]
fn a_queue_without_a_buffer_is_refused() {
  drop(BoundedQueueStage::<u32>::new(0));
}
