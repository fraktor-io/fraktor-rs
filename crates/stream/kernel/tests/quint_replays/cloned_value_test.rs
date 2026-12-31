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

//! A user's `Clone` and `Drop` run outside every lock of a materialized value, so they may ask that value again
//! (#3842). Pekko's `Future.value`, `Future.isCompleted` and `FlowMonitor.state` never wait
//! (`Sinks.scala:197-221`, `GraphStages.scala:182-187`).

use std::{
  future::Future,
  panic::{catch_unwind, AssertUnwindSafe},
  pin::pin,
  sync::{mpsc::channel, Arc},
  task::{Context, Poll, Waker},
};

use fraktor_stream_kernel::kernel::{
  error::StreamError,
  flow_control::{
    monitor::{FlowMonitor, FlowMonitorState, MonitorFlow},
    queue::{PullFuture, QueueSinkStage},
  },
  operators::{
    basic_sources_sinks::{HeadSink, SinkValue},
    FlowStage, SinkStage,
  },
};

use crate::{
  curious_element::{returns, CuriousElement, ElementBench, ElementHooks},
  drop_waker::waker_with_drop,
};

type Head = SinkValue<CuriousElement>;

/// `Sink.head` that has got its element.
fn completed_head(hooks: &ElementHooks) -> Head {
  let (mut bench, head) =
    ElementBench::sink(|input, cx| HeadSink::new().create_logic_and_materialized_value(input, cx));
  bench.push(hooks.element());
  head
}

fn poll(head: &Head) -> Poll<Result<CuriousElement, StreamError>> {
  pin!(head.clone()).as_mut().poll(&mut Context::from_waker(Waker::noop()))
}

fn has_element<X>(outcome: Option<Result<X, StreamError>>) -> bool {
  matches!(outcome, Some(Ok(_)))
}

/// What `ask` answers inside of the first clone that `read` makes, or `None` when the thread waits for itself.
fn asked_inside<R: Send + 'static>(
  read: impl FnOnce(&Head) -> bool + Send + 'static,
  ask: impl FnOnce(&Head) -> R + Send + 'static,
) -> Option<R> {
  let hooks = ElementHooks::default();
  let head = completed_head(&hooks);
  let (answer, answered) = channel();
  let inner = head.clone();
  hooks.on_clone(move || answer.send(ask(&inner)).expect("the test waits"));
  assert!(returns(move || read(&head))?, "the outer read has its element");
  Some(answered.recv().expect("the clone asked"))
}

fn by_value(head: &Head) -> bool {
  has_element(head.value())
}

fn by_poll(head: &Head) -> bool {
  matches!(poll(head), Poll::Ready(Ok(_)))
}

#[test]
fn clone_inside_value_sees_the_completed_sink() {
  assert_eq!(asked_inside(by_value, SinkValue::is_completed), Some(true));
}

#[test]
fn clone_inside_poll_sees_the_completed_sink() {
  assert_eq!(asked_inside(by_poll, SinkValue::is_completed), Some(true));
}

#[test]
fn clone_reads_the_value_that_it_clones() {
  for read in [by_value, by_poll] {
    assert_eq!(asked_inside(read, by_value), Some(true));
    assert_eq!(asked_inside(read, by_poll), Some(true));
  }
}

#[test]
fn clone_takes_the_value_that_it_clones() {
  let taken_once = |head: &Head| (has_element(head.take_value()), head.take_value().is_none(), head.value().is_none());
  for read in [by_value, by_poll] {
    assert_eq!(asked_inside(read, taken_once), Some((true, true, true)));
  }
}

/// The poll has seen the value when it drops its waker, and has not read it yet.
#[test]
fn poll_keeps_the_value_that_it_saw_before_a_take() {
  let by_another_thread = |head: &Head| {
    let head = head.clone();
    returns(move || has_element(head.take_value())) == Some(true)
  };
  let by_the_poll_itself = |head: &Head| has_element(head.take_value());
  for take in [by_another_thread, by_the_poll_itself] {
    let hooks = ElementHooks::default();
    let head = completed_head(&hooks);
    let (taker, polled) = (head.clone(), head.clone());
    let (answer, answered) = channel();
    let outcome = returns(move || {
      let waker = waker_with_drop(move || answer.send(take(&taker)).expect("the test waits"));
      let outcome = pin!(polled).as_mut().poll(&mut Context::from_waker(&waker));
      matches!(outcome, Poll::Ready(Ok(_)))
    });
    assert_eq!(answered.recv(), Ok(true), "the take has the element");
    assert_eq!(outcome, Some(true), "the poll lost the element that it saw");
    assert!(head.value().is_none() && head.take_value().is_none(), "the element was taken");
    assert!(matches!(poll(&head), Poll::Ready(Err(_))));
    assert_eq!(hooks.live(), 0, "nobody keeps the element");
  }
}

#[test]
fn drop_of_a_value_taken_inside_its_clone_asks_the_sink() {
  let hooks = ElementHooks::default();
  let head = completed_head(&hooks);
  let (inner, last, armed) = (head.clone(), head.clone(), hooks.clone());
  let (answer, answered) = channel();
  hooks.on_clone(move || {
    drop(inner.take_value());
    // The next one to drop is the original, which the outer read has kept.
    armed.on_drop(move || answer.send((last.is_completed(), last.value().is_none())).expect("the test waits"));
  });
  assert_eq!(returns(move || by_value(&head)), Some(true));
  assert_eq!(answered.recv().expect("the original dropped"), (true, true));
}

#[test]
fn unwinding_clone_leaves_the_value_readable() {
  let hooks = ElementHooks::default();
  let head = completed_head(&hooks);
  hooks.on_clone(|| panic!("the clone of the user fails"));
  let reader = head.clone();
  assert_eq!(returns(move || catch_unwind(AssertUnwindSafe(|| by_value(&reader))).is_err()), Some(true));
  assert_eq!(returns(move || (by_value(&head), has_element(head.take_value()))), Some((true, true)));
  assert_eq!(hooks.live(), 0, "nobody keeps the element");
}

#[test]
fn state_of_a_flow_monitor_is_read_inside_a_clone() {
  let hooks = ElementHooks::default();
  let (mut bench, monitor) = ElementBench::flow(|input, output, cx| {
    MonitorFlow::<CuriousElement>::new().create_logic_and_materialized_value(input, output, cx)
  });
  bench.push(hooks.element());
  let received = |monitor: &FlowMonitor<CuriousElement>| matches!(monitor.state(), FlowMonitorState::Received(_));
  let (inner, (answer, answered)) = (monitor.clone(), channel());
  hooks.on_clone(move || answer.send(received(&inner)).expect("the test waits"));
  assert_eq!(returns(move || received(&monitor)), Some(true), "a clone of the element waits for its own monitor");
  assert!(answered.recv().expect("the clone asked"));
}

#[test]
fn value_of_a_queue_pull_is_read_inside_a_clone() {
  let hooks = ElementHooks::default();
  let (mut bench, queue) = ElementBench::sink(|input, cx| {
    QueueSinkStage::<CuriousElement>::new(1).create_logic_and_materialized_value(input, cx)
  });
  let pull = Arc::new(queue.pull());
  bench.rest();
  bench.push(hooks.element());
  let pulled = |pull: &PullFuture<CuriousElement>| matches!(pull.value(), Some(Ok(Some(_))));
  let (inner, (answer, answered)) = (Arc::clone(&pull), channel());
  hooks.on_clone(move || answer.send(pulled(&inner)).expect("the test waits"));
  assert_eq!(returns(move || pulled(&pull)), Some(true), "a clone of the element waits for its own pull");
  assert!(answered.recv().expect("the clone asked"));
}
