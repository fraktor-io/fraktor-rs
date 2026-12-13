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

//! Ported from Pekko's `org.apache.pekko.pattern.PipeToSpec`.

use core::cell::Cell;
use core::error::Error;
use core::fmt;
use core::future::{poll_fn, ready, Future, Ready};
use core::pin::{pin, Pin};
use core::task::{Context, Poll, Waker};
use core::time::Duration;

use fraktor_actor_kernel::kernel::actor::actor_ref::ActorRef;
use fraktor_actor_kernel::kernel::actor::{Actor, ActorContext, Props, Status};
use fraktor_actor_kernel::kernel::message::Message;
use fraktor_actor_kernel::kernel::pattern::{pipe_to, pipe_to_selection};
use fraktor_testkit::{fraktorspec::FraktorSpec, test_kit::TestProbe};

use fraktor_actor_kernel::kernel::actor::supervision::ActorError;
const VALUE: i32 = 42;

#[derive(Debug)]
struct Failed;

impl fmt::Display for Failed {
  fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
    formatter.write_str("failed")
  }
}

impl Error for Failed {}

struct ForwardTo(ActorRef);

impl Actor for ForwardTo {
  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    self.0.forward(message, context);
    Ok(())
  }
}

fn probe() -> (FraktorSpec, TestProbe) {
  let mut spec = FraktorSpec::new("PipeToSpec");
  let probe = TestProbe::new(spec.system_mut());
  (spec, probe)
}

fn completed_value() -> Ready<Result<i32, Failed>> {
  ready(Ok(VALUE))
}

fn controlled_value(complete: &Cell<bool>) -> impl Future<Output = Result<i32, Failed>> + '_ {
  poll_fn(|_| if complete.get() { Poll::Ready(Ok(VALUE)) } else { Poll::Pending })
}

fn poll<T>(future: Pin<&mut impl Future<Output = T>>) -> Poll<T> {
  future.poll(&mut Context::from_waker(Waker::noop()))
}

fn finish(future: impl Future<Output = ()>) {
  assert_eq!(poll(pin!(future)), Poll::Ready(()));
}

fn expect_failure(probe: &mut TestProbe) {
  let status = probe.expect_msg_type::<Status>();
  let cause = status.cause().expect("expected a failure status");
  assert!(cause.is::<Failed>());
  assert_eq!(cause.to_string(), "failed");
}

// PipeTo must: work
#[test]
fn pipe_to_actor_sends_value() {
  let (mut spec, mut probe) = probe();
  let actor = probe.ref_handle();
  let complete = Cell::new(false);
  let mut delivery = pin!(pipe_to(controlled_value(&complete), &actor, spec.system().dead_letters()));

  assert_eq!(poll(delivery.as_mut()), Poll::Pending);
  spec.system_mut().run_until_idle();
  probe.expect_no_message(Duration::ZERO);
  complete.set(true);
  assert_eq!(poll(delivery.as_mut()), Poll::Ready(()));
  spec.system_mut().run_until_idle();
  assert_eq!(probe.expect_msg_type::<i32>(), VALUE);
  probe.expect_no_message(Duration::ZERO);
}

// PipeTo must: signal failure
#[test]
fn pipe_to_actor_sends_failure() {
  let (spec, mut probe) = probe();
  finish(pipe_to(ready(Err::<i32, _>(Failed)), &probe.ref_handle(), spec.system().dead_letters()));
  expect_failure(&mut probe);
}

// PipeTo must: pick up an implicit sender()
#[test]
fn pipe_to_actor_keeps_sender() {
  let (spec, mut probe) = probe();
  let sender = spec.test_actor();
  finish(pipe_to(completed_value(), &probe.ref_handle(), sender.clone()));
  assert_eq!(probe.expect_msg_type::<i32>(), VALUE);
  assert_eq!(probe.last_message().sender(), &sender);
}

// PipeTo must: work in Java form
#[test]
fn java_form_pipes_to_actor() {
  let (spec, mut probe) = probe();
  let sender = spec.system().dead_letters();
  finish(pipe_to(completed_value(), &probe.ref_handle(), sender.clone()));
  assert_eq!(probe.expect_msg_type::<i32>(), VALUE);
  assert_eq!(probe.last_message().sender(), &sender);
}

// PipeTo must: work in Java form with sender()
#[test]
fn java_form_pipes_to_actor_with_sender() {
  let (spec, mut probe) = probe();
  finish(pipe_to(completed_value(), &probe.ref_handle(), spec.test_actor()));
  assert_eq!(probe.expect_msg_type::<i32>(), VALUE);
  assert_eq!(probe.last_message().sender(), &spec.test_actor());
}

// PipeToSelection must: work
#[test]
fn pipe_to_selection_sends_value() {
  let (mut spec, mut probe) = probe();
  let target = probe.ref_handle();
  let child_path = target.path().with_child("forwarder");
  let selection = spec.system().actor_selection(&child_path);
  let complete = Cell::new(false);
  let mut delivery = pin!(pipe_to_selection(controlled_value(&complete), &selection, spec.system().dead_letters()));

  assert_eq!(poll(delivery.as_mut()), Poll::Pending);
  probe.child_actor_of_named(Props::new(move || ForwardTo(target.clone())), "forwarder");
  complete.set(true);
  assert_eq!(poll(delivery.as_mut()), Poll::Ready(()));
  spec.system_mut().run_until_idle();
  assert_eq!(probe.expect_msg_type::<i32>(), VALUE);
  probe.expect_no_message(Duration::ZERO);
}

// PipeToSelection must: signal failure
#[test]
fn pipe_to_selection_sends_failure() {
  let (spec, mut probe) = probe();
  let selection = spec.system().actor_selection(&probe.ref_handle().path());
  finish(pipe_to_selection(ready(Err::<i32, _>(Failed)), &selection, spec.system().dead_letters()));
  expect_failure(&mut probe);
}

// PipeToSelection must: pick up an implicit sender()
#[test]
fn pipe_to_selection_keeps_sender() {
  let (spec, mut probe) = probe();
  let selection = spec.system().actor_selection(&probe.ref_handle().path());
  let sender = spec.test_actor();
  finish(pipe_to_selection(completed_value(), &selection, sender.clone()));
  assert_eq!(probe.expect_msg_type::<i32>(), VALUE);
  assert_eq!(probe.last_message().sender(), &sender);
}

// PipeToSelection must: work in Java form
#[test]
fn java_form_pipes_to_selection() {
  let (spec, mut probe) = probe();
  let selection = spec.system().actor_selection(&probe.ref_handle().path());
  let sender = spec.system().dead_letters();
  finish(pipe_to_selection(completed_value(), &selection, sender.clone()));
  assert_eq!(probe.expect_msg_type::<i32>(), VALUE);
  assert_eq!(probe.last_message().sender(), &sender);
}

// PipeToSelection must: work in Java form with sender()
#[test]
fn java_form_pipes_to_selection_with_sender() {
  let (spec, mut probe) = probe();
  let selection = spec.system().actor_selection(&probe.ref_handle().path());
  finish(pipe_to_selection(completed_value(), &selection, spec.test_actor()));
  assert_eq!(probe.expect_msg_type::<i32>(), VALUE);
  assert_eq!(probe.last_message().sender(), &spec.test_actor());
}
