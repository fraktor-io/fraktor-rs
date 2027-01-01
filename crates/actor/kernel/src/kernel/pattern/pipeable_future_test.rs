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

//! What a piped future gives to its recipients and to whoever awaits it, for each kind of
//! value (`PipeToSupport.scala:30-53`).

use alloc::boxed::Box;
use alloc::collections::VecDeque;
use alloc::format;
use alloc::vec::Vec;
use core::any::Any;
use core::error::Error;
use core::future::{poll_fn, Future};
use core::mem;
use core::pin::Pin;
use core::task::{Context, Poll, Waker};
use std::sync::Mutex;

use fraktor_actor_port::ExecutionFailure;

use super::PipeableFuture;
use crate::kernel::actor::actor_ref::ActorRef;
use crate::kernel::actor::actor_system::ActorSystem;
use crate::kernel::actor::error::ActorKilledError;
use crate::kernel::actor::scheduler::TaskExecutor;
use crate::kernel::actor::Status;
use crate::kernel::message::Message;
use crate::kernel::pattern::pipe;
use crate::kernel::sync::Arc;
use crate::kernel::tests::{ChannelBoundary, FailingReports};

type Ended<T> = Result<T, ActorKilledError>;

/// A dispatcher that runs its tasks when the test says so.
#[derive(Default)]
struct Held(Mutex<VecDeque<Box<dyn FnOnce() + Send>>>);

impl Held {
  fn next(&self) -> Option<Box<dyn FnOnce() + Send>> {
    self.0.lock().unwrap().pop_front()
  }

  /// Runs each task, also those that a task brings.
  fn run(&self) {
    while let Some(task) = self.next() {
      task();
    }
  }
}

impl TaskExecutor for Held {
  fn execute(&self, task: Box<dyn FnOnce() + Send>) -> Result<(), ExecutionFailure> {
    self.0.lock().unwrap().push_back(task);
    Ok(())
  }
}

/// When the future that is piped has its result.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum Ends {
  BeforeThePipe,
  AfterThePipe,
}

const EACH_END: [Ends; 2] = [Ends::BeforeThePipe, Ends::AfterThePipe];

struct Work<T> {
  outcome: Option<Ended<T>>,
  waker: Option<Waker>,
}

/// One future, `future.pipeTo(recipient)`, and what the recipient has got.
struct Piping<T> {
  system: ActorSystem,
  recipient: ActorRef,
  dispatcher: Arc<Held>,
  received: Arc<Mutex<Vec<Message>>>,
  work: Arc<Mutex<Work<T>>>,
  later: Option<Ended<T>>,
  piped: PipeableFuture<T>,
}

impl<T: Any + Send + Sync + Clone> Piping<T> {
  fn new(outcome: Ended<T>, ends: Ends) -> Self {
    let mut system = ActorSystem::new("PipeableFuture", Arc::new(ChannelBoundary::new()));
    let received = Arc::new(Mutex::new(Vec::new()));
    let sink = Arc::clone(&received);
    let recipient = system.function_ref("recipient", move |_: Option<&ActorRef>, message: Message| {
      sink.lock().unwrap().push(message);
    });
    let (now, later) = match ends {
      | Ends::BeforeThePipe => (Some(outcome), None),
      | Ends::AfterThePipe => (None, Some(outcome)),
    };
    let work = Arc::new(Mutex::new(Work { outcome: now, waker: None }));
    let ending = Arc::clone(&work);
    let future = poll_fn(move |context| {
      let mut work = ending.lock().unwrap();
      work.waker = Some(context.waker().clone());
      work.outcome.take().map_or(Poll::Pending, Poll::Ready)
    });
    let dispatcher = Arc::new(Held::default());
    let executor: Arc<dyn TaskExecutor> = Arc::clone(&dispatcher) as Arc<dyn TaskExecutor>;
    let piped = pipe(future, executor).pipe_to(&recipient, recipient.no_sender());
    Self { system, recipient, dispatcher, received, work, later, piped }
  }

  /// Ends the future if it has not ended, and lets the dispatcher send.
  fn deliver(&mut self) {
    if let Some(outcome) = self.later.take() {
      let waker = {
        let mut work = self.work.lock().unwrap();
        work.outcome = Some(outcome);
        work.waker.take()
      };
      waker.expect("the pipe has polled the future").wake();
    }
    self.dispatcher.run();
    self.system.run_until_idle();
  }

  fn received(&self) -> Vec<Message> {
    mem::take(&mut *self.received.lock().unwrap())
  }
}

fn poll<T: Any + Clone>(future: &mut PipeableFuture<T>) -> Poll<Result<T, Arc<dyn Error + Send + Sync>>> {
  Pin::new(future).poll(&mut Context::from_waker(Waker::noop()))
}

fn value_of<T: Any + Clone>(future: &mut PipeableFuture<T>) -> T {
  match poll(future) {
    | Poll::Ready(Ok(value)) => value,
    | Poll::Ready(Err(cause)) => panic!("the future has failed: {cause}"),
    | Poll::Pending => panic!("the future has not ended"),
  }
}

/// Pipes `value`, and checks that the recipient and every poll get that same object.
fn gives_the_message_itself(value: &Message, ends: Ends) {
  let mut piping = Piping::new(Ok(value.clone()), ends);
  assert!(poll(&mut piping.piped).is_pending(), "{ends:?}: the future ends after the send");
  assert!(piping.received().is_empty());

  piping.deliver();

  let received = piping.received();
  assert_eq!(received.len(), 1, "{ends:?}");
  assert!(received[0].is_same_object(value), "{ends:?}: the recipient gets the message");
  let mut clone = piping.piped.clone();
  for awaited in [value_of(&mut piping.piped), value_of(&mut piping.piped), value_of(&mut clone)] {
    assert!(awaited.is_same_object(value), "{ends:?}: the future gives the message");
  }
}

#[test]
fn a_message_reaches_the_recipient_and_whoever_awaits_the_future() {
  let value = Message::new(42_i32);
  for ends in EACH_END {
    gives_the_message_itself(&value, ends);
  }
  assert_eq!(value.downcast_ref::<i32>(), Some(&42));
}

// `case Success(r) => recipient ! r` (`PipeToSupport.scala:33`) looks at the future, not at its value.
#[test]
fn a_message_that_carries_a_status_is_a_value() {
  for ends in EACH_END {
    gives_the_message_itself(&Message::new(Status::success(Message::new(7_i32))), ends);
    gives_the_message_itself(&Message::new(Status::failure(ActorKilledError::new("in the value"))), ends);
  }
}

#[test]
fn a_status_reaches_the_recipient_and_whoever_awaits_the_future() {
  for ends in EACH_END {
    for value in [Status::success(Message::new(7_i32)), Status::failure(ActorKilledError::new("in the value"))] {
      let succeeded = value.is_success();
      let mut piping = Piping::new(Ok(value), ends);
      piping.deliver();

      let received = piping.received();
      let awaited = value_of(&mut piping.piped);
      for status in [received[0].downcast_ref::<Status>().expect("the status itself"), &awaited] {
        assert_eq!(status.value().and_then(|value| value.downcast_ref()), succeeded.then_some(&7_i32), "{ends:?}");
        assert_eq!(status.cause().is_some_and(|cause| cause.is::<ActorKilledError>()), !succeeded, "{ends:?}");
      }
    }
  }
}

#[test]
fn a_plain_value_reaches_the_recipient_and_whoever_awaits_the_future() {
  for ends in EACH_END {
    let mut piping = Piping::new(Ok(42_i32), ends);
    assert!(poll(&mut piping.piped).is_pending());
    piping.deliver();
    assert_eq!(piping.received()[0].downcast_ref(), Some(&42_i32), "{ends:?}");
    assert_eq!([value_of(&mut piping.piped), value_of(&mut piping.piped)], [42, 42], "{ends:?}");
  }
}

// `case Failure(f) => recipient ! Status.Failure(f)` (`PipeToSupport.scala:34`).
#[test]
fn the_failure_of_a_future_of_messages_reaches_the_recipient_and_whoever_awaits_it() {
  for ends in EACH_END {
    let mut piping = Piping::<Message>::new(Err(ActorKilledError::new("on purpose")), ends);
    piping.deliver();

    let received = piping.received();
    let status = received[0].downcast_ref::<Status>().expect("a status");
    assert!(status.cause().is_some_and(|cause| cause.is::<ActorKilledError>()), "{ends:?}");
    for _ in 0..2 {
      let Poll::Ready(Err(cause)) = poll(&mut piping.piped) else { panic!("{ends:?}: the future has failed") };
      assert!(cause.is::<ActorKilledError>(), "{ends:?}");
    }
  }
}

// `to` returns the future it was called on (`PipeToSupport.scala:44-47`).
#[test]
fn a_message_goes_along_a_chain_and_stays_with_the_first_future() {
  let value = Message::new(42_i32);
  for ends in EACH_END {
    let mut piping = Piping::new(Ok(value.clone()), ends);
    let (recipient, none) = (piping.recipient.clone(), piping.recipient.no_sender());
    let mut chained = piping.piped.clone().pipe_to(&recipient, none.clone());
    let mut itself = piping.piped.clone().to(&recipient, none);
    piping.deliver();

    assert_eq!(piping.received().iter().filter(|message| message.is_same_object(&value)).count(), 3, "{ends:?}");
    for future in [&mut piping.piped, &mut chained, &mut itself] {
      assert!(value_of(future).is_same_object(&value), "{ends:?}");
    }
  }
}

#[test]
fn a_message_arrives_when_nobody_keeps_the_future() {
  let value = Message::new(42_i32);
  for ends in EACH_END {
    let mut piping = Piping::new(Ok(value.clone()), ends);
    assert!(poll(&mut piping.piped).is_pending());
    piping.piped = pipe(poll_fn(|_| Poll::<Ended<Message>>::Pending), Arc::new(Held::default()));
    piping.deliver();
    let received = piping.received();
    assert_eq!(received.len(), 1, "{ends:?}");
    assert!(received[0].is_same_object(&value), "{ends:?}");
  }
}

/// The function of `andThen` throws, and then `reportFailure` does. The future that `andThen`
/// returned fails with the second throw.
#[test]
fn a_report_that_panics_fails_the_future_behind_a_send_that_panics() {
  let dispatcher = Arc::new(FailingReports::default());
  let future = async { Ok::<_, ActorKilledError>(7_u32) };
  let piped = pipe(future, Arc::clone(&dispatcher) as Arc<dyn TaskExecutor>);
  let mut after = piped.and_then_send(|_| panic!("the send broke"));

  assert!(dispatcher.run_next().is_ok(), "the future takes the panic of the report");
  let Poll::Ready(Err(cause)) = poll(&mut after) else { panic!("the future has failed") };
  assert!(format!("{cause}").contains("report of the send broke"), "{cause}");
}
