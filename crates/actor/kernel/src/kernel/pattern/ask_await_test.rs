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

//! Tests of awaiting an [`AskFuture`](super::super::AskFuture) and a
//! [`StatusAskFuture`](crate::kernel::pattern::StatusAskFuture) (#2449).

use alloc::task::Wake;
use alloc::vec::Vec;
use core::future::Future;
use core::pin::Pin;
use core::task::{Context, Poll, Waker};
use core::time::Duration;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

use crate::kernel::actor::actor_ref::ActorRef;
use crate::kernel::actor::actor_system::ActorSystem;
use crate::kernel::message::Message;
use crate::kernel::pattern::{AskError, NonPositiveAskTimeoutError, StatusAskError, StatusReply};
use crate::kernel::tests::ChannelBoundary;
use crate::kernel::timing::timeout::Timeout;

/// A waker that counts its wakes.
#[derive(Default)]
struct CountingWaker {
  wakes: AtomicUsize,
}

impl Wake for CountingWaker {
  fn wake(self: Arc<Self>) {
    self.wake_by_ref();
  }

  fn wake_by_ref(self: &Arc<Self>) {
    self.wakes.fetch_add(1, Ordering::SeqCst);
  }
}

fn poll<F: Future + Unpin>(future: &mut F, waker: &Arc<CountingWaker>) -> Poll<F::Output> {
  Pin::new(future).poll(&mut Context::from_waker(&Waker::from(Arc::clone(waker))))
}

fn system() -> ActorSystem {
  ActorSystem::new("AskAwaitSpec", Arc::new(ChannelBoundary::new()))
}

/// A recipient that keeps the sender of each question, so the test replies
/// when it chooses.
fn responder(system: &mut ActorSystem) -> (ActorRef, Arc<Mutex<Option<ActorRef>>>) {
  let replier = Arc::new(Mutex::new(None));
  let captured = Arc::clone(&replier);
  let responder = system.function_ref("responder", move |sender: Option<&ActorRef>, _: Message| {
    *captured.lock().unwrap_or_else(|poisoned| poisoned.into_inner()) = sender.cloned();
  });
  (responder, replier)
}

fn reply(replier: &Mutex<Option<ActorRef>>, responder: &ActorRef, message: Message) {
  let replier = replier.lock().unwrap_or_else(|poisoned| poisoned.into_inner()).clone();
  replier.expect("the responder kept the ask's sender").tell(message, responder.clone());
}

#[test]
fn an_awaited_ask_wakes_its_task_once_with_the_reply() {
  let mut system = system();
  let (responder, replier) = responder(&mut system);
  let mut future = responder.ask("question");
  system.run_until_idle();
  let waker = Arc::new(CountingWaker::default());

  assert!(poll(&mut future, &waker).is_pending());
  reply(&replier, &responder, Message::new("reply"));

  assert_eq!(waker.wakes.load(Ordering::SeqCst), 1);
  match poll(&mut future, &waker) {
    | Poll::Ready(Ok(message)) => assert_eq!(message.downcast_ref::<&str>(), Some(&"reply")),
    | other => panic!("expected the reply, got {other:?}"),
  }
  assert_eq!(Arc::strong_count(&waker), 1, "a settled ask keeps no waker");
}

#[test]
fn dropping_a_pending_future_lets_go_of_its_waker() {
  let mut system = system();
  let (responder, _replier) = responder(&mut system);
  let mut future = responder.ask("question");
  system.run_until_idle();
  let waker = Arc::new(CountingWaker::default());

  assert!(poll(&mut future, &waker).is_pending());
  assert_eq!(Arc::strong_count(&waker), 2, "the pending ask keeps the waker");
  drop(future);

  assert_eq!(Arc::strong_count(&waker), 1, "the dropped future's waker is let go of");
  assert_eq!(waker.wakes.load(Ordering::SeqCst), 0);
}

#[test]
fn an_ask_that_failed_before_sending_is_ready_at_once() {
  let mut system = system();
  let (responder, _replier) = responder(&mut system);
  let waker = Arc::new(CountingWaker::default());

  let mut zero = responder.ask_with_timeout("question", Timeout::new(Duration::ZERO));
  match poll(&mut zero, &waker) {
    | Poll::Ready(Err(AskError::Failed(cause))) => {
      assert!(cause.downcast_ref::<NonPositiveAskTimeoutError>().is_some())
    },
    | other => panic!("expected a non-positive timeout, got {other:?}"),
  }

  let mut terminated = system.dead_letters().ask("question");
  assert!(matches!(poll(&mut terminated, &waker), Poll::Ready(Err(AskError::AskTimedOut(_)))));
  assert_eq!(Arc::strong_count(&waker), 1);
}

#[test]
fn an_awaited_status_ask_resolves_to_the_value_or_the_error_of_its_status_reply() {
  let mut system = system();
  let (responder, replier) = responder(&mut system);
  let waker = Arc::new(CountingWaker::default());
  let timeout = Timeout::new(Duration::from_secs(60));

  let mut success = responder.ask_with_status("question", timeout);
  system.run_until_idle();
  assert!(poll(&mut success, &waker).is_pending());
  reply(&replier, &responder, Message::new(StatusReply::success(Message::new("value"))));
  match poll(&mut success, &waker) {
    | Poll::Ready(Ok(value)) => assert_eq!(value.downcast_ref::<&str>(), Some(&"value")),
    | other => panic!("expected the success value, got {other:?}"),
  }

  let mut error = responder.ask_with_status("question", timeout);
  system.run_until_idle();
  reply(&replier, &responder, Message::new(StatusReply::<Message>::error_message("refused")));
  assert!(matches!(poll(&mut error, &waker), Poll::Ready(Err(StatusAskError::Reply(_)))));

  let mut unexpected = responder.ask_with_status("question", timeout);
  system.run_until_idle();
  reply(&replier, &responder, Message::new("plain"));
  assert!(matches!(poll(&mut unexpected, &waker), Poll::Ready(Err(StatusAskError::UnexpectedReply))));
}

/// A waker that panics when woken.
struct PanickingWaker;

impl Wake for PanickingWaker {
  fn wake(self: Arc<Self>) {
    panic!("waker failure");
  }
}

#[test]
fn a_panicking_waker_does_not_keep_the_reply_from_a_piped_recipient() {
  let mut system = system();
  let (responder, replier) = responder(&mut system);
  let mut future = responder.ask("question");
  system.run_until_idle();
  let piped = Arc::new(Mutex::new(Vec::new()));
  let received = Arc::clone(&piped);
  let recipient = system.function_ref("recipient", move |_: Option<&ActorRef>, message: Message| {
    received.lock().unwrap_or_else(|poisoned| poisoned.into_inner()).push(message);
  });

  let waker = Waker::from(Arc::new(PanickingWaker));
  assert!(Pin::new(&mut future).poll(&mut Context::from_waker(&waker)).is_pending());
  future.pipe_to(recipient);
  reply(&replier, &responder, Message::new("reply"));
  system.run_until_idle();

  let piped = piped.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
  assert_eq!(piped.len(), 1, "the piped recipient got the reply");
  assert_eq!(piped[0].downcast_ref::<&str>(), Some(&"reply"));
}
