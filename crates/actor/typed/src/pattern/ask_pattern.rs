// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2014-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Standalone request-reply (`ask` and `ask_with_status`) from outside a typed actor.

use alloc::sync::Arc;
use core::{
  any,
  future::Future,
  pin::Pin,
  task::{Context, Poll, Waker},
  time::Duration,
};

use fraktor_actor_kernel::kernel::{actor::scheduler::ScheduleError, pattern::AskError, timing::timeout::Timeout};

use crate::{
  actor_ref::ActorRef,
  internal::adapter::classic::ClassicRef,
  pattern::{StatusReply, TypedAskFuture, TypedStatusAskFuture},
  scheduler::Scheduler,
};

/// Initiator side of a standalone request-reply interaction with a typed actor.
///
/// Mirrors `org.apache.pekko.actor.typed.scaladsl.AskPattern` (`AskPattern.scala:38-184`).
pub struct AskPattern;

impl AskPattern {
  /// Sends a request built by `create_request` to `target` with a temporary reply-to
  /// [`ActorRef<Res>`], returning a [`TypedAskFuture<Res>`].
  ///
  /// Each read clones the reply so that later waits can observe the same result.
  ///
  /// Mirrors `AskPattern.Askable.ask` (`AskPattern.scala:118-128, 144-183`).
  /// The timeout runs before `create_request` does, and its failure names the
  /// request once `create_request` has returned.
  ///
  /// # Panics
  ///
  /// Panics if `target` is not backed by a kernel actor reference (`AskPattern.scala:123-126`)
  /// or if the asked system's scheduler refuses the timeout reservation
  /// (`AskSupport.scala:728`, `LightArrayRevolverScheduler.scala:188-210`).
  /// A panic of `create_request` reaches the caller, sends nothing and leaves
  /// the reply reference to the timeout.
  pub fn ask<Req: 'static, Res: Clone + Send + 'static>(
    target: &ActorRef<Req>,
    timeout: Duration,
    _scheduler: &dyn Scheduler,
    create_request: impl FnOnce(ActorRef<Res>) -> Req,
  ) -> TypedAskFuture<Res> {
    let classic_target = target.classic_ref().unwrap_or_else(|| {
      panic!("AskPattern only supports references backed by a kernel actor, got [{}]", target.path())
    });
    let mut sent = false;
    let mut ask = classic_target.ask_with_reply_to_via(
      Timeout::new(timeout),
      any::type_name::<Req>(),
      |replier| {
        let no_sender = replier.no_sender();
        create_request(ActorRef::new(Arc::new(ClassicRef::new(replier, no_sender))))
      },
      |request| {
        sent = true;
        target.tell(request);
      },
    );
    if !sent && ask.is_completed() {
      if let Poll::Ready(Err(AskError::Failed(cause))) =
        Pin::new(&mut ask).poll(&mut Context::from_waker(Waker::noop()))
      {
        assert!(!cause.is::<ScheduleError>(), "{cause}");
      }
    }
    TypedAskFuture::new(ask)
  }

  /// Sends a request expecting a [`StatusReply<Res>`], unwrapping success values and
  /// propagating error replies or timeouts through [`TypedStatusAskFuture<Res>`].
  ///
  /// Each read clones the reply so that later waits can observe the same result.
  ///
  /// Mirrors `AskPattern.Askable.askWithStatus` (`AskPattern.scala:136-138`).
  ///
  /// # Panics
  ///
  /// Panics if `target` is not backed by a kernel actor reference or if the
  /// asked system's scheduler refuses the timeout reservation.
  pub fn ask_with_status<Req: 'static, Res: Clone + Send + 'static>(
    target: &ActorRef<Req>,
    timeout: Duration,
    scheduler: &dyn Scheduler,
    create_request: impl FnOnce(ActorRef<StatusReply<Res>>) -> Req,
  ) -> TypedStatusAskFuture<Res> {
    TypedStatusAskFuture::new(Self::ask(target, timeout, scheduler, create_request))
  }
}
