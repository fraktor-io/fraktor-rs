// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2017-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! A piped future that hands its result, or its panic, to its actor.

use alloc::boxed::Box;
use core::{
  future::Future,
  pin::Pin,
  task::{Context, Poll},
};

use fraktor_actor_port::execution_host;

use crate::context::PipedAdaptation;

/// A future whose result is an adaptation for the actor to run.
type AdaptedFuture<T> = Pin<Box<dyn Future<Output = PipedAdaptation<T>> + Send>>;

/// Hands the adaptation `adapted` resolves to, to `deliver`.
///
/// Pekko's `Future` never throws at its callbacks: a body that throws is a
/// failed result. A Rust future may panic at any poll, and has no result
/// then. The actor that piped it fails: a panic on that actor's own stack
/// unwinds into it, and any other one reaches it as an adaptation that raises
/// the panic, which the actor treats as a function that panics. The code that
/// polls the future elsewhere sees a future that is ready.
pub(crate) struct PipedDelivery<T: 'static, D> {
  adapted: AdaptedFuture<T>,
  deliver: Option<D>,
  /// Whether the next poll runs on the stack of the actor.
  on_actor: bool,
}

impl<T: 'static, D: FnOnce(PipedAdaptation<T>)> PipedDelivery<T, D> {
  /// A delivery whose first poll the actor itself makes.
  pub(crate) const fn polled_by_the_actor(adapted: AdaptedFuture<T>, deliver: D) -> Self {
    Self { adapted, deliver: Some(deliver), on_actor: true }
  }

  /// A delivery that the actor never polls.
  pub(crate) const fn polled_elsewhere(adapted: AdaptedFuture<T>, deliver: D) -> Self {
    Self { adapted, deliver: Some(deliver), on_actor: false }
  }

  fn poll_adapted(&mut self, context: &mut Context<'_>) -> Poll<PipedAdaptation<T>> {
    if self.on_actor {
      self.on_actor = false;
      return self.adapted.as_mut().poll(context);
    }
    let mut polled = Poll::Pending;
    match execution_host().catch(&mut || polled = self.adapted.as_mut().poll(context)) {
      | Ok(()) => polled,
      | Err(payload) => Poll::Ready(Box::new(move || execution_host().resume(payload))),
    }
  }
}

// Neither field is pinned in place: the future is in a box of its own.
impl<T: 'static, D> Unpin for PipedDelivery<T, D> {}

impl<T: 'static, D: FnOnce(PipedAdaptation<T>)> Future for PipedDelivery<T, D> {
  type Output = ();

  fn poll(mut self: Pin<&mut Self>, context: &mut Context<'_>) -> Poll<()> {
    self.poll_adapted(context).map(|adapt| {
      if let Some(deliver) = self.deliver.take() {
        deliver(adapt);
      }
    })
  }
}
