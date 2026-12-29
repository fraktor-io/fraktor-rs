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

//! A page read that a stage handler can hold.

use alloc::boxed::Box;
use core::{
  future::Future,
  pin::Pin,
  task::{Context, Poll},
};

use fraktor_persistence_port::PortFuture;

/// A pending page read on every target.
///
/// `PortFuture` is `Send` except on `wasm32-unknown-unknown` without atomics, and a stage handler
/// has to be `Send` there too.
pub(crate) struct PageCall<F>(Pin<Box<F>>);

// SAFETY: without atomics this target has one thread, so the read is created, polled and dropped on
// it. `PortFuture` drops its `Send` bound under the same `cfg` for the same reason, and shared memory
// needs the `atomics` target feature, which removes this implementation.
#[cfg(all(target_arch = "wasm32", target_os = "unknown", not(target_feature = "atomics")))]
unsafe impl<F> Send for PageCall<F> {}

impl<F: PortFuture> PageCall<F> {
  pub(crate) fn new(read: F) -> Self {
    Self(Box::pin(read))
  }
}

impl<F: PortFuture> Future for PageCall<F> {
  type Output = F::Output;

  fn poll(mut self: Pin<&mut Self>, context: &mut Context<'_>) -> Poll<F::Output> {
    self.0.as_mut().poll(context)
  }
}
