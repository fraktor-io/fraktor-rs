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

//! A call of a plugin that a dispatcher can take.

use alloc::boxed::Box;
use core::{
  future::Future,
  pin::Pin,
  task::{Context, Poll},
};

use fraktor_persistence_port::PortFuture;

/// A call of a plugin on every target.
///
/// `PortFuture` is `Send` except on `wasm32-unknown-unknown` without atomics, and
/// a dispatcher asks for `Send` there too.
pub(super) struct PluginCall<T>(Pin<Box<dyn PortFuture<Output = T>>>);

// SAFETY: without atomics this target has one thread, so the call is created,
// polled and dropped on it. `PortFuture` drops its `Send` bound under the same
// `cfg` for the same reason, and shared memory needs the `atomics` target
// feature, which removes this implementation.
#[cfg(all(target_arch = "wasm32", target_os = "unknown", not(target_feature = "atomics")))]
unsafe impl<T> Send for PluginCall<T> {}

impl<T> PluginCall<T> {
  pub(super) fn new(call: impl PortFuture<Output = T> + 'static) -> Self {
    Self(Box::pin(call))
  }
}

impl<T> Future for PluginCall<T> {
  type Output = T;

  fn poll(mut self: Pin<&mut Self>, context: &mut Context<'_>) -> Poll<T> {
    self.0.as_mut().poll(context)
  }
}
