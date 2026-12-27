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

use fraktor_actor_kernel::kernel::sync::Arc;
use fraktor_persistence_port::PortFuture;

use crate::extension::termination_drain::AcceptedCallGuard;

/// A call of a plugin on every target.
///
/// `PortFuture` is `Send` except on `wasm32-unknown-unknown` without atomics, and
/// a dispatcher asks for `Send` there too.
pub(super) struct PluginCall<T> {
  future: Pin<Box<dyn PortFuture<Output = T>>>,
  // Drop the storage future before releasing admission, even when polling unwinds.
  _guard: Arc<AcceptedCallGuard>,
}

// SAFETY: without atomics this target has one thread, so the call is created,
// polled and dropped on it. `PortFuture` drops its `Send` bound under the same
// `cfg` for the same reason, and shared memory needs the `atomics` target
// feature, which removes this implementation.
#[cfg(all(target_arch = "wasm32", target_os = "unknown", not(target_feature = "atomics")))]
unsafe impl<T> Send for PluginCall<T> {}

impl<T> PluginCall<T> {
  pub(super) fn new(guard: Arc<AcceptedCallGuard>, call: impl PortFuture<Output = T> + 'static) -> Self {
    Self { future: Box::pin(call), _guard: guard }
  }
}

impl<T> Future for PluginCall<T> {
  type Output = T;

  fn poll(mut self: Pin<&mut Self>, context: &mut Context<'_>) -> Poll<T> {
    self.future.as_mut().poll(context)
  }
}
