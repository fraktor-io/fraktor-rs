// SPDX-License-Identifier: Apache-2.0
//
// Copyright 2024-2026 IDEO PLUS LLC
// Copyright 2026 The Fraktor Project Authors
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.

//! A call of a store that a dispatcher can take.

use alloc::boxed::Box;
use core::{
  future::Future,
  pin::Pin,
  task::{Context, Poll},
};

use fraktor_persistence_port::PortFuture;

/// A call of a store on every target.
///
/// `PortFuture` is `Send` except on `wasm32-unknown-unknown` without atomics, and a dispatcher asks
/// for `Send` there too.
pub(super) struct StoreCall<T>(Pin<Box<dyn PortFuture<Output = T>>>);

// SAFETY: without atomics this target has one thread, so the call is created, polled and dropped on
// it. `PortFuture` drops its `Send` bound under the same `cfg` for the same reason, and shared memory
// needs the `atomics` target feature, which removes this implementation.
#[cfg(all(target_arch = "wasm32", target_os = "unknown", not(target_feature = "atomics")))]
unsafe impl<T> Send for StoreCall<T> {}

impl<T> StoreCall<T> {
  pub(super) fn new(call: impl PortFuture<Output = T> + 'static) -> Self {
    Self(Box::pin(call))
  }
}

impl<T> Future for StoreCall<T> {
  type Output = T;

  fn poll(mut self: Pin<&mut Self>, context: &mut Context<'_>) -> Poll<T> {
    self.0.as_mut().poll(context)
  }
}
