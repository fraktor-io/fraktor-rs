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

//! Pinned operation returned by a dynamically selected plugin.

use alloc::boxed::Box;
use core::{
  future::Future,
  pin::Pin,
  task::{Context, Poll},
};

use crate::PortFuture;

/// An operation borrowing a plugin selected through the registry.
///
/// Erasure preserves the plugin borrow, including exclusive access for writes and deletes.
pub struct RegistryFuture<'a, T>(Pin<Box<dyn PortFuture<Output = T> + 'a>>);

impl<'a, T> RegistryFuture<'a, T> {
  pub(crate) fn erase(future: impl PortFuture<Output = T> + 'a) -> Self {
    Self(Box::pin(future))
  }
}

impl<T> Future for RegistryFuture<'_, T> {
  type Output = T;

  fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<T> {
    self.get_mut().0.as_mut().poll(cx)
  }
}
