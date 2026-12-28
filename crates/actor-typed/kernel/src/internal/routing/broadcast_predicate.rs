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

//! The messages a pool sends to all of its routees.

use alloc::sync::Arc;

/// Tells the messages a pool broadcasts, and copies them for each routee.
///
/// Mirrors the `broadcastPredicate` of `PoolRouterBuilder`
/// (`PoolRouterImpl.scala:34`). A broadcast message reaches every routee, so
/// the pool copies it; the copy is taken where the message type is known to be
/// `Clone`.
pub(crate) struct BroadcastPredicate<T> {
  predicate: Arc<dyn Fn(&T) -> bool + Send + Sync>,
  copy: fn(&T) -> T,
}

impl<T: Clone> BroadcastPredicate<T> {
  /// Broadcasts the messages `predicate` accepts.
  pub(crate) fn new(predicate: impl Fn(&T) -> bool + Send + Sync + 'static) -> Self {
    Self { predicate: Arc::new(predicate), copy: T::clone }
  }
}

impl<T> BroadcastPredicate<T> {
  /// Returns whether `message` goes to every routee.
  pub(crate) fn accepts(&self, message: &T) -> bool {
    (self.predicate)(message)
  }

  /// Returns a copy of `message` for one more routee.
  pub(crate) fn copy(&self, message: &T) -> T {
    (self.copy)(message)
  }
}

impl<T> Clone for BroadcastPredicate<T> {
  fn clone(&self) -> Self {
    Self { predicate: Arc::clone(&self.predicate), copy: self.copy }
  }
}
