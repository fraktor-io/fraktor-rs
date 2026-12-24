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

//! The resizer a pool router consults to grow and shrink its pool.

use alloc::boxed::Box;
use core::{any::Any, fmt, ptr};

use crate::kernel::{
  actor::{deploy::DefaultResizer, supervision::ActorError},
  routing::{DefaultOptimalSizeExploringResizer, OptimalSizeExploringResizer, Routee},
  sync::Arc,
};

/// Decides when and by how much a pool router changes its number of routees.
///
/// Mirrors `org.apache.pekko.routing.Resizer`. A pool that carries a resizer
/// asks it, for every message that is not a management message, whether it
/// is time to resize; when it is and no resize is in progress, the head
/// resizes the pool by the number [`Resizer::resize`] returns.
pub trait Resizer: Any + Send + Sync {
  /// Returns whether it is time to resize.
  ///
  /// Mirrors `Resizer.isTimeForResize`. The counter is 0 for the initial
  /// resize, which runs before the first message, and continues with 1 for
  /// the first message. It is called on the thread that sends to the pool,
  /// so it may be called concurrently.
  ///
  /// # Errors
  ///
  /// An error for the initial resize, or for a message held until the pool
  /// started, refuses the pool with a `ConfigurationException`. An error for a
  /// message the head buffered fails the head. An error for any later message
  /// reaches the code that sends it, as the original's exception does
  /// (`routing/Resizer.scala:302-309`): `tell` raises it as a panic that
  /// carries the [`ActorError`], and the message is not delivered. On a host
  /// that catches no panic, as a `no_std` host is, nothing stops this panic:
  /// it takes the course the target sets for a panic, and an abort ends the
  /// program. A resizer for such a host must not fail here.
  fn is_time_for_resize(&self, message_counter: u64) -> Result<bool, ActorError>;

  /// Returns the number of routees to add (positive) or remove (negative);
  /// 0 keeps the pool as it is.
  ///
  /// Mirrors `Resizer.resize`. It is called only in the context of the
  /// router head, when [`Resizer::is_time_for_resize`] returned `true` and
  /// no other resize is in progress.
  ///
  /// # Errors
  ///
  /// An error in the initial resize refuses the pool with a
  /// `ConfigurationException`; an error in a later resize fails the router
  /// head, whose supervisor decides. Either way the resize has ended.
  fn resize(&self, current_routees: &[Routee]) -> Result<i32, ActorError>;

  /// Constrains a proposed total pool size to the bounds of this resizer.
  ///
  /// Mirrors `Resizer.clamp`, which `AdjustPoolSize` uses to respect the
  /// bounds. The default only keeps the size at least 1.
  fn clamp(&self, proposed_size: i32) -> i32 {
    proposed_size.max(1)
  }

  /// Returns this resizer as an [`OptimalSizeExploringResizer`], when it is one.
  ///
  /// Mirrors `ResizablePoolCell.tryReportMessageCount`'s pattern match
  /// (`routing/Resizer.scala:330-335`).
  fn as_optimal_size_exploring(&self) -> Option<&dyn OptimalSizeExploringResizer> {
    None
  }
}

impl dyn Resizer {
  /// Returns this resizer as a `T`, when it is one.
  ///
  /// Stands for the original's type pattern (`case r: DefaultResizer`).
  #[must_use]
  pub fn downcast_ref<T: Resizer>(&self) -> Option<&T> {
    (self as &dyn Any).downcast_ref::<T>()
  }

  /// Returns whether two resizers are equal as the original's are: a
  /// [`DefaultResizer`], a case class, by its values; any other resizer
  /// only to itself.
  pub(crate) fn equals_as_pekko(&self, other: &dyn Resizer) -> bool {
    if let (Some(mine), Some(theirs)) = (self.downcast_ref::<DefaultResizer>(), other.downcast_ref::<DefaultResizer>())
    {
      return mine == theirs;
    }
    if let (Some(mine), Some(theirs)) = (
      self.downcast_ref::<DefaultOptimalSizeExploringResizer>(),
      other.downcast_ref::<DefaultOptimalSizeExploringResizer>(),
    ) {
      return mine == theirs;
    }
    ptr::addr_eq(self, other)
  }

  /// Returns whether two optional resizers are equal as the original's
  /// `Option[Resizer]` are.
  pub(crate) fn options_equal_as_pekko(mine: Option<&dyn Resizer>, theirs: Option<&dyn Resizer>) -> bool {
    match (mine, theirs) {
      | (None, None) => true,
      | (Some(mine), Some(theirs)) => mine.equals_as_pekko(theirs),
      | _ => false,
    }
  }

  /// Shares `resizer` as the router configurations hold it.
  pub(crate) fn shared(resizer: impl Resizer) -> Arc<dyn Resizer> {
    Arc::from(Box::new(resizer) as Box<dyn Resizer>)
  }
}

impl fmt::Debug for dyn Resizer {
  /// Shows a [`DefaultResizer`] with its values and any other resizer by
  /// its type's name.
  fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
    if let Some(resizer) = self.downcast_ref::<DefaultResizer>() {
      return resizer.fmt(formatter);
    }
    if let Some(resizer) = self.downcast_ref::<DefaultOptimalSizeExploringResizer>() {
      return resizer.fmt(formatter);
    }
    formatter.write_str("Resizer")
  }
}
