// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2018-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! A behavior that failed in an unstash, with its failure.

use alloc::{boxed::Box, sync::Arc, vec::Vec};
use core::{any::Any, mem};

use fraktor_actor_kernel::kernel::drop_one_by_one::DropOneByOne;

use crate::behavior::Behavior;

/// The behavior of an unstash with all interceptors around it.
type Outer<T> = DropOneByOne<Option<Behavior<T>>>;

/// The same behavior below each interceptor, with the number of those that are
/// around it.
type Layers = DropOneByOne<Vec<(usize, Box<dyn Any + Send>)>>;

/// A behavior that failed in an unstash, tied to its failure.
///
/// Pekko's `UnstashException` carries its behavior (`StashBufferImpl.scala:
/// 270-295`), so each failure of a turn has its own. Here the actor owns the
/// behaviors, one of these for each failure, and a failure only has an identity.
pub struct FailedUnstash<T: 'static> {
  failure: Arc<()>,
  outer: Outer<T>,
  layers: Layers,
}

impl<T: 'static> FailedUnstash<T> {
  /// Moves the behavior that the context keeps to `failure`, behind the ones in `tied`.
  pub fn tie(tied: &mut Vec<Self>, failure: &Arc<()>, outer: &mut Outer<T>, layers: &mut Layers) {
    if outer.is_some() {
      tied.push(Self { failure: Arc::clone(failure), outer: mem::take(outer), layers: mem::take(layers) });
    }
  }

  /// Puts the behavior that is tied to `failure` in the place of what the
  /// context keeps, or nothing when none is.
  pub fn recall(tied: &mut Vec<Self>, failure: &Arc<()>, outer: &mut Outer<T>, layers: &mut Layers) {
    layers.clear();
    outer.clear();
    if let Some(index) = tied.iter().position(|unstash| Arc::ptr_eq(&unstash.failure, failure)) {
      let recalled = tied.swap_remove(index);
      *outer = recalled.outer;
      *layers = recalled.layers;
    }
  }

  /// Hands the behavior to the caller, who owns its drop from here on.
  pub(crate) fn into_behavior(mut self) -> Option<Behavior<T>> {
    self.outer.take()
  }
}
