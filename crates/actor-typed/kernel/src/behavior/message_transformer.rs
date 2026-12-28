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

//! A reusable message transformer with stable identity for `transform_messages`.

use alloc::sync::Arc;
use core::{
  panic::Location,
  sync::atomic::{AtomicUsize, Ordering},
};

/// Generates a unique identity for each distinct `MessageTransformer`.
static NEXT_TRANSFORMER_ID: AtomicUsize = AtomicUsize::new(1);

/// A partial message transformation from `O` to `I` with stable identity.
///
/// Mirrors passing a reusable `PartialFunction[O, I]` value to Pekko's
/// `Behavior.transformMessages`: clones of the same `MessageTransformer`
/// share one identity so stacking them deduplicates to a single interceptor,
/// whereas two separately created transformers have distinct identities and
/// fail the actor when stacked.
pub struct MessageTransformer<O: 'static, I: 'static> {
  id: u64,
  location: &'static Location<'static>,
  matcher: Arc<dyn Fn(O) -> Option<I> + Send + Sync>,
}

impl<O: 'static, I: 'static> MessageTransformer<O, I> {
  /// Wraps `matcher` as a reusable transformer with a unique identity.
  #[track_caller]
  #[must_use]
  pub fn new<F>(matcher: F) -> Self
  where
    F: Fn(O) -> Option<I> + Send + Sync + 'static,
  {
    let id = NEXT_TRANSFORMER_ID.fetch_add(1, Ordering::Relaxed) as u64;
    Self { id, location: Location::caller(), matcher: Arc::new(matcher) }
  }

  pub(crate) const fn id(&self) -> u64 {
    self.id
  }

  pub(crate) const fn location(&self) -> &'static Location<'static> {
    self.location
  }

  pub(crate) fn apply(&self, message: O) -> Option<I> {
    (self.matcher)(message)
  }
}

impl<O: 'static, I: 'static> Clone for MessageTransformer<O, I> {
  fn clone(&self) -> Self {
    Self { id: self.id, location: self.location, matcher: Arc::clone(&self.matcher) }
  }
}
