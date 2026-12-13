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

//! Partial mapping from incoming messages to consistent hash keys.

use alloc::boxed::Box;
use core::fmt;

use crate::kernel::message::Message;
use crate::kernel::routing::ConsistentHashKey;
use crate::kernel::sync::Arc;

type MapperFn = dyn Fn(&Message) -> Option<ConsistentHashKey> + Send + Sync;

/// Partial function mapping an incoming [`Message`] to its [`ConsistentHashKey`].
///
/// Mirrors `org.apache.pekko.routing.ConsistentHashingRouter.ConsistentHashMapping`
/// (`ConsistentHashing.scala:83-90`).
#[derive(Clone)]
pub struct ConsistentHashMapping {
  mapper: Option<Arc<MapperFn>>,
}

impl ConsistentHashMapping {
  /// Creates an empty mapping that handles no messages.
  ///
  /// Mirrors `emptyConsistentHashMapping`.
  #[must_use]
  pub const fn empty() -> Self {
    Self { mapper: None }
  }

  /// Creates a mapping backed by `mapper`.
  #[must_use]
  pub fn new<F>(mapper: F) -> Self
  where
    F: Fn(&Message) -> Option<ConsistentHashKey> + Send + Sync + 'static,
  {
    let boxed: Box<MapperFn> = Box::new(mapper);
    Self { mapper: Some(Arc::from(boxed)) }
  }

  /// Returns `true` when this mapping is empty.
  #[must_use]
  pub fn is_empty(&self) -> bool {
    self.mapper.is_none()
  }

  /// Applies the mapping to `message`, returning `None` if undefined.
  #[must_use]
  pub fn map(&self, message: &Message) -> Option<ConsistentHashKey> {
    self.mapper.as_ref().and_then(|mapper| mapper(message))
  }
}

impl Default for ConsistentHashMapping {
  fn default() -> Self {
    Self::empty()
  }
}

impl fmt::Debug for ConsistentHashMapping {
  fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
    if self.mapper.is_some() {
      formatter.write_str("ConsistentHashMapping(<fn>)")
    } else {
      formatter.write_str("ConsistentHashMapping::empty()")
    }
  }
}

impl PartialEq for ConsistentHashMapping {
  fn eq(&self, other: &Self) -> bool {
    match (&self.mapper, &other.mapper) {
      | (None, None) => true,
      | (Some(left), Some(right)) => Arc::ptr_eq(left, right),
      | _ => false,
    }
  }
}

impl Eq for ConsistentHashMapping {}
