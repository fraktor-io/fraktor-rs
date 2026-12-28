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

//! A typed key under which actors publish a service.

use alloc::boxed::Box;
use core::{
  any::Any,
  fmt,
  hash::{Hash, Hasher},
  marker::PhantomData,
};

use crate::receptionist::ServiceKeyId;

/// Identifies a service with protocol `T`.
///
/// Mirrors Pekko's `ServiceKey[T]`. Two keys identify the same service
/// when both their ID strings and their protocol types agree.
///
/// A key retains the exact protocol type it was created for.
///
/// ```compile_fail
/// use fraktor_actor_typed_kernel::receptionist::ServiceKey;
///
/// let key = ServiceKey::<fn(&'static str)>::new("service");
/// let narrowed: ServiceKey<fn(&str)> = key;
/// ```
pub struct ServiceKey<T> {
  identity: ServiceKeyId,
  protocol: PhantomData<fn(T) -> T>,
}

impl<T: 'static> ServiceKey<T> {
  /// Creates the service key with the given ID.
  pub fn new(id: impl AsRef<str>) -> Self {
    Self { identity: ServiceKeyId::of::<T>(id.as_ref()), protocol: PhantomData }
  }
}

impl<T> ServiceKey<T> {
  /// Returns the caller-chosen service identifier.
  pub fn id(&self) -> &str {
    self.identity.id()
  }

  /// Returns the ID and protocol identity of this key.
  pub fn identity(&self) -> &ServiceKeyId {
    &self.identity
  }

  /// Returns a type-erased view of this key preserving its ID and protocol name.
  ///
  /// Mirrors Pekko's `ServiceKey[Any]` representation used by `ServiceKeySerializer`.
  #[must_use]
  pub fn to_any(&self) -> ServiceKey<Box<dyn Any + Send>> {
    ServiceKey { identity: self.identity.clone(), protocol: PhantomData }
  }
}

impl ServiceKey<Box<dyn Any + Send>> {
  pub(crate) fn from_identity(identity: ServiceKeyId) -> Self {
    Self { identity, protocol: PhantomData }
  }
}

impl<T> Clone for ServiceKey<T> {
  fn clone(&self) -> Self {
    Self { identity: self.identity.clone(), protocol: PhantomData }
  }
}

impl<T, U> PartialEq<ServiceKey<U>> for ServiceKey<T> {
  fn eq(&self, other: &ServiceKey<U>) -> bool {
    self.identity == other.identity
  }
}

impl<T> Eq for ServiceKey<T> {}

impl<T> Hash for ServiceKey<T> {
  fn hash<H: Hasher>(&self, state: &mut H) {
    self.identity.hash(state);
  }
}

impl<T> fmt::Debug for ServiceKey<T> {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    write!(f, "ServiceKey[{}]({})", self.identity.protocol_name(), self.identity.id())
  }
}
