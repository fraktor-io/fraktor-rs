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

//! Reply to an explicit service deregistration.

use crate::{
  actor_ref::ActorRef,
  receptionist::{
    service::{ServiceInstance, ServiceRegistration},
    ServiceKey, ServiceKeyId,
  },
};

/// Confirms that the service is no longer registered under the key.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Deregistered(ServiceRegistration);

impl Deregistered {
  /// Constructs a deregistration acknowledgment.
  pub fn new<T: Send + 'static>(key: &ServiceKey<T>, instance: ActorRef<T>) -> Self {
    Self(ServiceRegistration::new(key, instance))
  }

  /// Returns the acknowledged key's ID and protocol identity.
  pub fn key(&self) -> &ServiceKeyId {
    &self.0.key
  }

  /// Returns whether this is an acknowledgment for `key`.
  pub fn is_for_key<T>(&self, key: &ServiceKey<T>) -> bool {
    self.key() == key.identity()
  }

  /// Returns the service actor reference typed for `key`.
  ///
  /// # Panics
  ///
  /// Panics when `key` differs from the acknowledged key.
  pub fn service_instance<T: Send + 'static>(&self, key: &ServiceKey<T>) -> ActorRef<T> {
    self.0.service_instance(key)
  }

  pub(crate) fn instance(&self) -> &ServiceInstance {
    &self.0.instance
  }
}
