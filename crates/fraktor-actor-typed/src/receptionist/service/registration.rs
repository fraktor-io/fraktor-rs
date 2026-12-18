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

//! Erased service references paired with their typed key.

use crate::{
  actor_ref::ActorRef,
  receptionist::{service::ServiceInstance, ServiceKey, ServiceKeyId},
};

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct ServiceRegistration {
  pub(crate) key: ServiceKeyId,
  pub(crate) instance: ServiceInstance,
}

impl ServiceRegistration {
  pub(crate) fn new<T: Send + 'static>(key: &ServiceKey<T>, instance: ActorRef<T>) -> Self {
    Self { key: key.identity().clone(), instance: ServiceInstance::new(instance) }
  }

  pub(crate) fn service_instance<T: Send + 'static>(&self, key: &ServiceKey<T>) -> ActorRef<T> {
    assert_eq!(key.identity(), &self.key, "wrong instance key");
    self.instance.typed()
  }
}
