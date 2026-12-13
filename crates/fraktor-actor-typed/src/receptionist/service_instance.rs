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

//! Type-erased storage for an original typed service reference.

use alloc::sync::Arc;
use core::{any::Any, convert::Infallible, fmt};

use crate::actor_ref::ActorRef;

#[derive(Clone)]
pub(crate) struct ServiceInstance {
  actor: ActorRef<Infallible>,
  typed: Arc<dyn Any + Send + Sync>,
}

impl ServiceInstance {
  pub(super) fn new<T: Send + 'static>(actor: ActorRef<T>) -> Self {
    Self { actor: actor.to_nothing(), typed: Arc::new(actor) }
  }

  pub(crate) fn actor(&self) -> &ActorRef<Infallible> {
    &self.actor
  }

  pub(super) fn typed<T: Send + 'static>(&self) -> ActorRef<T> {
    self.typed.downcast_ref::<ActorRef<T>>().expect("the key matches this actor's protocol").clone()
  }
}

impl PartialEq for ServiceInstance {
  fn eq(&self, other: &Self) -> bool {
    self.actor == other.actor
  }
}

impl Eq for ServiceInstance {}

impl fmt::Debug for ServiceInstance {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    self.actor.fmt(f)
  }
}
