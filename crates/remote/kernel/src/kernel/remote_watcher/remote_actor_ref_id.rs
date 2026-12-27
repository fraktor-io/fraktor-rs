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

//! Immutable identifier for a local or remote actor reference used in remote death watch
//! (`RemoteWatcher.scala:49-50`).

use alloc::string::String;

use fraktor_actor_kernel::kernel::actor::actor_ref::ActorRef;
use fraktor_actor_kernel_domain::actor::Address;

/// Identifies an actor by its system [`Address`], hierarchical path, and incarnation UID.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct RemoteActorRefId {
  address: Address,
  path: String,
  uid: u64,
}

impl RemoteActorRefId {
  /// Constructs a new actor reference identifier.
  #[must_use]
  pub fn new(address: Address, path: impl Into<String>, uid: u64) -> Self {
    Self { address, path: path.into(), uid }
  }

  /// System address hosting this actor.
  #[must_use]
  pub const fn address(&self) -> &Address {
    &self.address
  }

  /// Hierarchical actor path (for example `"/user/b1"`).
  #[must_use]
  pub fn path(&self) -> &str {
    &self.path
  }

  /// Actor incarnation UID.
  #[must_use]
  pub const fn uid(&self) -> u64 {
    self.uid
  }
}

impl From<&ActorRef> for RemoteActorRefId {
  fn from(actor: &ActorRef) -> Self {
    let path = actor.path();
    Self::new(path.root().address().clone(), path.to_string_without_address(), u64::from(actor.uid().cast_unsigned()))
  }
}
