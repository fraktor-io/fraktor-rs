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

//! The identity of a service key independent of its static message type.

use alloc::sync::Arc;
use core::any::{type_name, TypeId};

/// A service key's ID and protocol identity.
///
/// Key equality considers both the identifier and the protocol, as
/// Pekko's `DefaultServiceKey` does. Rust identifies the protocol by its
/// `TypeId` and retains its type name for diagnostics.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct ServiceKeyId {
  id: Arc<str>,
  protocol: TypeId,
  protocol_name: &'static str,
}

impl ServiceKeyId {
  pub(super) fn of<T: 'static>(id: &str) -> Self {
    Self { id: Arc::from(id), protocol: TypeId::of::<T>(), protocol_name: type_name::<T>() }
  }

  /// Returns the caller-chosen service identifier.
  pub fn id(&self) -> &str {
    &self.id
  }

  /// Returns the Rust type name of the protocol.
  pub fn protocol_name(&self) -> &'static str {
    self.protocol_name
  }
}
