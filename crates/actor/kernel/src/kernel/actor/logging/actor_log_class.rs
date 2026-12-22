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

//! The concrete type that supplied an actor log.

use core::any::{type_name, TypeId};

/// The Rust type of the source actor.
///
/// Mirrors the runtime class that Pekko's `LogSource.fromActor` provides.
#[derive(Clone, Copy, Debug)]
pub struct ActorLogClass {
  id: TypeId,
  name: &'static str,
}

impl ActorLogClass {
  /// Identifies a concrete actor type.
  pub fn of<A: 'static>() -> Self {
    Self { id: TypeId::of::<A>(), name: type_name::<A>() }
  }

  /// Returns the type identity within this program.
  pub fn type_id(self) -> TypeId {
    self.id
  }

  /// Returns the type name for display.
  pub fn type_name(self) -> &'static str {
    self.name
  }
}

impl PartialEq for ActorLogClass {
  fn eq(&self, other: &Self) -> bool {
    self.id == other.id
  }
}

impl Eq for ActorLogClass {}
