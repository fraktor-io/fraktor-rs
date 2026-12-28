// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2014-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! The effect of spawning a named message adapter.

use std::convert::Infallible;

use fraktor_actor_typed_kernel::actor_ref::ActorRef;

/// A named message adapter spawned by a behavior.
///
/// Mirrors `Effect.SpawnedAdapter`. Two instances are equal when they have the
/// same `name`; the adapter reference is ignored, as in Pekko.
#[derive(Clone, Debug)]
pub struct SpawnedAdapter {
  name: String,
  adapter_ref: Option<ActorRef<Infallible>>,
}

impl SpawnedAdapter {
  /// Creates an expected `SpawnedAdapter` effect with `name` and no reference.
  ///
  /// Mirrors `Effects.spawnedAdapter(name)`.
  pub fn new(name: &str) -> Self {
    Self { name: name.to_owned(), adapter_ref: None }
  }

  /// Creates a recorded `SpawnedAdapter` effect carrying `adapter_ref`.
  pub(crate) fn of(name: &str, adapter_ref: ActorRef<Infallible>) -> Self {
    Self { name: name.to_owned(), adapter_ref: Some(adapter_ref) }
  }

  /// Returns the name of the spawned adapter.
  pub fn name(&self) -> &str {
    &self.name
  }

  /// Returns the adapter reference, when the effect was recorded.
  pub fn adapter_ref(&self) -> Option<&ActorRef<Infallible>> {
    self.adapter_ref.as_ref()
  }
}

impl PartialEq for SpawnedAdapter {
  fn eq(&self, other: &Self) -> bool {
    self.name == other.name
  }
}

impl Eq for SpawnedAdapter {}
