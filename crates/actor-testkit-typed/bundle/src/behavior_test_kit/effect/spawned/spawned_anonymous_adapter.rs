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

//! The effect of spawning an anonymous message adapter.

use std::convert::Infallible;

use fraktor_actor_typed_kernel::actor_ref::ActorRef;

/// An anonymous message adapter spawned by a behavior.
///
/// Mirrors `Effect.SpawnedAnonymousAdapter`. Equality ignores the reference,
/// so every `SpawnedAnonymousAdapter` equals every other.
#[derive(Clone, Debug, Default)]
pub struct SpawnedAnonymousAdapter {
  adapter_ref: Option<ActorRef<Infallible>>,
}

impl SpawnedAnonymousAdapter {
  /// Creates an expected `SpawnedAnonymousAdapter` effect with no reference.
  ///
  /// Mirrors `Effects.spawnedAnonymousAdapter()`.
  pub fn new() -> Self {
    Self { adapter_ref: None }
  }

  /// Creates a recorded `SpawnedAnonymousAdapter` effect carrying
  /// `adapter_ref`.
  pub(crate) fn of(adapter_ref: ActorRef<Infallible>) -> Self {
    Self { adapter_ref: Some(adapter_ref) }
  }

  /// Returns the adapter reference, when the effect was recorded.
  pub fn adapter_ref(&self) -> Option<&ActorRef<Infallible>> {
    self.adapter_ref.as_ref()
  }
}

impl PartialEq for SpawnedAnonymousAdapter {
  fn eq(&self, _other: &Self) -> bool {
    true
  }
}

impl Eq for SpawnedAnonymousAdapter {}
