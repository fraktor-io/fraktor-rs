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

//! The effects of spawning a child actor or a message adapter.
//!
//! Mirrors `Effect.Spawned`, `Effect.SpawnedAnonymous` and
//! `Effect.SpawnedAnonymousAdapter` of Pekko's `Effect.scala`.

use fraktor_actor_typed_kernel::{actor_ref::ActorRef, context::ChildBehavior, props::Props};
use std::convert::Infallible;

mod spawned_adapter;
mod spawned_anonymous;
mod spawned_anonymous_adapter;
mod spawned_impl;

pub use spawned_adapter::SpawnedAdapter;
pub use spawned_anonymous::SpawnedAnonymous;
pub use spawned_anonymous_adapter::SpawnedAnonymousAdapter;

/// A named child the behavior spawned.
///
/// Mirrors `Effect.Spawned`. Two of them are equal when they spawned the same
/// behavior under the same name with equal [`Props`]; the reference of the
/// child does not count, as in Pekko.
#[derive(Clone, Debug)]
pub struct Spawned {
  behavior: ChildBehavior,
  child_name: String,
  props: Props,
  child: Option<ActorRef<Infallible>>,
}
