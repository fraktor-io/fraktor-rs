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

mod adapter;
mod anonymous;
mod anonymous_adapter;
mod spawned_value;

pub use adapter::SpawnedAdapter;
pub use anonymous::SpawnedAnonymous;
pub use anonymous_adapter::SpawnedAnonymousAdapter;
pub use spawned_value::Spawned;
