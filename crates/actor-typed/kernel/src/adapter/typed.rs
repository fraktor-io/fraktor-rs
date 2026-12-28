// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2016-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! The operations typed actor contexts, references and systems gain from the
//! adapter.
//!
//! Mirrors the `TypedActorContextOps`, `TypedActorRefOps` and
//! `TypedActorSystemOps` implicit classes of Pekko's
//! `scaladsl/adapter/package.scala`.

mod typed_actor_context_ops;
mod typed_actor_ref_ops;
mod typed_actor_system_ops;

pub use typed_actor_context_ops::TypedActorContextOps;
pub use typed_actor_ref_ops::TypedActorRefOps;
pub use typed_actor_system_ops::TypedActorSystemOps;
