// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2018-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Typed `ActorSource` builders (`ActorSource.scala:24-108`).

#[expect(clippy::module_inception, reason = "the leaf module is named after its public type ActorSource")]
mod actor_source;
mod typed_actor_ref_backpressure_source;
mod typed_actor_ref_source;

pub use actor_source::ActorSource;
pub use typed_actor_ref_backpressure_source::TypedActorRefBackpressureSource;
pub use typed_actor_ref_source::TypedActorRefSource;
