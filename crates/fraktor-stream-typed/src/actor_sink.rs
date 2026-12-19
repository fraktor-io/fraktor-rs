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

//! Typed `ActorSink` builders (`ActorSink.scala:24-114`).

#[expect(clippy::module_inception, reason = "the leaf module is named after its public type ActorSink")]
mod actor_sink;
mod typed_actor_ref_backpressure_sink;
mod typed_actor_ref_sink;

pub use actor_sink::ActorSink;
pub use typed_actor_ref_backpressure_sink::TypedActorRefBackpressureSink;
pub use typed_actor_ref_sink::TypedActorRefSink;
