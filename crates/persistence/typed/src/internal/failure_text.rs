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

//! The text of a failure inside another one.

use alloc::string::{String, ToString};

use fraktor_actor_kernel::kernel::actor::supervision::ActorError;
use fraktor_actor_typed::context::ActorContext;

/// Returns the text of `error`, for a panic the one that the actor system finds in its payload.
pub(crate) fn failure_text<M: 'static>(ctx: &mut dyn ActorContext<M>, error: &ActorError) -> String {
  ctx.log().describe_failure(error).map_or_else(|| error.to_string(), |described| described.to_string())
}
