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

//! Message sent to HAL in the typed `ActorContext::ask_with_status` example.

use fraktor_actor_kernel::kernel::pattern::StatusReply;
use fraktor_actor_typed_kernel::actor_ref::ActorRef;

use super::DoorRequest;

/// A [`DoorRequest`] with the reference HAL answers to.
#[derive(Clone)]
pub struct HalRequest {
  /// What Dave asks for.
  pub request: DoorRequest,
  /// Where HAL sends its status reply.
  pub reply_to: ActorRef<StatusReply<&'static str>>,
}
