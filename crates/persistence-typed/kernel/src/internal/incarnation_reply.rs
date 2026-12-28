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

//! Incarnation-tagged wrapper for snapshot store and journal deletion replies.

use fraktor_actor_kernel::kernel::{actor::dead_letter::DeadLetterSuppression, message::Message};

/// Tags a snapshot store or journal deletion reply with the requesting incarnation's
/// `actor_instance_id` so delayed replies from a prior incarnation are ignored after restart.
#[derive(Clone)]
pub(crate) struct IncarnationReply {
  pub(crate) actor_instance_id: i32,
  pub(crate) payload: Message,
}

impl DeadLetterSuppression for IncarnationReply {}
