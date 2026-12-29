// SPDX-License-Identifier: Apache-2.0
//
// Copyright 2024-2026 IDEO PLUS LLC
// Copyright 2026 The Fraktor Project Authors
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.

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
