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

//! A response to a replay in batches.

use fraktor_actor_kernel::kernel::actor::dead_letter::DeadLetterSuppression;

use super::ReplayResponse;

/// A response together with the incarnation that asked for the replay, so that a
/// restarted actor can tell it from its own (`JournalProtocol.scala:250-253`).
#[derive(Clone)]
pub struct ReplayBatchResponse {
  /// The incarnation from [`ReplayControl::WithBatching`](super::ReplayControl).
  pub actor_instance_id: i32,
  /// The response.
  pub response: ReplayResponse,
}

impl DeadLetterSuppression for ReplayBatchResponse {}
