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

//! The private mailbox message retains the admission until cleanup starts.
//! Only the public failure is passed to the plugin callback and the requester.

use fraktor_actor_kernel::kernel::sync::Arc;

use super::protocol::SaveSnapshotFailure;
use crate::extension::termination_drain::AcceptedCallGuard;

pub(super) struct FailedSave {
  pub(super) failure: SaveSnapshotFailure,
  pub(super) guard: Arc<AcceptedCallGuard>,
}
