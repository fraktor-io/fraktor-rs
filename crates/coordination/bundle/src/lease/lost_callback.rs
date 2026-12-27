// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2019-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! What a lease calls when its owner loses it.

use fraktor_actor_kernel::kernel::sync::Arc;

use super::LeaseError;

/// Called when a lease is lost, with the failure behind it if there is one
/// (`scaladsl/Lease.scala:41-48`).
pub type LeaseLostCallback = Arc<dyn Fn(Option<LeaseError>) + Send + Sync>;
