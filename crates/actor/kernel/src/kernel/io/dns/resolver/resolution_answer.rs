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

//! What came of a resolution.

use super::ResolveFailed;
use crate::kernel::io::dns::dns_protocol::{Resolve, Resolved};

/// Tells the resolver what came of the resolution for `request`.
///
/// Mirrors `AsyncDnsResolver.ResolutionAnswer`.
pub(super) struct ResolutionAnswer {
  pub(super) request: Resolve,
  pub(super) result: Result<Resolved, ResolveFailed>,
}
