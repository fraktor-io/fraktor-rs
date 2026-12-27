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

//! Page and refresh policy.

use core::{num::NonZeroUsize, time::Duration};

/// Settings shared by live and finite queries.
#[derive(Clone, Copy, Debug)]
pub struct ReadJournalSettings {
  /// Maximum rows per call.
  pub page_size: NonZeroUsize,
  /// Delay before rechecking an empty live result.
  pub refresh_interval: Duration,
}
