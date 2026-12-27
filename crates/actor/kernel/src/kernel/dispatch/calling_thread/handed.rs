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

//! What became of a ticket that an executor was offered.

use crate::kernel::dispatch::pool::SecondRefusal;

/// What became of a ticket for an executor.
pub(crate) enum Handed {
  Taken,
  /// The executor refused it twice, which was reported.
  Refused(SecondRefusal),
  /// The executor refused it twice when nothing was left for it to run, so
  /// nobody hears of it.
  Unneeded,
}
