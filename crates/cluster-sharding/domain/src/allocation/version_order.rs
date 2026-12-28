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

use core::cmp::Ordering;

/// How the application versions of two members compare.
///
/// The strategies compare versions only through this trait. The comparison of `AppVersion` in the cluster wraps at
/// 32 bits as upstream does (`Version.scala:163`), so it is not a total order and cannot be an `Ord`.
pub trait VersionOrder {
  /// Compares two versions. `Greater` means that `self` is newer, and `Equal` that both are the same version.
  fn compare_version(&self, other: &Self) -> Ordering;
}
