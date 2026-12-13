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

//! The value of a file descriptor gauge.

/// The value of a file descriptor gauge: an exact count or limit, or
/// the ratio of the two.
#[derive(Clone, Copy, Debug, PartialEq)]
pub enum FileDescriptorValue {
  /// The number of open file descriptors.
  Open(u64),
  /// The file descriptor limit.
  Max(u64),
  /// The ratio of open descriptors to the limit.
  Ratio(f64),
}
