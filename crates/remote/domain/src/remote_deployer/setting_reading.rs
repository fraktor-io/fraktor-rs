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

//! What a getter of a deployment section does with a key.

/// How `getString` and `getStringList` answer for a key of a section over `reference.conf`
/// (`RemoteDeployer.scala:41, 45`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SettingReading {
  /// The key is not written, so the value of `reference.conf` counts.
  Default,
  /// The value that is written counts.
  Written,
  /// Refused: what is written has another type.
  Refused,
}
