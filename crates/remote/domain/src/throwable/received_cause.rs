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

//! What has become of the cause of a received failure (`ThrowableSupport.scala:91-98`).

/// The cause that a failure arrived with.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ReceivedCause {
  /// The failure has none.
  Absent,
  /// It cannot be read, or it is no failure.
  Unreadable,
  /// It has been read, and is a failure itself.
  Failure,
}
