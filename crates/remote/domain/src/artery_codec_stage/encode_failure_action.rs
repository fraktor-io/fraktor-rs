// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2016-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! What follows a failed encoding (`remote/src/main/scala/org/apache/pekko/remote/artery/Codecs.scala:175-210`).

/// Disposition of an outbound message whose serialization failed.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum EncodeFailureAction {
  /// Log the failure and fail the stage, because a system message must not get lost.
  FailStage,
  /// Log the message as oversized, publish it as dropped, and take the next one.
  DropOversized,
  /// Log the failure and take the next message.
  LogAndContinue,
}
