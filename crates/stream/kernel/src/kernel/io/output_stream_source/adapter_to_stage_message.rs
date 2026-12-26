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

//! What the writer tells the stage (`OutputStreamSourceStage.AdapterToStageMessage`,
//! `OutputStreamSourceStage.scala:32-34`).

use fraktor_actor_kernel::kernel::bytes::byte_string::ByteString;

/// A writer's notice to the stage, delivered through the stage's async callback.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) enum AdapterToStageMessage {
  /// Emits `data` downstream and releases a permit once pushed (`Send`).
  Send(ByteString),
  /// Completes the stage once all buffered chunks have been pushed (`Close`).
  Close,
}
