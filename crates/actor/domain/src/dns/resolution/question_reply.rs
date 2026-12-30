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

//! What became of one question of an attempt.

/// What became of one question of an attempt.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum QuestionReply {
  /// The question is not part of the attempt.
  NotAsked,
  /// No reply has come yet.
  Pending,
  /// An answer came.
  Answered,
  /// The question failed or timed out.
  Failed,
}
