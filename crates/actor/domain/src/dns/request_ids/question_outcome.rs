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

//! How a question to a DNS client ended.

/// How a question to a DNS client ended.
///
/// Mirrors the cases of `DnsQuestionAnswer` that `AsyncDnsResolver.RequestIdInjector` tells apart.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum QuestionOutcome {
  /// The client answered.
  Answered,
  /// The client already had a question with this id.
  DuplicateId,
  /// The question failed or timed out.
  Failed,
  /// The client replied something else.
  Unexpected,
}
