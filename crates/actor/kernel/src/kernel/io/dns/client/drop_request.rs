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

//! The request to forget a question.

use super::DnsQuestion;

/// Asks a DNS client to forget a question that the resolver does not wait for any more.
///
/// Mirrors `DnsClient.DropRequest`. The client confirms with [`Dropped`](super::Dropped).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DropRequest {
  question: DnsQuestion,
}

impl DropRequest {
  /// Asks to forget `question`.
  #[must_use]
  pub const fn new(question: DnsQuestion) -> Self {
    Self { question }
  }

  /// Returns the question to forget.
  #[must_use]
  pub const fn question(&self) -> &DnsQuestion {
    &self.question
  }
}
