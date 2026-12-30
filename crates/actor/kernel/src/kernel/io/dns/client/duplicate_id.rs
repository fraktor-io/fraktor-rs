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

//! The refusal of an id that is in use.

/// Refuses a question because the DNS client waits for the answer to another one with this id.
///
/// Mirrors `DnsClient.DuplicateId`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct DuplicateId {
  id: i16,
}

impl DuplicateId {
  /// Names the question with `id`.
  #[must_use]
  pub const fn new(id: i16) -> Self {
    Self { id }
  }

  /// Returns the id of the question.
  #[must_use]
  pub const fn id(self) -> i16 {
    self.id
  }
}
