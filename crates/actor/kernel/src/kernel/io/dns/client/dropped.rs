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

//! The confirmation that a question is forgotten.

/// Confirms that a DNS client has forgotten the question with this id, so the id may be used again.
///
/// Mirrors `DnsClient.Dropped`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Dropped {
  id: i16,
}

impl Dropped {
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
