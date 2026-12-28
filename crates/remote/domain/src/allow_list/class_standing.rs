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

//! What the configuration says about a class (`ProtobufSerializer.isInAllowList`,
//! `ProtobufSerializer.scala:194-216`).

/// The grounds on which a class can be allowed.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ClassStanding {
  /// The name of the class is on the allow list.
  pub is_listed: bool,
  /// The name of its superclass or of one of its interfaces is on the allow list, one level up.
  pub has_listed_parent: bool,
  /// `serialization-bindings` gives the class to the serializer that reads it.
  pub is_bound: bool,
}

impl ClassStanding {
  /// Returns whether the class may be read. One ground is enough.
  #[must_use]
  pub const fn is_allowed(self) -> bool {
    self.is_listed || self.has_listed_parent || self.is_bound
  }
}
