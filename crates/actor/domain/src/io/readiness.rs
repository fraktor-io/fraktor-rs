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

//! What a socket is waited for, or found ready for.

/// What a socket is waited for, or found ready for.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Readiness {
  /// For a read or an accept.
  pub read: bool,
  /// For a write or the end of a connect.
  pub write: bool,
}

impl Readiness {
  /// Whether there is anything to wait for.
  #[must_use]
  pub const fn is_any(self) -> bool {
    self.read || self.write
  }
}
