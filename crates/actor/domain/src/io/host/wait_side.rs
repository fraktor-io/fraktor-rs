// SPDX-License-Identifier: Apache-2.0
//
// Copyright 2024-2026 IDEO PLUS LLC
// Copyright 2026 The Fraktor Project Authors
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.

//! The two sides of a socket that a host waits for one by one.

/// A side of a socket, as [`Readiness`](crate::io::Readiness) has them.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum WaitSide {
  /// For a read or an accept.
  Read,
  /// For a write or the end of a connect.
  Write,
}
