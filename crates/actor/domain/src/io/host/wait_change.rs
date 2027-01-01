// SPDX-License-Identifier: Apache-2.0
//
// Copyright 2024-2026 IDEO PLUS LLC
// Copyright 2026 The Fraktor Project Authors
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.

//! What a host that keeps its requests has to be told about one side of a socket.

/// What a host that keeps its requests has to be told about one side of a socket.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum WaitChange {
  /// Nothing. It waits for the side exactly when it was asked to.
  Keep,
  /// To wait for the side from now on.
  Add,
  /// To wait for the side no longer.
  Remove,
}
