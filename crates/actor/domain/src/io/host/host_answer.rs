// SPDX-License-Identifier: Apache-2.0
//
// Copyright 2024-2026 IDEO PLUS LLC
// Copyright 2026 The Fraktor Project Authors
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.

//! What a host says to a change of what it waits for.

/// What a host says to a [`WaitChange`](super::WaitChange).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum HostAnswer {
  /// It has made the change.
  Accepted,
  /// It has not made the change. It has no memory for an addition, or had nothing to remove.
  Refused,
  /// It has not said anything.
  Missing,
}
