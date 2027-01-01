// SPDX-License-Identifier: Apache-2.0
//
// Copyright 2024-2026 IDEO PLUS LLC
// Copyright 2026 The Fraktor Project Authors
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.

//! What a host has to be told that keeps what it was asked to wait for.

mod host_answer;
mod host_waits;
mod wait_change;
mod wait_side;

pub use host_answer::HostAnswer;
pub use host_waits::HostWaits;
pub use wait_change::WaitChange;
pub use wait_side::WaitSide;
