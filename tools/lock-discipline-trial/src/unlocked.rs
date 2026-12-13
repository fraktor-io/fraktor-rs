// SPDX-License-Identifier: Apache-2.0

//! The level of a key that holds no lock.

use crate::level::Level;

/// The level of a key that holds no lock: every level is after it.
pub enum Unlocked {}

impl Level for Unlocked {}
