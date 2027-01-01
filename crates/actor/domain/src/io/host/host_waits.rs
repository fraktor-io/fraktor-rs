// SPDX-License-Identifier: Apache-2.0
//
// Copyright 2024-2026 IDEO PLUS LLC
// Copyright 2026 The Fraktor Project Authors
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.

//! What a host that keeps its requests waits for, beside what it was asked to wait for.

use core::time::Duration;

use super::{HostAnswer, WaitChange, WaitSide};
use crate::io::Readiness;

#[cfg(test)]
#[path = "host_waits_test.rs"]
mod tests;

/// What a host is asked to wait for of one socket, and what it waits for at the moment.
///
/// The host keeps a request until the socket is ready once. So it has to be told only of what changes, and a
/// request that it refused is a change that is left over.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct HostWaits {
  /// What the host is asked to wait for.
  pub waits: Readiness,
  /// What the host waits for at the moment.
  pub held: Readiness,
}

impl HostWaits {
  /// The longest wait while the host has no memory for a request.
  pub const RETRY: Duration = Duration::from_millis(10);

  /// Asks for `waits` from now on, and for nothing else. Answers whether that is something new.
  pub const fn ask(&mut self, waits: Readiness) -> bool {
    let is_new = self.waits.read != waits.read || self.waits.write != waits.write;
    self.waits = waits;
    is_new
  }

  /// What the host has to be told of `side`, so that it waits for what it was asked for.
  #[must_use]
  pub const fn change(self, side: WaitSide) -> WaitChange {
    let (is_asked, is_held) = match side {
      | WaitSide::Read => (self.waits.read, self.held.read),
      | WaitSide::Write => (self.waits.write, self.held.write),
    };
    if is_asked == is_held {
      WaitChange::Keep
    } else if is_asked {
      WaitChange::Add
    } else {
      WaitChange::Remove
    }
  }

  /// Notes what the host said to `change` of `side`. Answers whether the change is left for the next wait.
  ///
  /// A host that refuses to remove a request did not have it any longer.
  pub const fn answered(&mut self, side: WaitSide, change: WaitChange, answer: HostAnswer) -> bool {
    let is_held = match (change, answer) {
      | (WaitChange::Keep, _) => return false,
      | (WaitChange::Add, HostAnswer::Accepted) => true,
      | (WaitChange::Remove, HostAnswer::Accepted | HostAnswer::Refused) => false,
      | (WaitChange::Add, HostAnswer::Refused | HostAnswer::Missing) | (WaitChange::Remove, HostAnswer::Missing) => {
        return true;
      },
    };
    match side {
      | WaitSide::Read => self.held.read = is_held,
      | WaitSide::Write => self.held.write = is_held,
    }
    false
  }

  /// Notes that `side` is ready. That ends the request.
  pub const fn ready(&mut self, side: WaitSide) {
    match side {
      | WaitSide::Read => {
        self.waits.read = false;
        self.held.read = false;
      },
      | WaitSide::Write => {
        self.waits.write = false;
        self.held.write = false;
      },
    }
  }

  /// How long a wait may last that was given `limit`. It ends soon while a change `is_left`, so that the host is
  /// told of it again.
  #[must_use]
  pub fn longest(limit: Duration, is_left: bool) -> Duration {
    if is_left && Self::RETRY < limit {
      Self::RETRY
    } else {
      limit
    }
  }
}
