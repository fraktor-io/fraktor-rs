// SPDX-License-Identifier: Apache-2.0
//
// Copyright 2024-2026 IDEO PLUS LLC
// Copyright 2026 The Fraktor Project Authors
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.

use alloc::sync::{Arc, Weak};
use core::sync::atomic::{AtomicBool, Ordering};

use crate::internal::{Input, SharedStash};

/// Records when it is dropped whether the stash is unlocked.
struct GuardedCommand {
  stash: Weak<SharedStash<Self>>,
  is_unlocked: Arc<AtomicBool>,
}

impl Drop for GuardedCommand {
  fn drop(&mut self) {
    let stash = self.stash.upgrade().expect("a stash");
    let _ = stash.is_empty();
    self.is_unlocked.store(true, Ordering::Relaxed);
  }
}

#[test]
fn should_drop_stashed_inputs_without_holding_the_stash_lock() {
  let (stash, is_unlocked) = (Arc::new(SharedStash::<GuardedCommand>::new(1)), Arc::new(AtomicBool::new(false)));
  let command = GuardedCommand { stash: Arc::downgrade(&stash), is_unlocked: is_unlocked.clone() };
  assert!(stash.stash(Input::Command(command)).is_ok());
  stash.clear();
  assert!(stash.is_empty());
  assert!(is_unlocked.load(Ordering::Relaxed));
}
