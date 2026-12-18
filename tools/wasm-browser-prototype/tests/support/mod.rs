// SPDX-License-Identifier: Apache-2.0
//! A host with a manual clock that keeps the timers and pump requests the
//! adapter makes, in place of the JavaScript event loop.

use std::{
  collections::BTreeMap,
  sync::{
    atomic::{AtomicUsize, Ordering},
    Mutex,
  },
  time::Duration,
};

use wasm_browser_prototype::Host;

#[derive(Default)]
pub struct FakeHost {
  pub now:   Mutex<Duration>,
  /// token -> deadline
  pub armed: Mutex<BTreeMap<u32, Duration>>,
  pub pumps: AtomicUsize,
}

impl FakeHost {
  /// The tokens of the armed timers, in ascending order.
  pub fn armed(&self) -> Vec<u32> {
    self.armed.lock().unwrap().keys().copied().collect()
  }

  /// Removes the armed timer of `token`, as the host does when it fires.
  pub fn fire(&self, token: u32) -> bool {
    self.armed.lock().unwrap().remove(&token).is_some()
  }
}

impl Host for FakeHost {
  fn now(&self) -> Duration {
    *self.now.lock().unwrap()
  }

  fn set_timer(&self, token: u32, after: Duration) {
    let deadline = self.now() + after;
    assert!(self.armed.lock().unwrap().insert(token, deadline).is_none(), "token {token} armed twice");
  }

  fn clear_timer(&self, token: u32) {
    assert!(self.armed.lock().unwrap().remove(&token).is_some(), "cleared token {token} was not armed");
  }

  fn request_pump(&self) {
    self.pumps.fetch_add(1, Ordering::AcqRel);
  }
}
