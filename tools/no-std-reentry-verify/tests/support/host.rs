// SPDX-License-Identifier: Apache-2.0
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

//! The host's model of a board's execution contexts, shared by the tests.
//!
//! Each thread is one context, named by the address of a thread local.
//! `in_interrupt` runs a closure as an interrupt handler that preempts the
//! current context on the same thread, as an exception does on Cortex-M.

// Each test crate uses a part of this module.
#![allow(dead_code)]

use std::{
  any::Any,
  cell::Cell,
  fmt::Debug,
  panic::{catch_unwind, AssertUnwindSafe},
  time::Duration,
};

use core::ptr;
pub const ALREADY_BORROWED: &str = "already borrowed: re-entrant or concurrent use";
pub const HANG_LIMIT: Duration = Duration::from_secs(10);

/// The first interrupt number of the model, far from any thread's name.
pub const FIRST_IRQ: usize = 0x1000;

thread_local! {
  static MARK: u8 = const { 0 };
  static INTERRUPT: Cell<usize> = const { Cell::new(0) };
}

/// The context the caller runs on: the active interrupt, else the thread.
pub fn context() -> usize {
  match INTERRUPT.with(Cell::get) {
    | 0 => MARK.with(|mark| ptr::from_ref(mark) as usize),
    | irq => irq,
  }
}

/// Runs `body` as the handler of interrupt `irq`, restoring the preempted
/// context on return or unwind.
pub fn in_interrupt<R>(irq: usize, body: impl FnOnce() -> R) -> R {
  struct Restore(usize);
  impl Drop for Restore {
    fn drop(&mut self) {
      INTERRUPT.with(|current| current.set(self.0));
    }
  }
  let _restore = Restore(INTERRUPT.with(|current| current.replace(irq)));
  body()
}

pub fn panic_text(payload: Box<dyn Any + Send>) -> String {
  payload
    .downcast_ref::<&str>()
    .map(|text| (*text).to_string())
    .or_else(|| payload.downcast_ref::<String>().cloned())
    .unwrap_or_default()
}

/// What `call` did: "returned <value>", "refused" when it panicked with
/// the early refusal, or "panicked <text>".
pub fn outcome<R: Debug>(call: impl FnOnce() -> R) -> String {
  match catch_unwind(AssertUnwindSafe(call)) {
    | Ok(value) => format!("returned {value:?}"),
    | Err(payload) => {
      let text = panic_text(payload);
      if text.contains(ALREADY_BORROWED) {
        "refused".to_string()
      } else {
        format!("panicked {text}")
      }
    },
  }
}
