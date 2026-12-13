// SPDX-License-Identifier: Apache-2.0

//! The kernel of the deadline link controls. It knows the port and nothing
//! else. It reaches the host through `execution_host`, and with the feature
//! `blocking-api` it keeps the deadline of an ask on `deadline_timer`.
//!
//! The shape follows the real kernel (`kernel/pattern/ask_protocol.rs`): the
//! public ask is generic, and the code that refers to the deadline symbol is
//! a private function that is not, in the same module as the code that
//! refers to the host. `start` stands for `ActorSystem::start`: under
//! blocking-api it calls `deadline_timer` once, as the real kernel does, so a
//! binary without a deadline timer fails to link whether or not it asks
//! (control (iii)). The knobs `start-reference-*` replace that call, to
//! measure the other mechanisms. The object layout is this fixture's, not
//! the real kernel's.

#![no_std]

extern crate alloc;

#[cfg(feature = "blocking-api")]
use alloc::boxed::Box;
#[cfg(feature = "blocking-api")]
use core::time::Duration;

use fraktor_actor_port as port;

/// The execution context the host names for the caller.
use core::hint;
#[must_use]
pub fn execution_context() -> Option<usize> {
  port::execution_host().context_id()
}

/// Starts a system, as `ActorSystem::start` does: under blocking-api, it
/// reads the deadline timer the binary links.
pub fn start() {
  #[cfg(all(
    feature = "blocking-api",
    not(any(
      feature = "start-reference-none",
      feature = "start-reference-used-static",
      feature = "start-reference-address"
    ))
  ))]
  let _deadline_timer = port::deadline_timer();
  #[cfg(all(feature = "blocking-api", feature = "start-reference-address"))]
  hint::black_box(port::deadline_timer as fn() -> &'static dyn port::DeadlineTimer);
}

/// The deadline timer's accessor, kept by `#[used]` (knob
/// `start-reference-used-static`).
#[cfg(all(feature = "blocking-api", feature = "start-reference-used-static"))]
#[used]
static DEADLINE_TIMER_ACCESSOR: fn() -> &'static dyn port::DeadlineTimer = port::deadline_timer;

/// Runs `on_deadline` once, `delay` from now in real time, outside the
/// timer's context, and returns what stops it, as the deadline of an ask
/// notifies the watchers of its reply handle.
#[cfg(feature = "blocking-api")]
pub fn ask_with_deadline<F>(delay: Duration, on_deadline: F) -> Box<dyn FnOnce() + Send>
where
  F: FnOnce() + Send + 'static, {
  schedule_watch_timeout(delay, Box::new(on_deadline))
}

#[cfg(feature = "blocking-api")]
fn schedule_watch_timeout(delay: Duration, on_deadline: Box<dyn FnOnce() + Send>) -> Box<dyn FnOnce() + Send> {
  port::deadline_timer().schedule_after(delay, Box::new(move || Some(on_deadline)))
}
