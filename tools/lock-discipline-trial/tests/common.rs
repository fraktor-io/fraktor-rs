// SPDX-License-Identifier: Apache-2.0

//! What the trial's tests share: a bounded wait for a call that may never
//! return.

use std::{sync::mpsc, time::Duration};

/// How a call run on its own thread ended.
use std::any::Any;
use std::panic;
use std::thread;
#[derive(Debug, PartialEq, Eq)]
pub enum Ending {
  Returned,
  Panicked(String),
  StillRunning,
}

/// Runs `body` on a new thread and waits at most `limit` for it. A thread
/// that is still running is left blocked; the test process ends it.
pub fn run_bounded(limit: Duration, body: impl FnOnce() + Send + 'static) -> Ending {
  let (sender, receiver) = mpsc::channel();
  thread::spawn(move || {
    let ending = match panic::catch_unwind(panic::AssertUnwindSafe(body)) {
      | Ok(()) => Ending::Returned,
      | Err(payload) => Ending::Panicked(message(&*payload)),
    };
    sender.send(ending).ok();
  });
  receiver.recv_timeout(limit).unwrap_or(Ending::StillRunning)
}

fn message(payload: &(dyn Any + Send)) -> String {
  payload
    .downcast_ref::<String>()
    .cloned()
    .or_else(|| payload.downcast_ref::<&str>().map(|text| (*text).to_string()))
    .unwrap_or_default()
}
