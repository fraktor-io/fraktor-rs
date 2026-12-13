// SPDX-License-Identifier: Apache-2.0

//! Names the host, then asks with a deadline and prints whether the deadline
//! came: `ask.deadline=fired` or `ask.deadline=silent`. When the binary
//! linked the host of one provider and the deadline timer of another,
//! `deadline_timer` panics before the ask, and the binary exits with the
//! panic's message on stderr.

#[path = "../hosts.rs"]
mod hosts;

use std::sync::mpsc;
use std::time::Duration;

fn main() {
  hosts::print_host_and_start();
  let (fired, came) = mpsc::channel();
  let _stop = deadline_kernel::ask_with_deadline(Duration::from_millis(10), move || {
    let _ = fired.send(());
  });
  let deadline = if came.recv_timeout(Duration::from_secs(5)).is_ok() { "fired" } else { "silent" };
  println!("ask.deadline={deadline}");
}
