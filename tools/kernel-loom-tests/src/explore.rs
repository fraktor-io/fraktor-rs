// SPDX-License-Identifier: Apache-2.0

//! Runs a model under loom and tells what loom found.

use alloc::borrow::ToOwned;
use alloc::string::String;
use std::panic::{self, AssertUnwindSafe};
use std::println;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::Instant;

use loom::model::Builder;

use crate::atomics::{LeftOut, Watching};
use crate::loom_lock_factory::LoomLock;

/// Runs `model` under loom with the atomics of `files` in its sight and
/// without the orders that `left_out` names, prints how many interleavings it
/// tried and how long that took, and returns the message of the failure it
/// found, if any.
pub fn explore(name: &str, files: &'static [&'static str], left_out: LeftOut, model: fn()) -> Option<String> {
  explore_within(None, name, files, left_out, model)
}

/// Does what [`explore`] does, but leaves out the interleavings that take the
/// processor from a thread that could go on more than `preemptions` times.
/// This is for a model that has too many interleavings to try them all.
pub fn explore_within(
  preemptions: Option<usize>,
  name: &str,
  files: &'static [&'static str],
  left_out: LeftOut,
  model: fn(),
) -> Option<String> {
  let started = Instant::now();
  let iterations = Arc::new(AtomicUsize::new(0));
  let counted = Arc::clone(&iterations);
  let watching = Watching::new(files, left_out);
  let mut loom = Builder::new();
  loom.preemption_bound = preemptions.or(loom.preemption_bound);
  let outcome = panic::catch_unwind(AssertUnwindSafe(|| {
    loom.check(move || {
      counted.fetch_add(1, Ordering::Relaxed);
      model();
    });
  }));
  drop(watching);
  println!(
    "{name} on {:?} without {left_out:?}: {} interleavings, {:?}",
    LoomLock::in_use(),
    iterations.load(Ordering::Relaxed),
    started.elapsed()
  );
  outcome.err().map(|payload| {
    payload
      .downcast_ref::<String>()
      .cloned()
      .or_else(|| payload.downcast_ref::<&str>().map(|message| (*message).to_owned()))
      .unwrap_or_default()
  })
}
