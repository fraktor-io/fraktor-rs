// SPDX-License-Identifier: Apache-2.0
//! The start of a process and the memory of idle actors. `ColdStart.scala` and `Density.scala` are the
//! same for the JVM.

use std::{fs, num::NonZeroUsize, process, process::Command, sync::mpsc::channel, thread::sleep};

use serde_json::{json, Value};

use super::{
  fraktor_backend::{Executor, FraktorClassic},
  plan::Plan,
  process_usage::ProcessUsage,
  protocol::{await_reply, ActorInit, Backend, Tally, Work},
  scenarios::hold_actors,
};

/// The line that a process prints as soon as its first actor has answered.
pub(super) const FIRST_REPLY: &str = "first reply";

const PROBE: usize = 42;

fn start() -> Box<FraktorClassic> {
  Box::new(FraktorClassic::new(Executor::ForkJoin(NonZeroUsize::MIN)))
}

/// The memory of this process that is resident now. `getrusage` only knows the maximum.
pub(super) fn resident_kib() -> Result<u64, String> {
  let text = match fs::read_to_string("/proc/self/status") {
    | Ok(status) => status.lines().find_map(|line| line.strip_prefix("VmRSS:")).unwrap_or_default().to_owned(),
    | Err(_) => {
      let ps = Command::new("ps").args(["-o", "rss=", "-p", &process::id().to_string()]).output();
      String::from_utf8_lossy(&ps.map_err(|error| format!("ps: {error}"))?.stdout).into_owned()
    },
  };
  let number = text.split_whitespace().next().and_then(|number| number.parse().ok());
  number.ok_or_else(|| format!("no resident set size in {text:?}"))
}

/// Starts the actor system and one actor, and calls `announce` when the actor has answered.
pub(super) fn first_reply(announce: impl FnOnce()) -> Result<Value, String> {
  let mut backend = start();
  let (stopped, stop) = channel();
  let actors = backend.spawn_batch(vec![ActorInit { id: 0, stopped, batch: None }]);
  let (reply, received) = channel();
  actors[0](Work::Probe(PROBE, reply));
  let receipt = await_reply(&received, "first reply");
  announce();
  let figures = json!({
    "first_replies": receipt.tally.count,
    "rss_kib": resident_kib()?,
    "max_rss_kib": ProcessUsage::read().max_rss_kib,
  });
  let expected = Tally { count: 1, checksum: PROBE };
  if receipt.tally != expected {
    return Err(format!("first reply: received {:?} instead of {expected:?}", receipt.tally));
  }
  actors[0](Work::Stop);
  await_reply(&stop, "stop");
  backend.shutdown();
  Ok(figures)
}

/// Measures the memory with `count` idle actors, each of which has answered one message.
pub(super) fn density(count: usize, plan: &Plan, progress: &dyn Fn()) -> Result<Value, String> {
  let mut backend = start();
  // Loads the code that creates, asks and stops actors, which must not count as memory of the actors.
  hold_actors(backend.as_mut(), 1, || sleep(plan.settle));
  progress();
  let base = resident_kib()?;
  let mut resident = Ok(0);
  hold_actors(backend.as_mut(), count, || {
    progress();
    sleep(plan.settle);
    resident = resident_kib();
  });
  let figures = json!({
    "held_actors": count,
    "base_rss_kib": base,
    "rss_kib": resident?,
    "max_rss_kib": ProcessUsage::read().max_rss_kib,
  });
  progress();
  backend.shutdown();
  Ok(figures)
}

#[cfg(test)]
#[path = "cold_test.rs"]
mod tests;
