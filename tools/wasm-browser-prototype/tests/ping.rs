// SPDX-License-Identifier: Apache-2.0
//! The demo's round trip on a real `ActorSystem`: each request runs exactly
//! its own number of round trips.
use std::{
  sync::{
    atomic::{AtomicU32, Ordering},
    Arc,
  },
  time::Duration,
};

use fraktor_actor_kernel::kernel::actor::{actor_system::ActorSystem, Props};
use wasm_browser_prototype::{
  ping::{Pinger, Ponger, StartPings},
  Host, HostBoundary, HostWakeSignal,
};

/// A host whose clock stands still; the round trip arms no timer and needs no pump.
struct StillHost;

impl Host for StillHost {
  fn now(&self) -> Duration {
    Duration::ZERO
  }

  fn set_timer(&self, token: u32, _after: Duration) {
    panic!("the round trip armed host timer {token}");
  }

  fn clear_timer(&self, _token: u32) {}

  fn request_pump(&self) {}
}

/// Sends each request of `counts` in turn, runs the system until idle after
/// each, and returns the pongs received in total.
fn pongs_after(counts: &[u32]) -> u32 {
  let host: Arc<dyn Host> = Arc::new(StillHost);
  let signal = Arc::new(HostWakeSignal::new(Arc::clone(&host)));
  let mut system = ActorSystem::new("ping", Arc::new(HostBoundary::new(host, signal)));
  let pongs = Arc::new(AtomicU32::new(0));
  let actor_pongs = Arc::clone(&pongs);
  let pinger = system.actor_of(Props::new(move || Pinger::new(Arc::clone(&actor_pongs))));
  let ponger = system.actor_of(Props::new(|| Ponger));
  for &count in counts {
    pinger.tell(StartPings { count, ponger: ponger.clone() }, pinger.no_sender());
    system.run_until_idle();
  }
  pongs.load(Ordering::Acquire)
}

#[test]
fn a_request_for_no_round_trips_sends_no_ping() {
  assert_eq!(pongs_after(&[0]), 0);
}

#[test]
fn every_request_runs_its_own_round_trips() {
  assert_eq!(pongs_after(&[5]), 5);
  assert_eq!(pongs_after(&[5, 5]), 10);
  assert_eq!(pongs_after(&[2, 0, 3]), 5);
}
