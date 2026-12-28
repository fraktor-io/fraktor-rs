// SPDX-License-Identifier: Apache-2.0

//! An in-memory lease implementation, registered in a [`CoordinationSetup`].

mod in_memory_lease;
mod lease_coordinator;

use std::{
  future::Future,
  pin::pin,
  sync::Arc,
  task::{Context, Poll, Wake, Waker},
  thread::{self, Thread},
  time::Duration,
};

use fraktor_coordination::lease::config::{CoordinationSetup, HeartbeatInterval, LeaseConfig};
pub use in_memory_lease::InMemoryLease;
pub use lease_coordinator::LeaseCoordinator;

/// The configuration path under which [`setup`] stores the lease section.
pub const CONFIG_PATH: &str = "docs-lease";

const LEASE_CLASS: &str = "InMemoryLease";

/// Registers [`InMemoryLease`] under [`CONFIG_PATH`]. All leases of the setup compete at
/// `coordinator`.
#[must_use]
pub fn setup(coordinator: &LeaseCoordinator) -> CoordinationSetup {
  let coordinator = coordinator.clone();
  let config = LeaseConfig::new()
    .with_lease_class(LEASE_CLASS)
    .with_heartbeat_timeout(Duration::from_secs(100))
    .with_heartbeat_interval(HeartbeatInterval::Every(Duration::from_secs(1)))
    .with_lease_operation_timeout(Duration::from_secs(1));
  CoordinationSetup::new()
    .with_lease_config(CONFIG_PATH, config)
    .with_implementation(LEASE_CLASS, move |settings, _| {
      Ok(Arc::new(InMemoryLease::new(settings, coordinator.clone())))
    })
}

struct Unpark(Thread);

impl Wake for Unpark {
  fn wake(self: Arc<Self>) {
    self.0.unpark();
  }
}

/// Blocks this thread until `future` has ended. Call it outside an actor only.
pub fn block_on<F: Future>(future: F) -> F::Output {
  let mut future = pin!(future);
  let waker = Waker::from(Arc::new(Unpark(thread::current())));
  let mut context = Context::from_waker(&waker);
  loop {
    match future.as_mut().poll(&mut context) {
      | Poll::Ready(output) => return output,
      | Poll::Pending => thread::park(),
    }
  }
}
