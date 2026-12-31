// SPDX-License-Identifier: Apache-2.0

//! Lease lifecycle: two owners compete for one lease, and at most one of them holds it.
//!
//! Teaches:
//! - Registering a `Lease` implementation and its section in a `CoordinationSetup`
//! - Looking a lease up with `LeaseProvider::get_lease`, one instance for each owner
//! - `Lease::acquire`, `Lease::check_lease`, and `Lease::release`
//! - Learning about a lost lease with `Lease::acquire_with_callback`
//!
//! Pekko v2.0.0:
//! - `docs/src/test/scala/docs/coordination/LeaseDocSpec.scala`
//!
//! Run:
//! `cargo run -p fraktor-examples --example coordination_lease_lifecycle`

use std::{
  io::{self, Write},
  sync::{mpsc, Arc},
};

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_kernel::kernel::actor::{
  actor_system::{configuration::LoggingSettings, ActorSystem},
  logging::LogLevel,
  setup::ActorSystemSetup,
};
use fraktor_coordination::lease::{provider::LeaseProvider, Lease, LeaseError};
use fraktor_examples::{
  coordination_lease::{block_on, setup, LeaseCoordinator, CONFIG_PATH},
  run_example,
};

const LEASE_NAME: &str = "shard-1";

fn acquire(out: &mut dyn Write, lease: &dyn Lease) -> io::Result<()> {
  let acquired = block_on(lease.acquire()).map_err(io::Error::other)?;
  report(out, lease, "acquire", acquired)
}

fn release(out: &mut dyn Write, lease: &dyn Lease) -> io::Result<()> {
  let released = block_on(lease.release()).map_err(io::Error::other)?;
  report(out, lease, "release", released)
}

fn report(out: &mut dyn Write, lease: &dyn Lease, operation: &str, answer: bool) -> io::Result<()> {
  let owner = lease.settings().owner_name();
  writeln!(out, "{owner}: {operation}={answer} check_lease={}", lease.check_lease())
}

fn lose_lease(out: &mut dyn Write, coordinator: &LeaseCoordinator, lease: &dyn Lease) -> io::Result<()> {
  let (lost, reasons) = mpsc::channel();
  let callback = Arc::new(move |reason: Option<LeaseError>| {
    let reason = reason.map_or_else(|| "unknown".to_owned(), |error| error.to_string());
    // Nobody waits for the reason any more when the receiver is gone.
    drop(lost.send(reason));
  });
  let acquired = block_on(lease.acquire_with_callback(callback)).map_err(io::Error::other)?;
  report(out, lease, "acquire_with_callback", acquired)?;

  let reason = LeaseError::Failed("heartbeat missed".to_owned());
  coordinator.revoke(lease.settings().lease_name(), reason).map_err(io::Error::other)?;
  let reason = reasons.try_recv().map_err(io::Error::other)?;
  writeln!(out, "{}: lease lost ({reason}) check_lease={}", lease.settings().owner_name(), lease.check_lease())
}

fn run(out: &mut dyn Write) -> io::Result<()> {
  let coordinator = LeaseCoordinator::default();
  let setup = ActorSystemSetup::empty()
    .and(LoggingSettings::defaults().with_log_level(LogLevel::Off))
    .with_setup(setup(&coordinator));
  let system = ActorSystem::with_setup("CoordinationLease", Arc::new(ChannelBoundary::new()), setup);
  let provider = LeaseProvider::get(&system.downgrade()).map_err(io::Error::other)?;
  let lease_a = provider.get_lease(LEASE_NAME, CONFIG_PATH, "owner-a").map_err(io::Error::other)?;
  let lease_b = provider.get_lease(LEASE_NAME, CONFIG_PATH, "owner-b").map_err(io::Error::other)?;
  writeln!(out, "{}", lease_a.settings())?;
  writeln!(out, "{}", lease_b.settings())?;

  writeln!(out, "-- owner-a holds the lease, so owner-b does not get it")?;
  acquire(out, &*lease_a)?;
  acquire(out, &*lease_b)?;

  writeln!(out, "-- owner-a releases the lease, and owner-b takes over")?;
  release(out, &*lease_a)?;
  acquire(out, &*lease_b)?;
  release(out, &*lease_b)?;

  writeln!(out, "-- owner-a loses the lease without a release")?;
  lose_lease(out, &coordinator, &*lease_a)?;
  acquire(out, &*lease_b)?;
  release(out, &*lease_b)?;
  writeln!(out, "holder at the end: {:?}", coordinator.holder(LEASE_NAME))
}

fn main() -> io::Result<()> {
  run_example(run)
}
