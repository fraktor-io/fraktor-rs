// SPDX-License-Identifier: Apache-2.0

//! Checks that the in-memory leases of `coordination_lease_lifecycle` exclude each other, change
//! hands, and report their loss.

use std::{
  fs,
  path::Path,
  sync::{mpsc, Arc},
};

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_kernel::kernel::actor::{
  actor_system::{configuration::LoggingSettings, ActorSystem},
  logging::LogLevel,
  setup::ActorSystemSetup,
};
use fraktor_coordination::lease::{provider::LeaseProvider, Lease, LeaseError};
use fraktor_examples::coordination_lease::{block_on, setup, LeaseCoordinator, CONFIG_PATH};

const LEASE_NAME: &str = "shard-1";

struct Fixture {
  _system: ActorSystem,
  coordinator: LeaseCoordinator,
  provider: Arc<LeaseProvider>,
}

impl Fixture {
  fn new() -> Self {
    let coordinator = LeaseCoordinator::default();
    let setup = ActorSystemSetup::empty()
      .and(LoggingSettings::defaults().with_log_level(LogLevel::Off))
      .with_setup(setup(&coordinator));
    let system = ActorSystem::with_setup("CoordinationLeaseTest", Arc::new(ChannelBoundary::new()), setup);
    let provider = LeaseProvider::get(&system.downgrade()).expect("the provider");
    Self { _system: system, coordinator, provider }
  }

  fn lease(&self, lease_name: &str, owner: &str) -> Arc<dyn Lease> {
    self.provider.get_lease(lease_name, CONFIG_PATH, owner).expect("the lease")
  }

  fn holder(&self) -> Option<String> {
    self.coordinator.holder(LEASE_NAME)
  }
}

fn acquire(lease: &Arc<dyn Lease>) -> bool {
  block_on(lease.acquire()).expect("the coordinator answers")
}

fn release(lease: &Arc<dyn Lease>) -> bool {
  block_on(lease.release()).expect("the coordinator answers")
}

#[test]
fn the_provider_makes_one_lease_for_each_owner() {
  let fixture = Fixture::new();
  let lease = fixture.lease(LEASE_NAME, "owner-a");

  assert_eq!(lease.settings().lease_name(), LEASE_NAME);
  assert_eq!(lease.settings().owner_name(), "owner-a");
  assert!(Arc::ptr_eq(&lease, &fixture.lease(LEASE_NAME, "owner-a")));
  assert!(!Arc::ptr_eq(&lease, &fixture.lease(LEASE_NAME, "owner-b")));
}

#[test]
fn a_second_owner_gets_the_lease_only_after_its_release() {
  let fixture = Fixture::new();
  let (lease_a, lease_b) = (fixture.lease(LEASE_NAME, "owner-a"), fixture.lease(LEASE_NAME, "owner-b"));
  assert!(!lease_a.check_lease());

  assert!(acquire(&lease_a));
  assert!(lease_a.check_lease());
  assert!(!acquire(&lease_b), "owner-a holds the lease");
  assert!(!lease_b.check_lease());
  assert_eq!(fixture.holder().as_deref(), Some("owner-a"));

  assert!(release(&lease_a));
  assert!(!lease_a.check_lease());
  assert!(acquire(&lease_b));
  assert!(lease_b.check_lease());
  assert!(!lease_a.check_lease());

  assert!(release(&lease_b));
  assert!(!lease_b.check_lease());
  assert_eq!(fixture.holder(), None);
}

#[test]
fn the_holder_can_acquire_again_and_no_other_owner_can_release() {
  let fixture = Fixture::new();
  let (lease_a, lease_b) = (fixture.lease(LEASE_NAME, "owner-a"), fixture.lease(LEASE_NAME, "owner-b"));
  assert!(acquire(&lease_a));
  assert!(acquire(&lease_a));

  assert!(release(&lease_b), "owner-b does not hold the lease");
  assert!(lease_a.check_lease());
}

#[test]
fn leases_with_other_names_do_not_compete() {
  let fixture = Fixture::new();
  let (first, second) = (fixture.lease(LEASE_NAME, "owner-a"), fixture.lease("shard-2", "owner-b"));

  assert!(acquire(&first));
  assert!(acquire(&second));
  assert!(first.check_lease() && second.check_lease());
}

#[test]
fn a_lost_lease_is_reported_once_and_is_free_again() {
  let fixture = Fixture::new();
  let (lease_a, lease_b) = (fixture.lease(LEASE_NAME, "owner-a"), fixture.lease(LEASE_NAME, "owner-b"));
  let (lost, losses) = mpsc::channel();
  // The callback looks at the lease, so it hangs when the coordinator still holds its lock.
  let coordinator = fixture.coordinator.clone();
  let callback = Arc::new(move |reason: Option<LeaseError>| {
    let reason = reason.map(|error| error.to_string());
    lost.send((reason, coordinator.holder(LEASE_NAME))).expect("the test listens");
  });
  let revoke = || fixture.coordinator.revoke(LEASE_NAME, LeaseError::Failed("cut off".to_owned()));

  assert!(block_on(lease_a.acquire_with_callback(callback)).expect("the coordinator answers"));
  assert!(losses.try_recv().is_err(), "the lease is not lost yet");
  assert!(revoke().expect("the coordinator answers"));
  assert_eq!(losses.try_recv(), Ok((Some("cut off".to_owned()), None)));
  assert!(!lease_a.check_lease());

  assert!(!revoke().expect("the coordinator answers"), "nobody holds the lease");
  assert!(losses.try_recv().is_err(), "the loss is reported once");
  assert!(acquire(&lease_b));
}

#[test]
fn a_released_lease_is_not_reported_as_lost() {
  let fixture = Fixture::new();
  let (lease_a, lease_b) = (fixture.lease(LEASE_NAME, "owner-a"), fixture.lease(LEASE_NAME, "owner-b"));
  let (lost, losses) = mpsc::channel();
  let callback = Arc::new(move |_: Option<LeaseError>| lost.send(()).expect("the test listens"));

  assert!(block_on(lease_a.acquire_with_callback(callback)).expect("the coordinator answers"));
  assert!(release(&lease_a));
  assert!(acquire(&lease_b));
  assert!(fixture.coordinator.revoke(LEASE_NAME, LeaseError::Failed("cut off".to_owned())).expect("a holder"));
  assert_eq!(losses.try_recv(), Err(mpsc::TryRecvError::Disconnected), "the release drops the callback");
}

#[test]
fn an_acquire_takes_the_lease_when_its_future_is_dropped_unpolled() {
  let fixture = Fixture::new();
  let lease = fixture.lease(LEASE_NAME, "owner-a");

  drop(lease.acquire());

  assert!(lease.check_lease());
  assert_eq!(fixture.holder().as_deref(), Some("owner-a"));
}

#[test]
fn an_acquire_registers_its_callback_when_its_future_is_dropped_unpolled() {
  let fixture = Fixture::new();
  let lease = fixture.lease(LEASE_NAME, "owner-a");
  let (lost, losses) = mpsc::channel();
  let callback = Arc::new(move |reason: Option<LeaseError>| {
    lost.send(reason.map(|error| error.to_string())).expect("the test listens");
  });

  drop(lease.acquire_with_callback(callback));

  assert!(lease.check_lease());
  assert!(fixture.coordinator.revoke(LEASE_NAME, LeaseError::Failed("cut off".to_owned())).expect("a holder"));
  assert_eq!(losses.try_recv(), Ok(Some("cut off".to_owned())));
}

#[test]
fn a_release_frees_the_lease_when_its_future_is_dropped_unpolled() {
  let fixture = Fixture::new();
  let lease = fixture.lease(LEASE_NAME, "owner-a");
  assert!(acquire(&lease));

  drop(lease.release());

  assert!(!lease.check_lease());
  assert_eq!(fixture.holder(), None);
}

#[test]
fn both_readme_files_list_the_example() {
  let root = Path::new(env!("CARGO_MANIFEST_DIR"));
  for name in ["README.md", "README.ja.md"] {
    let readme = fs::read_to_string(root.join(name)).unwrap_or_else(|err| panic!("failed to read {name}: {err}"));
    let rows = readme.lines().filter(|line| line.contains("| `coordination_lease_lifecycle` |")).count();
    assert_eq!(rows, 1, "{name} must list the example once in its index");
  }
}
