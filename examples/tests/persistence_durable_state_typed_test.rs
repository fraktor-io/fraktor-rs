// SPDX-License-Identifier: Apache-2.0

//! Integration tests for the typed durable state stock example.

use fraktor_actor_kernel::kernel::actor::actor_system::configuration::LoggingSettings;
use fraktor_actor_kernel::kernel::actor::logging::LogLevel;
use fraktor_actor_kernel::kernel::actor::setup::ActorSystemSetup;
use fraktor_actor_typed_kernel::actor_ref::ActorRef;
use fraktor_examples::persistence_durable_state_typed::{stock_entry, Stock, StockCommand, StockReport};
use fraktor_persistence_port::{durable_state::DurableStateError, PersistencePluginId};
use fraktor_persistence_testkit::{
  fault::DurableStateFault, kit::DurableStateTestKitPlugin, memory::InMemoryDurableStateStore,
};
use fraktor_testkit_typed::{actor_test_kit::ActorTestKit, test_probe::TestProbe};

const STOCK_ID: &str = "stock-test";

/// The ID under which the actor system finds the store.
fn store_id() -> PersistencePluginId {
  PersistencePluginId::new(DurableStateTestKitPlugin::PLUGIN_ID).expect("a valid plugin ID")
}

struct Fixture {
  kit: ActorTestKit,
  store: InMemoryDurableStateStore,
  reports: TestProbe<StockReport>,
}

impl Fixture {
  fn new() -> Self {
    let store = InMemoryDurableStateStore::new();
    let setup = ActorSystemSetup::empty()
      .and(LoggingSettings::defaults().with_log_level(LogLevel::Off))
      .and(DurableStateTestKitPlugin::persistence_setup(&store));
    let kit = ActorTestKit::with_setup("DurableStock", setup);
    let reports = kit.create_test_probe();
    Self { kit, store, reports }
  }

  /// Starts the entry, and expects it to recover `expected`.
  fn start(&self, expected: StockReport) -> ActorRef<StockCommand> {
    let entry = self.kit.spawn(stock_entry(STOCK_ID, store_id(), self.reports.actor_ref().clone()));
    self.reports.expect_message(expected);
    entry
  }

  fn put(&self, entry: &ActorRef<StockCommand>, shelf: &str, quantity: u32) {
    entry.tell(StockCommand::Put { shelf: shelf.into(), quantity, reply_to: self.reports.actor_ref().clone() });
  }

  fn stop(&self, entry: &ActorRef<StockCommand>) {
    entry.tell(StockCommand::Stop);
    self.reports.expect_terminated(entry);
  }
}

fn at(revision: u64, shelf: &str, quantity: u32) -> StockReport {
  StockReport { stock: Stock { shelf: shelf.into(), quantity }, revision }
}

fn empty_at(revision: u64) -> StockReport {
  StockReport { stock: Stock::default(), revision }
}

#[test]
fn a_new_entry_recovers_the_latest_state_and_its_revision() {
  let fixture = Fixture::new();
  let entry = fixture.start(empty_at(0));
  fixture.put(&entry, "A1", 10);
  fixture.reports.expect_message(at(1, "A1", 10));
  entry.tell(StockCommand::Receive { quantity: 5, reply_to: fixture.reports.actor_ref().clone() });
  fixture.reports.expect_message(at(2, "A1", 15));
  entry.tell(StockCommand::Get { reply_to: fixture.reports.actor_ref().clone() });
  fixture.reports.expect_message(at(2, "A1", 15));
  assert_eq!(fixture.store.stored_revision(STOCK_ID), 2);
  fixture.stop(&entry);
  fixture.start(at(2, "A1", 15));
}

#[test]
fn a_deletion_takes_a_revision_that_survives_the_restart() {
  let fixture = Fixture::new();
  let entry = fixture.start(empty_at(0));
  fixture.put(&entry, "A1", 10);
  fixture.reports.expect_message(at(1, "A1", 10));
  entry.tell(StockCommand::Delete { reply_to: fixture.reports.actor_ref().clone() });
  fixture.reports.expect_message(empty_at(2));
  fixture.stop(&entry);

  let entry = fixture.start(empty_at(2));
  fixture.put(&entry, "B2", 7);
  fixture.reports.expect_message(at(3, "B2", 7));
}

/// The reply waits for the store: a write that fails stops the entry without one.
#[test]
fn a_failed_write_gives_no_reply_and_keeps_the_stored_state() {
  let fixture = Fixture::new();
  let entry = fixture.start(empty_at(0));
  fixture.put(&entry, "A1", 10);
  fixture.reports.expect_message(at(1, "A1", 10));
  fixture.store.inject_fault(DurableStateFault::UpsertFail(DurableStateError::IoFailure("disk".into())));
  fixture.put(&entry, "B2", 7);
  fixture.reports.expect_terminated(&entry);
  fixture.start(at(1, "A1", 10));
}
