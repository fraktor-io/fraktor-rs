// SPDX-License-Identifier: Apache-2.0

//! Typed durable state entity that stores its latest state under a growing revision.
//!
//! Teaches:
//! - Storing the whole state in place of the previous one (`DurableStateBehavior` with `Effect::persist`)
//! - Replying with the revision once the store has confirmed the write (`then_reply`)
//! - Deleting the state with `Effect::delete`, which itself takes a revision
//! - Recovering the state, or the empty one after a deletion, in a new actor with the same persistence ID
//!
//! The entity lives in `fraktor_examples::persistence_durable_state_typed`, so this example and its tests run the same
//! code. The store is the in-memory one of `fraktor-persistence-testkit`. The setup of the actor system registers it
//! under a plugin ID, and the entity names that ID (`withDurableStateStorePluginId`).
//!
//! Pekko v2.0.0:
//! - `persistence-typed/src/test/scala/docs/org/apache/pekko/persistence/typed/DurableStatePersistentBehaviorCompileOnly.scala`
//!   (`#behavior`, `#command-handler`)
//!
//! Run:
//! `cargo run -p fraktor-examples --example persistence_durable_state_typed`

use std::io::{self, Write};

use fraktor_actor_kernel::kernel::actor::actor_system::configuration::LoggingSettings;
use fraktor_actor_kernel::kernel::actor::logging::LogLevel;
use fraktor_actor_kernel::kernel::actor::setup::ActorSystemSetup;
use fraktor_actor_typed_kernel::actor_ref::ActorRef;
use fraktor_examples::{
  persistence_durable_state_typed::{stock_entry, StockCommand, StockReport},
  run_example,
};
use fraktor_persistence_port::PersistencePluginId;
use fraktor_persistence_testkit::{kit::DurableStateTestKitPlugin, memory::InMemoryDurableStateStore};
use fraktor_testkit_typed::{actor_test_kit::ActorTestKit, test_probe::TestProbe};

const STOCK_ID: &str = "stock-1";

/// The ID under which the actor system finds the store.
fn store_id() -> PersistencePluginId {
  PersistencePluginId::new(DurableStateTestKitPlugin::PLUGIN_ID).expect("a valid plugin ID")
}

struct Warehouse<'a> {
  kit: ActorTestKit,
  reports: TestProbe<StockReport>,
  out: &'a mut dyn Write,
}

impl Warehouse<'_> {
  fn start(&mut self) -> io::Result<ActorRef<StockCommand>> {
    let recoveries = self.reports.actor_ref().clone();
    let entry = self.kit.spawn(stock_entry(STOCK_ID, store_id(), recoveries));
    self.print_report("recovered")?;
    Ok(entry)
  }

  fn print_report(&mut self, action: &str) -> io::Result<()> {
    let StockReport { stock, revision } = self.reports.receive_message();
    writeln!(self.out, "{action}: revision {revision}, {stock}")
  }

  fn put(&mut self, entry: &ActorRef<StockCommand>, shelf: &str, quantity: u32) -> io::Result<()> {
    entry.tell(StockCommand::Put { shelf: shelf.into(), quantity, reply_to: self.reports.actor_ref().clone() });
    self.print_report(&format!("put {quantity} on shelf {shelf}"))
  }

  fn receive(&mut self, entry: &ActorRef<StockCommand>, quantity: u32) -> io::Result<()> {
    entry.tell(StockCommand::Receive { quantity, reply_to: self.reports.actor_ref().clone() });
    self.print_report(&format!("receive {quantity}"))
  }

  fn delete(&mut self, entry: &ActorRef<StockCommand>) -> io::Result<()> {
    entry.tell(StockCommand::Delete { reply_to: self.reports.actor_ref().clone() });
    self.print_report("delete")
  }

  fn stop(&mut self, entry: &ActorRef<StockCommand>) -> io::Result<()> {
    entry.tell(StockCommand::Stop);
    self.reports.expect_terminated(entry);
    writeln!(self.out, "stopped")
  }
}

fn run(out: &mut dyn Write) -> io::Result<()> {
  let store = InMemoryDurableStateStore::new();
  let setup = ActorSystemSetup::empty()
    .and(LoggingSettings::defaults().with_log_level(LogLevel::Off))
    .and(DurableStateTestKitPlugin::persistence_setup(&store));
  let kit = ActorTestKit::with_setup("persistence-durable-state-typed", setup);
  let reports = kit.create_test_probe();
  let mut warehouse = Warehouse { kit, reports, out };

  let entry = warehouse.start()?;
  warehouse.put(&entry, "A1", 10)?;
  warehouse.receive(&entry, 5)?;
  warehouse.stop(&entry)?;

  let entry = warehouse.start()?;
  warehouse.delete(&entry)?;
  warehouse.stop(&entry)?;

  let entry = warehouse.start()?;
  warehouse.put(&entry, "B2", 7)?;
  warehouse.stop(&entry)?;

  let entry = warehouse.start()?;
  warehouse.stop(&entry)?;
  warehouse.kit.shutdown_test_kit();
  Ok(())
}

fn main() -> io::Result<()> {
  run_example(run)
}
