// SPDX-License-Identifier: Apache-2.0

//! Typed event-sourced shopping cart that recovers from a snapshot and the events after it.
//!
//! Teaches:
//! - Splitting an aggregate into a command handler that returns an `Effect` and an event handler that
//!   returns the next state (`EventSourcedBehavior::new`)
//! - Replying only after the journal has stored the event (`Effect::persist` with `then_reply`), and
//!   rejecting a command without storing anything (`Effect::reply`)
//! - Taking a snapshot every 3 events (`EventSourcedBehavior::snapshot_when`) and observing
//!   `SnapshotCompleted` and `RecoveryCompleted` with `receive_signal`
//! - Recovering the cart in a new actor with the same persistence ID
//!
//! The cart lives in `fraktor_examples::persistence_event_sourced_typed`, so this example and its tests run the same code.
//! The journal and the snapshot store are the in-memory plugins of `fraktor-persistence-testkit`. They keep their
//! contents for the lifetime of the actor system.
//!
//! Pekko v2.0.0:
//! - `persistence-typed/src/test/scala/docs/org/apache/pekko/persistence/typed/BasicPersistentBehaviorCompileOnly.scala`
//!   (`#behavior`, `#recovery`, `#snapshottingPredicate`)
//!
//! Run:
//! `cargo run -p fraktor-examples --example persistence_event_sourced_typed`

use std::io::{self, Write};

use fraktor_actor_kernel::kernel::actor::actor_system::configuration::LoggingSettings;
use fraktor_actor_kernel::kernel::actor::logging::LogLevel;
use fraktor_actor_kernel::kernel::actor::setup::ActorSystemSetup;
use fraktor_actor_typed_kernel::actor_ref::ActorRef;
use fraktor_examples::{
  persistence_event_sourced_typed::{shopping_cart, CartCommand, CartNotice, CartReply},
  run_example,
};
use fraktor_persistence_testkit::kit::PersistenceTestKitPlugin;
use fraktor_testkit_typed::{actor_test_kit::ActorTestKit, test_probe::TestProbe};

const CART_ID: &str = "cart-1";

struct Shop<'a> {
  kit: ActorTestKit,
  replies: TestProbe<CartReply>,
  notices: TestProbe<CartNotice>,
  out: &'a mut dyn Write,
}

impl Shop<'_> {
  fn open_cart(&mut self) -> io::Result<ActorRef<CartCommand>> {
    let cart = self.kit.spawn(shopping_cart(CART_ID, self.notices.actor_ref().clone()));
    self.print_notice()?;
    Ok(cart)
  }

  fn print_notice(&mut self) -> io::Result<()> {
    match self.notices.receive_message() {
      | CartNotice::Recovered(cart) => writeln!(self.out, "recovered: {cart}"),
      | CartNotice::SnapshotSaved { sequence_nr } => writeln!(self.out, "snapshot saved at event {sequence_nr}"),
    }
  }

  fn print_reply(&mut self, action: &str) -> io::Result<()> {
    match self.replies.receive_message() {
      | CartReply::Accepted(cart) => writeln!(self.out, "{action}: {cart}"),
      | CartReply::Rejected(reason) => writeln!(self.out, "{action}: rejected, {reason}"),
    }
  }

  fn add(&mut self, cart: &ActorRef<CartCommand>, item: &str, quantity: u32) -> io::Result<()> {
    cart.tell(CartCommand::AddItem { item: item.into(), quantity, reply_to: self.replies.actor_ref().clone() });
    self.print_reply(&format!("add {item} x{quantity}"))
  }

  fn remove(&mut self, cart: &ActorRef<CartCommand>, item: &str) -> io::Result<()> {
    cart.tell(CartCommand::RemoveItem { item: item.into(), reply_to: self.replies.actor_ref().clone() });
    self.print_reply(&format!("remove {item}"))
  }

  fn check_out(&mut self, cart: &ActorRef<CartCommand>) -> io::Result<()> {
    cart.tell(CartCommand::CheckOut { reply_to: self.replies.actor_ref().clone() });
    self.print_reply("check out")
  }

  fn stop(&mut self, cart: &ActorRef<CartCommand>) -> io::Result<()> {
    cart.tell(CartCommand::Stop);
    self.replies.expect_terminated(cart);
    writeln!(self.out, "stopped")
  }
}

fn run(out: &mut dyn Write) -> io::Result<()> {
  let setup = ActorSystemSetup::empty()
    .and(LoggingSettings::defaults().with_log_level(LogLevel::Off))
    .with_setup(PersistenceTestKitPlugin::persistence_setup());
  let kit = ActorTestKit::with_setup("persistence-event-sourced-typed", setup);
  let (replies, notices) = (kit.create_test_probe(), kit.create_test_probe());
  let mut shop = Shop { kit, replies, notices, out };

  let cart = shop.open_cart()?;
  shop.add(&cart, "apple", 2)?;
  shop.add(&cart, "bread", 1)?;
  shop.remove(&cart, "milk")?;
  shop.add(&cart, "apple", 3)?;
  shop.print_notice()?;
  shop.remove(&cart, "bread")?;
  shop.stop(&cart)?;

  let cart = shop.open_cart()?;
  shop.check_out(&cart)?;
  shop.add(&cart, "milk", 1)?;
  shop.stop(&cart)?;

  let cart = shop.open_cart()?;
  shop.stop(&cart)?;
  shop.kit.shutdown_test_kit();
  Ok(())
}

fn main() -> io::Result<()> {
  run_example(run)
}
