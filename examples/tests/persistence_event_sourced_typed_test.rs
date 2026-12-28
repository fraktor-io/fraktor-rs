// SPDX-License-Identifier: Apache-2.0

//! Integration tests for the typed event-sourced shopping cart example.

use fraktor_actor_kernel::kernel::actor::actor_system::configuration::LoggingSettings;
use fraktor_actor_kernel::kernel::actor::logging::LogLevel;
use fraktor_actor_kernel::kernel::actor::setup::ActorSystemSetup;
use fraktor_actor_typed_kernel::actor_ref::ActorRef;
use fraktor_examples::persistence_event_sourced_typed::{
  shopping_cart, Cart, CartCommand, CartEvent, CartNotice, CartReply, SNAPSHOT_EVERY,
};
use fraktor_persistence_testkit::kit::{PersistenceTestKit, PersistenceTestKitPlugin};
use fraktor_testkit_typed::{actor_test_kit::ActorTestKit, test_probe::TestProbe};

const CART_ID: &str = "cart-test";

struct Fixture {
  kit: ActorTestKit,
  journal: PersistenceTestKit,
  replies: TestProbe<CartReply>,
  notices: TestProbe<CartNotice>,
}

impl Fixture {
  fn new() -> Self {
    let setup = ActorSystemSetup::empty()
      .and(LoggingSettings::defaults().with_log_level(LogLevel::Off))
      .with_setup(PersistenceTestKitPlugin::persistence_setup());
    let kit = ActorTestKit::with_setup("EventSourcedCart", setup);
    let journal = PersistenceTestKit::new(kit.system().classic()).expect("the journal of the test kit");
    let (replies, notices) = (kit.create_test_probe(), kit.create_test_probe());
    Self { kit, journal, replies, notices }
  }

  /// Starts the cart, and expects it to recover what `events` lead to.
  fn start(&self, events: &[CartEvent]) -> ActorRef<CartCommand> {
    let cart = self.kit.spawn(shopping_cart(CART_ID, self.notices.actor_ref().clone()));
    self.notices.expect_message(CartNotice::Recovered(cart_after(events)));
    cart
  }

  fn add(&self, cart: &ActorRef<CartCommand>, item: &str, quantity: u32) -> CartReply {
    cart.tell(CartCommand::AddItem { item: item.into(), quantity, reply_to: self.replies.actor_ref().clone() });
    self.replies.receive_message()
  }

  fn stop(&self, cart: &ActorRef<CartCommand>) {
    cart.tell(CartCommand::Stop);
    self.replies.expect_terminated(cart);
  }

  fn stored_events(&self) -> usize {
    self.journal.persisted_in_storage(CART_ID).len()
  }
}

fn added(item: &str, quantity: u32) -> CartEvent {
  CartEvent::ItemAdded { item: item.into(), quantity }
}

fn cart_after(events: &[CartEvent]) -> Cart {
  events.iter().fold(Cart::default(), Cart::apply)
}

/// Stores one event more than a snapshot covers, waits for the snapshot, and stops the cart.
fn store_past_a_snapshot(fixture: &Fixture) -> Vec<CartEvent> {
  let cart = fixture.start(&[]);
  let mut events = Vec::new();
  for (item, quantity) in [("apple", 2), ("bread", 1), ("apple", 3), ("milk", 1)] {
    events.push(added(item, quantity));
    assert_eq!(fixture.add(&cart, item, quantity), CartReply::Accepted(cart_after(&events)));
  }
  fixture.notices.expect_message(CartNotice::SnapshotSaved { sequence_nr: SNAPSHOT_EVERY });
  fixture.stop(&cart);
  events
}

#[test]
fn a_new_cart_actor_recovers_the_stored_cart() {
  let fixture = Fixture::new();
  let events = store_past_a_snapshot(&fixture);
  let cart = fixture.start(&events);
  cart.tell(CartCommand::Get { reply_to: fixture.replies.actor_ref().clone() });
  fixture.replies.expect_message(CartReply::Accepted(cart_after(&events)));
}

/// Without the journal, only the snapshot can bring back a cart, and the event after it is missing.
#[test]
fn the_recovery_starts_from_the_snapshot() {
  let mut fixture = Fixture::new();
  let events = store_past_a_snapshot(&fixture);
  fixture.journal.clear_by_persistence_id_preserving_seq_numbers(CART_ID);
  fixture.start(&events[..3]);
}

#[test]
fn a_rejected_command_stores_no_event() {
  let fixture = Fixture::new();
  let cart = fixture.start(&[]);
  let reply_to = || fixture.replies.actor_ref().clone();
  cart.tell(CartCommand::CheckOut { reply_to: reply_to() });
  fixture.replies.expect_message(CartReply::Rejected("the cart is empty".into()));
  assert_eq!(fixture.add(&cart, "apple", 0), CartReply::Rejected("the quantity must be positive".into()));
  cart.tell(CartCommand::RemoveItem { item: "milk".into(), reply_to: reply_to() });
  fixture.replies.expect_message(CartReply::Rejected("no milk in the cart".into()));
  assert_eq!(fixture.stored_events(), 0);

  let events = [added("apple", 1), CartEvent::CheckedOut];
  assert_eq!(fixture.add(&cart, "apple", 1), CartReply::Accepted(cart_after(&events[..1])));
  cart.tell(CartCommand::CheckOut { reply_to: reply_to() });
  fixture.replies.expect_message(CartReply::Accepted(cart_after(&events)));
  assert_eq!(fixture.add(&cart, "milk", 1), CartReply::Rejected("the cart is checked out".into()));
  assert_eq!(fixture.stored_events(), 2);
}
