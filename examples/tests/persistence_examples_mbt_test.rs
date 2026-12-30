// SPDX-License-Identifier: Apache-2.0

//! Replays two models of `crates/persistence-typed/kernel/specs/impl/` on the actors of the examples:
//! `persistence_cart_example_impl.qnt` on the cart of `persistence_event_sourced_typed`, and
//! `persistence_stock_example_impl.qnt` on the stock entry of `persistence_durable_state_typed`.

mod support {
  mod replay_log;
  pub(super) use replay_log::{differences_after, Compared, Differences, Fields, SharedLog};
}

use std::{collections::BTreeSet, fmt, io, path::Path, result::Result as StdResult, thread};

use fraktor_actor_kernel::kernel::actor::{
  actor_system::configuration::LoggingSettings, logging::LogLevel, setup::ActorSystemSetup,
};
use fraktor_actor_typed_kernel::actor_ref::ActorRef;
use fraktor_examples::{
  persistence_durable_state_typed::{stock_entry, StockCommand, StockReport},
  persistence_event_sourced_typed::{shopping_cart, Cart, CartCommand, CartNotice, CartReply},
};
use fraktor_persistence_port::{durable_state::DurableStateError, PersistencePluginId};
use fraktor_persistence_testkit::{
  fault::DurableStateFault,
  kit::{DurableStateTestKitPlugin, PersistenceTestKit, PersistenceTestKitPlugin, SnapshotTestKit},
  memory::InMemoryDurableStateStore,
};
use fraktor_testkit_itf::replay::{ItfRunner, ReplayConfig, ReplayDriver, ReplayMode, StepView};
use fraktor_testkit_typed::{actor_test_kit::ActorTestKit, test_probe::TestProbe};
use quint_connect::{
  runner::{run_test, Config, RunConfig},
  Config as DriverConfig, Driver, Result, State, Step,
};
use serde::{Deserialize, Deserializer};

use support::{differences_after, Compared, Differences, Fields, SharedLog};

const CART_ID: &str = "cart-replay";
const STOCK_ID: &str = "stock-replay";

/// Number of walks, and the most steps of each.
const WALKS: (usize, usize) = (100, 16);
const MUTANT_WALKS: (usize, usize) = (40, 6);

fn tag<'de, D: Deserializer<'de>>(deserializer: D) -> StdResult<String, D::Error> {
  #[derive(Deserialize)]
  struct Tag {
    tag: String,
  }
  Tag::deserialize(deserializer).map(|value| value.tag)
}

/// The two items of the model, and whether the cart is closed.
#[derive(Debug, Default, PartialEq, Deserialize)]
struct CartView {
  apples: u32,
  bread: u32,
  closed: bool,
}

impl CartView {
  /// Reads the stored form of a cart, which holds no item that the walk has not named.
  fn from_json(json: &str) -> Result<Self> {
    #[derive(Deserialize)]
    #[serde(deny_unknown_fields)]
    struct Items {
      #[serde(default)]
      apples: u32,
      #[serde(default)]
      bread: u32,
    }
    #[derive(Deserialize)]
    struct Stored {
      items: Items,
      checked_out: bool,
    }
    let Stored { items, checked_out } = serde_json::from_str(json)?;
    Ok(Self { apples: items.apples, bread: items.bread, closed: checked_out })
  }

  fn of(cart: &Cart) -> Result<Self> {
    Self::from_json(&serde_json::to_string(cart)?)
  }
}

#[derive(Debug, Deserialize)]
struct Seen {
  #[serde(deserialize_with = "tag")]
  answer: String,
}

/// The cart, what is stored for it, and how the last step ended.
#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct CartEntity {
  cart: CartView,
  events: usize,
  snapshot_at: u64,
  snapshot: CartView,
  seen: Seen,
}

impl Fields for CartEntity {
  fn fields(&self) -> Vec<(&'static str, String)> {
    vec![
      ("apples", self.cart.apples.to_string()),
      ("bread", self.cart.bread.to_string()),
      ("closed", self.cart.closed.to_string()),
      ("events", self.events.to_string()),
      ("snapshot", self.snapshot_at.to_string()),
      ("snapshot apples", self.snapshot.apples.to_string()),
      ("snapshot bread", self.snapshot.bread.to_string()),
      ("snapshot closed", self.snapshot.closed.to_string()),
      ("answer", self.seen.answer.clone()),
    ]
  }
}

#[derive(Debug, Deserialize)]
struct StockView {
  #[serde(deserialize_with = "tag")]
  shelf: String,
  quantity: u32,
  revision: u64,
}

/// The stock entry, and how the last step ended.
#[derive(Debug, Deserialize)]
struct StockEntity {
  stock: StockView,
  seen: Seen,
}

impl Fields for StockEntity {
  fn fields(&self) -> Vec<(&'static str, String)> {
    vec![
      ("shelf", self.stock.shelf.clone()),
      ("quantity", self.stock.quantity.to_string()),
      ("revision", self.stock.revision.to_string()),
      ("answer", self.seen.answer.clone()),
    ]
  }
}

/// The reason in a reply, as the contract of the model names it.
fn reason(reply: &str) -> &'static str {
  match reply {
    | "the cart is checked out" => "CartClosed",
    | "the quantity must be positive" => "ZeroQuantity",
    | "no apples in the cart" | "no bread in the cart" => "ItemMissing",
    | "the cart is empty" => "CartEmpty",
    | _ => "UnknownReason",
  }
}

/// One of the examples, with everything that a walk needs.
trait Scene: Sized {
  /// Name of the model.
  const MODEL: &'static str;
  type Entity: fmt::Debug + Fields + for<'de> Deserialize<'de>;

  fn new() -> Result<Self>;
  /// A mutant changes what the walk expects. The example gets the command of the rule that it breaks.
  fn act(&mut self, action: &str, step: &dyn StepView) -> Result;
  fn entity(&self) -> Result<Self::Entity>;
  fn end(self);
}

fn unknown(action: &str) -> Result {
  Err(io::Error::other(format!("the driver does not know the action `{action}`")).into())
}

fn quiet() -> ActorSystemSetup {
  ActorSystemSetup::empty().and(LoggingSettings::defaults().with_log_level(LogLevel::Off))
}

struct CartScene {
  kit: ActorTestKit,
  journal: PersistenceTestKit,
  snapshots: SnapshotTestKit,
  replies: TestProbe<CartReply>,
  notices: TestProbe<CartNotice>,
  cart: ActorRef<CartCommand>,
  answer: &'static str,
}

impl CartScene {
  fn send_add(&self, item: &str, quantity: u32) {
    self.cart.tell(CartCommand::AddItem { item: item.into(), quantity, reply_to: self.replies.actor_ref().clone() });
  }

  fn add(&mut self, item: &str, quantity: u32) {
    self.send_add(item, quantity);
    self.take_reply();
  }

  fn remove(&mut self, item: &str) {
    self.cart.tell(CartCommand::RemoveItem { item: item.into(), reply_to: self.replies.actor_ref().clone() });
    self.take_reply();
  }

  fn take_reply(&mut self) {
    self.answer = match self.replies.receive_message() {
      | CartReply::Accepted(_) => "Accepted",
      | CartReply::Rejected(reply) => reason(&reply),
    };
  }

  /// Waits for the end of the cart, and starts a new one that has to tell what it recovers.
  fn recover_cart(&mut self) -> Result {
    self.replies.expect_terminated(&self.cart);
    self.cart = self.kit.spawn(shopping_cart(CART_ID, self.notices.actor_ref().clone()));
    let recovered = loop {
      // The notices of the snapshots that the old actor has saved come first.
      if let CartNotice::Recovered(cart) = self.notices.receive_message() {
        break cart;
      }
    };
    self.answer = "Recovered";
    if recovered != self.read_cart()? {
      return Err(io::Error::other("the cart answers with another state than it has recovered").into());
    }
    Ok(())
  }

  fn read_cart(&self) -> Result<Cart> {
    self.cart.tell(CartCommand::Get { reply_to: self.replies.actor_ref().clone() });
    match self.replies.receive_message() {
      | CartReply::Accepted(cart) => Ok(cart),
      | CartReply::Rejected(reply) => Err(io::Error::other(format!("the cart rejects `Get`: {reply}")).into()),
    }
  }

  /// The last stored snapshot. The cart answers `Get` only after it has saved a snapshot that is due.
  fn last_snapshot(&self) -> Result<(u64, CartView)> {
    let Some((meta, payload)) = self.snapshots.persisted_in_storage(CART_ID).pop() else {
      return Ok((0, CartView::default()));
    };
    let json = payload.downcast_ref::<String>().ok_or_else(|| io::Error::other("the snapshot is not JSON text"))?;
    Ok((meta.sequence_nr, CartView::from_json(json)?))
  }
}

impl Scene for CartScene {
  type Entity = CartEntity;

  const MODEL: &'static str = "persistence_cart_example_impl";

  fn new() -> Result<Self> {
    let setup = quiet().with_setup(PersistenceTestKitPlugin::persistence_setup());
    let kit = ActorTestKit::with_setup("PersistenceCartReplay", setup);
    let journal = PersistenceTestKit::new(kit.system().classic()).map_err(io::Error::other)?;
    let snapshots = SnapshotTestKit::new(kit.system().classic()).map_err(io::Error::other)?;
    let (replies, notices) = (kit.create_test_probe(), kit.create_test_probe());
    let cart = kit.spawn(shopping_cart(CART_ID, notices.actor_ref().clone()));
    notices.expect_message(CartNotice::Recovered(Cart::default()));
    Ok(Self { kit, journal, snapshots, replies, notices, cart, answer: "NotAsked" })
  }

  fn act(&mut self, action: &str, step: &dyn StepView) -> Result {
    match action {
      | "addItem" => self.add(&picked_tag(step, "article")?.to_lowercase(), pick(step, "quantity")?),
      | "addTwoApples"
      | "mutantAddsToClosed"
      | "mutantReplacesQuantity"
      | "mutantWrapsQuantity"
      | "mutantSkipsSnapshot" => self.add("apples", 2),
      | "mutantAcceptsZero" => self.add("apples", 0),
      | "removeItem" => self.remove(&picked_tag(step, "article")?.to_lowercase()),
      | "mutantRemovesMissing" => self.remove("bread"),
      | "checkOut" | "mutantChecksOutEmpty" => {
        self.cart.tell(CartCommand::CheckOut { reply_to: self.replies.actor_ref().clone() });
        self.take_reply();
      },
      | "restartCart" | "mutantForgetsEvents" => {
        self.cart.tell(CartCommand::Stop);
        return self.recover_cart();
      },
      | "crashCart" | "mutantKeepsFailedEvent" => {
        self.journal.fail_next_persisted_for(CART_ID);
        self.send_add("apples", 2);
        return self.recover_cart();
      },
      | other => return unknown(other),
    }
    Ok(())
  }

  fn entity(&self) -> Result<CartEntity> {
    let cart = CartView::of(&self.read_cart()?)?;
    let (snapshot_at, snapshot) = self.last_snapshot()?;
    let events = self.journal.persisted_in_storage(CART_ID).len();
    Ok(CartEntity { cart, events, snapshot_at, snapshot, seen: Seen { answer: self.answer.to_owned() } })
  }

  fn end(mut self) {
    self.kit.shutdown_test_kit();
  }
}

/// The ID under which the actor system finds the store.
fn store_id() -> PersistencePluginId {
  PersistencePluginId::new(DurableStateTestKitPlugin::PLUGIN_ID).expect("a valid plugin ID")
}

struct StockScene {
  kit: ActorTestKit,
  store: InMemoryDurableStateStore,
  reports: TestProbe<StockReport>,
  stock: ActorRef<StockCommand>,
  answer: &'static str,
}

impl StockScene {
  fn send_put(&self, shelf: &str, quantity: u32) {
    let reply_to = self.reports.actor_ref().clone();
    self.stock.tell(StockCommand::Put { shelf: shelf.into(), quantity, reply_to });
  }

  fn put(&mut self, shelf: &str, quantity: u32) {
    self.send_put(shelf, quantity);
    self.take_report();
  }

  fn receive(&mut self, quantity: u32) {
    self.stock.tell(StockCommand::Receive { quantity, reply_to: self.reports.actor_ref().clone() });
    self.take_report();
  }

  fn take_report(&mut self) {
    self.reports.receive_message();
    self.answer = "Stored";
  }

  /// Waits for the end of the stock entry, and starts a new one that has to tell what it recovers.
  fn recover_stock(&mut self) -> Result {
    self.reports.expect_terminated(&self.stock);
    self.stock = self.kit.spawn(stock_entry(STOCK_ID, store_id(), self.reports.actor_ref().clone()));
    let recovered = self.reports.receive_message();
    self.answer = "Recovered";
    if recovered != self.read_stock() {
      return Err(io::Error::other("the entry answers with another state than it has recovered").into());
    }
    Ok(())
  }

  fn read_stock(&self) -> StockReport {
    self.stock.tell(StockCommand::Get { reply_to: self.reports.actor_ref().clone() });
    self.reports.receive_message()
  }
}

impl Scene for StockScene {
  type Entity = StockEntity;

  const MODEL: &'static str = "persistence_stock_example_impl";

  fn new() -> Result<Self> {
    let store = InMemoryDurableStateStore::new();
    let setup = quiet().and(DurableStateTestKitPlugin::persistence_setup(&store));
    let kit = ActorTestKit::with_setup("PersistenceStockReplay", setup);
    let reports = kit.create_test_probe();
    let stock = kit.spawn(stock_entry(STOCK_ID, store_id(), reports.actor_ref().clone()));
    reports.receive_message();
    Ok(Self { kit, store, reports, stock, answer: "NotAsked" })
  }

  fn act(&mut self, action: &str, step: &dyn StepView) -> Result {
    match action {
      | "putStock" => self.put(picked_tag(step, "shelf")?.trim_start_matches("Shelf"), pick(step, "quantity")?),
      | "putTwoOnShelfA" => self.put("A", 2),
      | "receiveStock" => self.receive(pick(step, "quantity")?),
      | "mutantReceiveReplaces" => self.receive(2),
      | "deleteStock" | "mutantDeleteKeepsRevision" | "mutantDeleteKeepsStock" => {
        self.stock.tell(StockCommand::Delete { reply_to: self.reports.actor_ref().clone() });
        self.take_report();
      },
      | "restartStock" | "mutantRestartsRevision" => {
        self.stock.tell(StockCommand::Stop);
        return self.recover_stock();
      },
      | "crashStock" | "mutantKeepsFailedStock" => {
        self.store.inject_fault(DurableStateFault::UpsertFail(DurableStateError::IoFailure("disk".into())));
        self.send_put("B", 2);
        return self.recover_stock();
      },
      | other => return unknown(other),
    }
    Ok(())
  }

  fn entity(&self) -> Result<StockEntity> {
    let StockReport { stock, revision } = self.read_stock();
    if self.store.stored_revision(STOCK_ID) != revision {
      return Err(io::Error::other(format!("the store does not have the reported revision {revision}")).into());
    }
    let shelf = if stock.shelf.is_empty() { "NoShelf".to_owned() } else { format!("Shelf{}", stock.shelf) };
    let stock = StockView { shelf, quantity: stock.quantity, revision };
    Ok(StockEntity { stock, seen: Seen { answer: self.answer.to_owned() } })
  }

  fn end(mut self) {
    self.kit.shutdown_test_kit();
  }
}

fn pick<T: for<'de> Deserialize<'de>>(step: &dyn StepView, name: &str) -> Result<T> {
  let value = step.nondet_pick(name).ok_or_else(|| io::Error::other(format!("the step picks no `{name}`")))?;
  Ok(T::deserialize(value.clone())?)
}

fn picked_tag(step: &dyn StepView, name: &str) -> Result<String> {
  #[derive(Deserialize)]
  struct Tag {
    tag: String,
  }
  pick(step, name).map(|Tag { tag }| tag)
}

struct ExampleDriver<S: Scene> {
  scene: Option<S>,
  log: SharedLog,
}

impl<S: Scene> ExampleDriver<S> {
  fn scene(&self) -> Result<&S> {
    Ok(self.scene.as_ref().ok_or_else(|| io::Error::other("a walk starts with `init`"))?)
  }

  fn end_walk(&mut self) {
    if let Some(scene) = self.scene.take() {
      scene.end();
    }
  }
}

impl<S: Scene> Drop for ExampleDriver<S> {
  fn drop(&mut self) {
    if !thread::panicking() {
      self.end_walk();
    }
  }
}

impl<S: Scene> ReplayDriver for ExampleDriver<S> {
  type State = Compared<S::Entity>;

  fn config() -> ReplayConfig {
    ReplayConfig::from(<Self as Driver>::config())
  }

  fn step(&mut self, step: &dyn StepView) -> Result {
    let action = step.action_taken();
    if !self.log.begin(action) {
      return Ok(());
    }
    if action == "init" {
      self.end_walk();
      self.scene = Some(S::new()?);
      return Ok(());
    }
    self.scene.as_mut().ok_or_else(|| io::Error::other("a walk starts with `init`"))?.act(action, step)
  }

  fn observe_state(&self) -> Result<Self::State> {
    Ok(Compared::observed(self.scene()?.entity()?, &self.log))
  }
}

impl<S: Scene> Driver for ExampleDriver<S> {
  type State = Compared<S::Entity>;

  fn config() -> DriverConfig {
    DriverConfig { state: &["state"], nondet: &[] }
  }

  fn step(&mut self, step: &Step) -> Result {
    ReplayDriver::step(self, step)
  }
}

impl<S: Scene> State<ExampleDriver<S>> for Compared<S::Entity> {
  fn from_driver(driver: &ExampleDriver<S>) -> Result<Self> {
    driver.observe_state()
  }
}

/// Plays `walks` of `step` in the model of `S`. Returns the actions they took and where they left the model.
fn replay<S: Scene>(step: &str, walks: (usize, usize)) -> (BTreeSet<String>, Differences) {
  let driver = ExampleDriver::<S> { scene: None, log: SharedLog::default() };
  let log = driver.log.clone();
  let played = match ReplayMode::from_env().expect("valid FRAKTOR_MBT_MODE") {
    | ReplayMode::Cache => {
      let entry = format!("{}/{step}", S::MODEL);
      ItfRunner::replay_entry(Path::new(env!("CARGO_MANIFEST_DIR")), &entry, driver)
    },
    | ReplayMode::Live => {
      let config = Config {
        test_name: format!("{} {step}", S::MODEL),
        gen_config: RunConfig {
          spec: format!("../crates/persistence-typed/kernel/specs/impl/{}.qnt", S::MODEL),
          main: None,
          init: None,
          step: Some(step.to_owned()),
          max_samples: Some(walks.0),
          max_steps: Some(walks.1),
          seed: "0x3523".to_owned(),
        },
      };
      run_test(driver, config)
    },
  };
  played.unwrap_or_else(|error| panic!("`{step}` stopped the replay: {error:#}"));
  log.into_outcome()
}

type Fault = (&'static str, &'static [(&'static str, &'static str, &'static str)]);

/// Expects the example to leave each broken model right after its fault, in exactly the given fields.
/// Each field has its value in the broken model and the value in the example.
fn assert_rejected<S: Scene>(faults: &[Fault]) {
  thread::scope(|scope| {
    for &(mutant, fields) in faults {
      scope.spawn(move || {
        let (_, differences) = replay::<S>(&format!("{mutant}Step"), MUTANT_WALKS);
        assert_eq!(differences, differences_after(mutant, fields), "`{mutant}` shows another fault");
      });
    }
  });
}

/// Expects the example to follow every walk of its model, which take each of `every_action`.
fn assert_followed<S: Scene>(every_action: &[&str]) {
  let (actions, differences) = replay::<S>("step", WALKS);
  assert_eq!(differences, Differences::new(), "the example leaves the model");
  assert_eq!(actions, every_action.iter().copied().map(String::from).collect());
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn the_cart_follows_the_model() {
  assert_followed::<CartScene>(&["init", "addItem", "removeItem", "checkOut", "restartCart", "crashCart"]);
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn the_stock_entry_follows_the_model() {
  assert_followed::<StockScene>(&["init", "putStock", "receiveStock", "deleteStock", "restartStock", "crashStock"]);
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn the_cart_rejects_each_mutant() {
  assert_rejected::<CartScene>(&[
    ("mutantAcceptsZero", &[("events", "1", "0"), ("answer", "Accepted", "ZeroQuantity")]),
    ("mutantRemovesMissing", &[("events", "1", "0"), ("answer", "Accepted", "ItemMissing")]),
    ("mutantChecksOutEmpty", &[("closed", "true", "false"), ("events", "1", "0"), ("answer", "Accepted", "CartEmpty")]),
    ("mutantAddsToClosed", &[("apples", "4", "2"), ("answer", "Accepted", "CartClosed")]),
    ("mutantReplacesQuantity", &[("apples", "2", "4")]),
    ("mutantWrapsQuantity", &[("apples", "1", "4294967295")]),
    ("mutantSkipsSnapshot", &[("snapshot", "0", "3"), ("snapshot apples", "0", "6")]),
    ("mutantForgetsEvents", &[("apples", "0", "2")]),
    ("mutantKeepsFailedEvent", &[("apples", "2", "0"), ("events", "1", "0")]),
  ]);
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn the_stock_entry_rejects_each_mutant() {
  assert_rejected::<StockScene>(&[
    ("mutantReceiveReplaces", &[("quantity", "2", "4")]),
    ("mutantDeleteKeepsRevision", &[("revision", "1", "2")]),
    ("mutantDeleteKeepsStock", &[("shelf", "ShelfA", "NoShelf"), ("quantity", "2", "0")]),
    ("mutantRestartsRevision", &[("revision", "0", "1")]),
    ("mutantKeepsFailedStock", &[("shelf", "ShelfB", "ShelfA"), ("revision", "2", "1")]),
  ]);
}
