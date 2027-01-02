// SPDX-License-Identifier: Apache-2.0
//
// Copyright 2024-2026 IDEO PLUS LLC
// Copyright 2026 The Fraktor Project Authors
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.

//! What the registry of the filters does with the code of a test, and when two waits of the kit end (#4224).
//!
//! Pekko v2.0.0: `TestEventListener.scala:557-609` and `TestKit.scala:329-358,786-815,844-863`.

use std::any::Any;
use std::cell::Cell;
use std::env;
use std::process::Command;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::mpsc::{self, Sender};
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::Duration;

use fraktor_actor_kernel::kernel::actor::actor_ref::ActorRef;
use fraktor_actor_kernel::kernel::actor::logging::{empty_mdc, Error, EventSink, LogEvent, LogLevel, Mdc};
use fraktor_actor_kernel::kernel::actor::supervision::ActorError;
use fraktor_actor_kernel::kernel::actor::{Actor, ActorContext, Dropped, Props};
use fraktor_actor_kernel::kernel::message::Message;
use serde::Deserialize;

use super::given_function_drop_test::{text_of_panic, DROP_PANIC, FUNCTION_PANIC};
use crate::event_filter::{CauseHierarchy, EventFilter, EventSinkRegistry};
use crate::fraktorspec::FraktorSpec;
use crate::test_kit::ReceiveWhile;
use crate::test_kit_extension::TestTimeFactor;

const IN_CHILD: &str = "FRAKTOR_REGISTRY_AND_WAIT_CHILD";
/// How the failure of a spec without a registry reads.
pub(super) const REGISTRY_MISSING: &str = "the spec uses an EventSinkRegistry";
/// No case takes so long.
pub(super) const AMPLE: Duration = Duration::from_secs(5);
/// Long enough for a call to start its wait.
pub(super) const SHORT: Duration = Duration::from_millis(20);

pub(super) fn dilated(time: Duration) -> Duration {
  TestTimeFactor::from_env().dilated(time)
}

/// The function that declares a subclass. The variants have the names of the model.
#[derive(Clone, Copy, Debug, Deserialize, Eq, Ord, PartialEq, PartialOrd)]
#[serde(tag = "tag")]
pub(super) enum Layer {
  Spec,
  Registry,
  Hierarchy,
}

/// What goes wrong in a declaration. The variants have the names of the model.
#[derive(Clone, Copy, Debug, Deserialize, Eq, Ord, PartialEq, PartialOrd)]
#[serde(tag = "tag")]
pub(super) enum Trouble {
  Fine,
  ChildPanics,
  ParentPanics,
  RegistryMissing,
}

/// Has another thread read a count while code of the test runs.
#[derive(Clone)]
struct Reader {
  registry: EventSinkRegistry,
  waited: Arc<AtomicBool>,
}

impl Reader {
  fn read(&self) {
    let (answers, answer) = mpsc::channel();
    let registry = self.registry.clone();
    thread::spawn(move || answers.send(registry.matched(0)));
    if answer.recv_timeout(dilated(AMPLE)).is_err() {
      self.waited.store(true, Ordering::SeqCst);
    }
  }
}

/// An event of the test that runs `on_level` once, as the registry asks for its level.
pub(super) struct Asked<F> {
  text: &'static str,
  on_level: Cell<Option<F>>,
  mdc: Mdc,
}

impl<F> Asked<F> {
  pub(super) fn new(on_level: F) -> Self {
    Self::saying("asked", on_level)
  }

  pub(super) fn saying(text: &'static str, on_level: F) -> Self {
    Self { text, on_level: Cell::new(Some(on_level)), mdc: empty_mdc() }
  }
}

impl<F: FnOnce()> LogEvent for Asked<F> {
  fn level(&self) -> LogLevel {
    if let Some(on_level) = self.on_level.take() {
      on_level();
    }
    LogLevel::Warning
  }

  fn log_source(&self) -> &str {
    "asked"
  }

  fn log_class(&self) -> i32 {
    0
  }

  fn message(&self) -> Option<&str> {
    Some(self.text)
  }

  fn mdc(&self) -> &Mdc {
    &self.mdc
  }

  fn cause_name(&self) -> Option<&str> {
    None
  }
}

/// A name of a cause that reads a count as it is converted. Its drop may panic until then.
struct Name {
  text: String,
  panics: bool,
  drop_panics: bool,
  drops: Arc<AtomicUsize>,
  reader: Reader,
}

impl From<Name> for String {
  fn from(mut name: Name) -> Self {
    name.drop_panics = false;
    name.reader.read();
    assert!(!name.panics, "{FUNCTION_PANIC}");
    name.text.clone()
  }
}

impl Drop for Name {
  fn drop(&mut self) {
    self.drops.fetch_add(1, Ordering::SeqCst);
    assert!(!self.drop_panics, "{DROP_PANIC}");
  }
}

/// A sink that is no `EventSinkRegistry`.
struct OtherSink;

impl EventSink for OtherSink {
  fn publish(&self, _event: &dyn LogEvent) {}

  fn as_any(&self) -> &(dyn Any + Send + Sync) {
    self
  }
}

/// Counts its messages.
struct Counter(Arc<AtomicUsize>);

impl Actor for Counter {
  fn receive(&mut self, _context: &mut ActorContext<'_>, _message: Message) -> Result<(), ActorError> {
    self.0.fetch_add(1, Ordering::SeqCst);
    Ok(())
  }
}

/// What a declaration has shown.
#[derive(Debug, Eq, PartialEq)]
pub(super) struct Declared {
  pub(super) told: Result<(), String>,
  pub(super) dropped: usize,
  pub(super) known: bool,
  pub(super) waited: bool,
}

/// A real spec, a registry without a spec, and a hierarchy without a registry.
pub(super) struct Kit {
  spec: FraktorSpec,
  registry: EventSinkRegistry,
  hierarchy: CauseHierarchy,
  counter: ActorRef,
  counted: Arc<AtomicUsize>,
  names: usize,
}

impl Kit {
  pub(super) fn new() -> Self {
    let mut spec = FraktorSpec::new("RegistryAndWait");
    let counted = Arc::new(AtomicUsize::new(0));
    let of_actor = Arc::clone(&counted);
    let counter = spec.system_mut().actor_of(Props::new(move || Counter(Arc::clone(&of_actor))));
    spec.system_mut().run_until_idle();
    let registry = EventSinkRegistry::new();
    // The errors that look a subclass up are not printed.
    for registry in [&registry, &*spec.event_registry()] {
      registry.arm(EventFilter::error());
    }
    Self { spec, registry, hierarchy: CauseHierarchy::new(), counter, counted, names: 0 }
  }

  /// Publishes an event whose level reads a count. Returns the matches, and whether the reader had to wait.
  pub(super) fn publish(&self) -> (usize, bool) {
    let reader = Reader { registry: self.registry.clone(), waited: Arc::default() };
    let id = self.registry.arm(EventFilter::warning());
    self.registry.publish(&Asked::new(|| reader.read()));
    let matched = self.registry.matched(id);
    self.registry.disarm(id);
    (matched, reader.waited.load(Ordering::SeqCst))
  }

  pub(super) fn declare(&mut self, layer: Layer, trouble: Trouble, drop_panics: bool) -> Declared {
    self.names += 1;
    let texts = [format!("Child{}", self.names), format!("Parent{}", self.names)];
    let registry = if layer == Layer::Spec { (*self.spec.event_registry()).clone() } else { self.registry.clone() };
    let (drops, reader) = (Arc::default(), Reader { registry, waited: Arc::default() });
    let name = |text: &String, panics| Name {
      text: text.clone(),
      panics,
      drop_panics,
      drops: Arc::clone(&drops),
      reader: reader.clone(),
    };
    let child = name(&texts[0], trouble == Trouble::ChildPanics);
    let parent = name(&texts[1], trouble == Trouble::ParentPanics);
    let told = match layer {
      | Layer::Spec => {
        let sink = self.spec.system().event_sink().expect("the sink of the spec");
        if trouble == Trouble::RegistryMissing {
          self.spec.system().set_event_sink(Arc::new(OtherSink));
        }
        let told = text_of_panic(|| self.spec.declare_cause_subclass(child, parent));
        self.spec.system().set_event_sink(sink);
        told
      },
      | Layer::Registry => text_of_panic(|| self.registry.declare_cause_subclass(child, parent)),
      | Layer::Hierarchy => text_of_panic(|| self.hierarchy.declare_subclass(child, parent)),
    };
    let known = self.knows(layer, &texts);
    Declared { told, dropped: drops.load(Ordering::SeqCst), known, waited: reader.waited.load(Ordering::SeqCst) }
  }

  /// Returns whether a filter for the parent takes an error whose cause is the child.
  fn knows(&mut self, layer: Layer, [child, parent]: &[String; 2]) -> bool {
    let error = Error::with_cause_name(child, String::from("names"), 0, "declared");
    let filter = EventFilter::typed(parent);
    match layer {
      | Layer::Hierarchy => self.hierarchy.is_instance(child, parent),
      | Layer::Registry => {
        let id = self.registry.arm(filter);
        self.registry.publish(&error);
        self.registry.matched(id) == 1
      },
      | Layer::Spec => {
        let registry = self.spec.event_registry();
        let id = registry.arm(filter);
        self.spec.system().event_stream().publish(error);
        self.spec.system_mut().run_until_idle();
        registry.matched(id) == 1
      },
    }
  }

  /// Awaits an assertion while a message waits for its actor. Returns whether the message got there.
  pub(super) fn await_assert(&mut self, holds: bool) -> (Result<(), String>, bool) {
    let (counted, before) = (Arc::clone(&self.counted), self.counted.load(Ordering::SeqCst));
    self.counter.tell((), self.counter.no_sender());
    let max = if holds { AMPLE } else { Duration::ZERO };
    let told = text_of_panic(|| {
      self.spec.await_assert(max, Duration::ZERO, || {
        assert!(holds && counted.load(Ordering::SeqCst) > before, "{FUNCTION_PANIC}");
      });
    });
    let ran = self.counted.load(Ordering::SeqCst) > before;
    self.spec.system_mut().run_until_idle();
    (told, ran)
  }

  /// Receives in a block of `within` that is over. The message comes after the end of the block.
  pub(super) fn receive_while(&mut self, own_limit: bool) -> Vec<u32> {
    let target = self.spec.test_actor();
    let picked = self.spec.within(Duration::ZERO, |spec| {
      let limits = ReceiveWhile::new().messages(1);
      let limits = if own_limit { limits.max(AMPLE) } else { limits };
      let late = own_limit.then(|| {
        thread::spawn(move || {
          thread::sleep(dilated(SHORT));
          target.tell(7_u32, target.no_sender());
        })
      });
      let picked = spec.receive_while(limits, |message| message.downcast_ref::<u32>().copied());
      if let Some(late) = late {
        late.join().expect("the message is sent");
      }
      picked
    });
    // A call that ended too early leaves the message to nobody.
    self.spec.receive_while(ReceiveWhile::new().max(Duration::ZERO), |_| Some(()));
    picked
  }

  /// Publishes a `Dropped` and returns how often the filter for its warning matches.
  pub(super) fn report_dropped(&mut self, has_sender: bool) -> usize {
    let (registry, recipient) = (self.spec.event_registry(), self.counter.clone());
    let sender = has_sender.then(|| self.spec.test_actor());
    let named = sender.as_ref().map_or_else(|| String::from("null"), ToString::to_string);
    let filter = EventFilter::warning()
      .with_source(&recipient.path().to_string())
      .with_message(&format!("dropped message from {named}. the queue is full: 7"));
    let id = registry.arm(filter);
    self.spec.system().event_stream().publish(Dropped::new(7_u32, "the queue is full", sender, recipient));
    self.spec.system_mut().run_until_idle();
    let warned = registry.matched(id);
    registry.disarm(id);
    warned
  }
}

/// Runs `body` in a child process of this binary and returns what it prints. Two panics at once would end
/// the process.
fn alone(name: &str, body: impl FnOnce()) -> Option<String> {
  if env::var_os(IN_CHILD).is_some() {
    body();
    return None;
  }
  let module = module_path!().split_once("::").expect("a module of the test crate").1;
  let output = Command::new(env::current_exe().expect("the path of this test binary"))
    .args(["--exact", &format!("{module}::{name}"), "--nocapture"])
    .env(IN_CHILD, "1")
    .env("RUST_BACKTRACE", "0")
    .output()
    .expect("the test binary runs again");
  let (stdout, stderr) = (String::from_utf8_lossy(&output.stdout), String::from_utf8_lossy(&output.stderr));
  assert!(output.status.success(), "{name} ended with {}:\n{stdout}\n{stderr}", output.status);
  assert!(stdout.contains("1 passed"), "the child ran no test:\n{stdout}\n{stderr}");
  Some(stdout.into_owned())
}

/// A lock of the test that its own code takes in a call of the registry.
struct SharedLock {
  lock: Arc<Mutex<()>>,
  entered: Sender<()>,
}

impl SharedLock {
  fn take(&self) {
    self.entered.send(()).expect("the reader waits for the call");
    drop(self.lock.lock().expect("the lock of the test"));
  }
}

impl From<SharedLock> for String {
  fn from(shared: SharedLock) -> Self {
    shared.take();
    Self::from("Child")
  }
}

/// One thread holds a lock of the test and reads a count. Another one is in `call`, whose code wants the
/// lock. They wait for each other for ever when the registry runs that code with its own lock held.
fn ends_beside_a_reader(call: impl FnOnce(&EventSinkRegistry, SharedLock) + Send + 'static) {
  let registry = EventSinkRegistry::new();
  let (lock, (entered, in_call)) = (Arc::new(Mutex::new(())), mpsc::channel());
  let (held, is_held) = mpsc::channel();
  let (ended, ends) = mpsc::channel();
  let (of_reader, shared, reader_ended) =
    (registry.clone(), SharedLock { lock: Arc::clone(&lock), entered }, ended.clone());
  thread::spawn(move || {
    let guard = lock.lock().expect("the lock of the test");
    held.send(()).expect("the caller waits for the lock to be held");
    in_call.recv().expect("the call runs the code of the test");
    of_reader.matched(0);
    drop(guard);
    reader_ended.send("the reader").expect("the test waits");
  });
  thread::spawn(move || {
    is_held.recv().expect("the reader holds the lock");
    call(&registry, shared);
    ended.send("the call").expect("the test waits");
  });
  let mut all: Vec<_> = (0..2).filter_map(|_| ends.recv_timeout(dilated(AMPLE)).ok()).collect();
  all.sort_unstable();
  assert_eq!(all, ["the call", "the reader"], "the two threads wait for each other");
}

#[test]
fn an_event_shares_a_lock_with_a_reader() {
  ends_beside_a_reader(|registry, shared| {
    registry.arm(EventFilter::warning());
    registry.publish(&Asked::new(move || shared.take()));
  });
}

#[test]
fn a_name_shares_a_lock_with_a_reader() {
  ends_beside_a_reader(|registry, shared| registry.declare_cause_subclass(shared, "Parent"));
}

#[test]
fn a_count_is_read_while_an_event_answers() {
  assert_eq!(Kit::new().publish(), (1, false));
}

/// The names are converted without the lock, whichever function gets them.
#[test]
fn a_count_is_read_while_a_name_is_converted() {
  let mut kit = Kit::new();
  for layer in [Layer::Spec, Layer::Registry, Layer::Hierarchy] {
    let declared = kit.declare(layer, Trouble::Fine, true);
    assert_eq!(declared, Declared { told: Ok(()), dropped: 2, known: true, waited: false }, "{layer:?}");
  }
}

/// The drop of each name that is not converted panics, and the test hears `text` alone.
fn keeps_its_text(name: &str, layer: Layer, trouble: Trouble, text: &str) {
  alone(name, || {
    let mut kit = Kit::new();
    let declared = kit.declare(layer, trouble, true);
    assert_eq!(declared, Declared { told: Err(text.to_owned()), dropped: 2, known: false, waited: false });
    assert!(kit.declare(layer, Trouble::Fine, true).known, "the next declaration works");
  });
}

#[test]
fn a_child_of_a_spec_panics() {
  keeps_its_text("a_child_of_a_spec_panics", Layer::Spec, Trouble::ChildPanics, FUNCTION_PANIC);
}

#[test]
fn a_child_of_a_registry_panics() {
  keeps_its_text("a_child_of_a_registry_panics", Layer::Registry, Trouble::ChildPanics, FUNCTION_PANIC);
}

#[test]
fn a_child_of_a_hierarchy_panics() {
  keeps_its_text("a_child_of_a_hierarchy_panics", Layer::Hierarchy, Trouble::ChildPanics, FUNCTION_PANIC);
}

#[test]
fn a_spec_has_no_registry() {
  keeps_its_text("a_spec_has_no_registry", Layer::Spec, Trouble::RegistryMissing, REGISTRY_MISSING);
}

#[test]
fn a_parent_panics() {
  let mut kit = Kit::new();
  for layer in [Layer::Spec, Layer::Registry, Layer::Hierarchy] {
    let declared = kit.declare(layer, Trouble::ParentPanics, false);
    let told = Err(FUNCTION_PANIC.to_owned());
    assert_eq!(declared, Declared { told, dropped: 2, known: false, waited: false }, "{layer:?}");
  }
}

/// `if ((now + t) >= stop) throw e` comes right behind the failure (`TestKit.scala:344-348`).
#[test]
fn await_assert_gives_up_without_running_the_system() {
  let mut kit = Kit::new();
  assert_eq!(kit.await_assert(false), (Err(FUNCTION_PANIC.to_owned()), false));
  assert_eq!(kit.await_assert(true), (Ok(()), true));
}

/// `Thread.sleep(t)` does not look at the block of `within` (`TestKit.scala:350-354`).
#[test]
fn await_assert_keeps_its_interval_when_the_block_is_over() {
  let (mut kit, attempts) = (Kit::new(), Cell::new(0));
  let heard = text_of_panic(|| {
    kit.spec.within(Duration::ZERO, |spec| {
      spec.await_assert(SHORT * 5, dilated(SHORT), || {
        attempts.set(attempts.get() + 1);
        panic!("{FUNCTION_PANIC}");
      });
    });
  });
  assert_eq!(heard, Err(FUNCTION_PANIC.to_owned()));
  assert!((1..=5).contains(&attempts.get()), "{} attempts in five intervals", attempts.get());
}

/// Only a call without `max` takes the time that is left in the block (`TestKit.scala:275-280,788`).
#[test]
fn receive_while_waits_for_its_own_limit() {
  let mut kit = Kit::new();
  assert_eq!(kit.receive_while(true), [7]);
  assert!(kit.receive_while(false).is_empty());
}

/// `TestEventListener.scala:564-565,585-588`.
#[test]
fn a_dropped_message_gives_one_warning() {
  let mut kit = Kit::new();
  assert_eq!([true, false].map(|has_sender| kit.report_dropped(has_sender)), [1, 1]);
}

#[test]
fn a_dropped_message_is_printed_unless_a_filter_takes_it() {
  let printed = alone("a_dropped_message_is_printed_unless_a_filter_takes_it", || {
    let mut kit = Kit::new();
    assert_eq!(kit.report_dropped(false), 1);
    let dropped = Dropped::new(8_u32, "nobody wants it", None, kit.counter.clone());
    kit.spec.system().event_stream().publish(dropped);
  });
  let Some(printed) = printed else { return };
  assert_eq!(printed.matches("dropped message from null. nobody wants it: 8").count(), 1, "{printed}");
  assert!(!printed.contains("dropped message from null. the queue is full: 7"), "{printed}");
}
