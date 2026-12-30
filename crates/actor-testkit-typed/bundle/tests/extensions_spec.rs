// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2017-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Ported from Apache Pekko v2.0.0,
//! `actor-typed-tests/src/test/scala/org/apache/pekko/actor/typed/ExtensionsSpec.scala`.

use std::collections::BTreeMap;
use std::convert::Infallible;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Barrier, Mutex};
use std::thread;
use std::time::Duration;

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_kernel::kernel::actor::actor_system::ActorSystem as ClassicActorSystem;
use fraktor_actor_kernel::kernel::actor::extension::{
  Extension as ClassicExtension, ExtensionError, ExtensionId as ClassicExtensionId,
};
use fraktor_actor_kernel::kernel::actor::setup::ActorSystemSetup;
use fraktor_actor_kernel::library_extension;
use fraktor_actor_typed_kernel::actor_system::ActorSystem;
use fraktor_actor_typed_kernel::adapter::classic::ClassicActorSystemOps;
use fraktor_actor_typed_kernel::behavior::Behaviors;
use fraktor_actor_typed_kernel::extension::{
  Extension, ExtensionId, ExtensionKey, ExtensionSetup, TypedExtensionsSetup,
};
use fraktor_actor_typed_kernel::logging::LogLevel;
use fraktor_actor_typed_kernel::receptionist::{Receptionist, ServiceKey};
use fraktor_testkit_typed::TestKitSettings;

#[derive(Debug, PartialEq, Eq)]
struct DummyExt(bool);
impl Extension for DummyExt {}
struct DummyExtId;
impl DummyExtId {
  const fn instance() -> &'static Self {
    &Self
  }
}
impl ExtensionId for DummyExtId {
  type Ext = DummyExt;
  fn create_extension(&self, _: &ActorSystem<Infallible>) -> Result<DummyExt, ExtensionError> {
    Ok(DummyExt(false))
  }
}
struct SlowExt(usize);
impl Extension for SlowExt {}
struct SlowExtId(Arc<AtomicUsize>, Duration);
impl ExtensionId for SlowExtId {
  type Ext = SlowExt;
  fn create_extension(&self, _: &ActorSystem<Infallible>) -> Result<SlowExt, ExtensionError> {
    thread::sleep(self.1);
    Ok(SlowExt(self.0.fetch_add(1, Ordering::SeqCst) + 1))
  }
}
struct FailingExtId(Arc<AtomicUsize>);
impl ExtensionId for FailingExtId {
  type Ext = DummyExt;
  fn create_extension(&self, _: &ActorSystem<Infallible>) -> Result<DummyExt, ExtensionError> {
    self.0.fetch_add(1, Ordering::SeqCst);
    Err(ExtensionError::new("RuntimeException", "I cannot be trusted!"))
  }
}
struct MultiExt(u64);
impl Extension for MultiExt {}
struct MultiExtId(u64);
impl ExtensionId for MultiExtId {
  type Ext = MultiExt;
  fn key(&self) -> ExtensionKey {
    ExtensionKey::with_discriminator::<Self>(self.0)
  }
  fn create_extension(&self, _: &ActorSystem<Infallible>) -> Result<MultiExt, ExtensionError> {
    Ok(MultiExt(self.0))
  }
}
/// The id of a classic and of a typed extension.
struct BothId;
#[derive(Debug, PartialEq, Eq)]
struct BothExt(&'static str);
impl Extension for BothExt {}
impl ClassicExtension for BothExt {}
impl ExtensionId for BothId {
  type Ext = BothExt;
  fn create_extension(&self, _: &ActorSystem<Infallible>) -> Result<BothExt, ExtensionError> {
    Ok(BothExt("typed"))
  }
}
impl ClassicExtensionId for BothId {
  type Ext = BothExt;
  fn create_extension(&self, _: &mut ClassicActorSystem) -> Result<BothExt, ExtensionError> {
    Ok(BothExt("classic"))
  }
}
static COUNTS: Mutex<BTreeMap<String, usize>> = Mutex::new(BTreeMap::new());
struct CountingId;
impl CountingId {
  fn count(name: &str) -> usize {
    COUNTS.lock().expect("counts").get(name).copied().unwrap_or(0)
  }
}
impl ExtensionId for CountingId {
  type Ext = DummyExt;
  fn create_extension(&self, sys: &ActorSystem<Infallible>) -> Result<DummyExt, ExtensionError> {
    *COUNTS.lock().expect("counts").entry(sys.name().to_owned()).or_insert(0) += 1;
    Ok(DummyExt(false))
  }
}
struct CountingBridge;
impl ClassicExtension for CountingBridge {}
struct CountingBridgeId;
impl ClassicExtensionId for CountingBridgeId {
  type Ext = CountingBridge;
  fn create_extension(&self, sys: &mut ClassicActorSystem) -> Result<CountingBridge, ExtensionError> {
    let _ = CountingId.get(&*sys.to_typed()?)?;
    Ok(CountingBridge)
  }
}
library_extension!(CountingBridgeId);
struct ConstructorAccessId;
impl ExtensionId for ConstructorAccessId {
  type Ext = DummyExt;
  fn create_extension(&self, sys: &ActorSystem<Infallible>) -> Result<DummyExt, ExtensionError> {
    sys.log().log(LogLevel::Info, "I log from the constructor", None, None);
    sys.receptionist().tell(Receptionist::find(&ServiceKey::<String>::new("i-just-made-it-up"), sys.dead_letters()));
    Ok(DummyExt(false))
  }
}
fn new_sys(name: &str, setup: ActorSystemSetup) -> ActorSystem<()> {
  ActorSystem::with_setup(Behaviors::empty(), name, Arc::new(ChannelBoundary::new()), setup)
}
fn try_sys(name: &str, setup: ActorSystemSetup) -> Result<ActorSystem<()>, ExtensionError> {
  ActorSystem::try_with_setup(Behaviors::empty(), name, Arc::new(ChannelBoundary::new()), setup)
}
fn with_ext(ext: TypedExtensionsSetup) -> ActorSystemSetup {
  ActorSystemSetup::empty().with_setup(ext)
}

#[test]
fn return_the_same_instance_for_the_same_id() {
  let mut sys = new_sys("ExtensionsSpec01", ActorSystemSetup::empty());
  let (i1, i2) = (sys.register_extension(&DummyExtId).expect("1"), sys.register_extension(&DummyExtId).expect("2"));
  let (i3, i4) = (DummyExtId.apply(&sys).expect("3"), DummyExtId.get(&sys).expect("4"));
  assert!(Arc::ptr_eq(&i1, &i2) && Arc::ptr_eq(&i2, &i3) && Arc::ptr_eq(&i3, &i4));
  sys.close().expect("close");
}
#[test]
fn return_the_same_instance_for_the_same_id_concurrently() {
  let delay = TestKitSettings::default().dilated(Duration::from_millis(25));
  let mut sys = new_sys("ExtensionsSpec02", ActorSystemSetup::empty());
  let (shared, id, barrier) = (
    sys.classic().to_typed().expect("the system has a typed view"),
    Arc::new(SlowExtId(Arc::default(), delay)),
    Arc::new(Barrier::new(16)),
  );
  let handles: Vec<_> = (0..16)
    .map(|_| {
      let (t, ext, b) = (Arc::clone(&shared), Arc::clone(&id), Arc::clone(&barrier));
      thread::spawn(move || {
        b.wait();
        t.register_extension(&*ext).expect("concurrent")
      })
    })
    .collect();
  let mut instances = Vec::with_capacity(handles.len());
  for handle in handles {
    instances.push(handle.join().expect("join"));
  }
  assert_eq!((instances[0].0, id.0.load(Ordering::SeqCst)), (1, 1));
  assert!(instances.iter().all(|inst| Arc::ptr_eq(&instances[0], inst)));
  sys.close().expect("close");
}
#[test]
fn load_extensions_from_the_configuration() {
  let ext =
    TypedExtensionsSetup::new().with_extension(DummyExtId).with_extension(SlowExtId(Arc::default(), Duration::ZERO));
  let mut sys = new_sys("ExtensionsSpec03", with_ext(ext));
  assert!(sys.has_extension(&DummyExtId) && !sys.extension(&DummyExtId).expect("d").0);
  let slow = SlowExtId(Arc::default(), Duration::ZERO);
  assert!(sys.has_extension(&slow) && sys.extension(&slow).expect("s").0 == 1);
  sys.close().expect("close");
}
#[test]
fn handle_extensions_that_fail_to_initialize() {
  let fail_cfg = || with_ext(TypedExtensionsSetup::new().with_extension(FailingExtId(Arc::default())));
  assert_eq!(try_sys("ExtensionsSpec04", fail_cfg()).err().expect("f1").cause_name(), "RuntimeException");
  assert_eq!(try_sys("ExtensionsSpec04", fail_cfg()).err().expect("f2").cause_name(), "RuntimeException");
  let mut sys = new_sys("ExtensionsSpec04Direct", ActorSystemSetup::empty());
  let failing = FailingExtId(Arc::default());
  assert_eq!(sys.register_extension(&failing).expect_err("e1"), sys.register_extension(&failing).expect_err("e2"));
  assert_eq!(failing.0.load(Ordering::SeqCst), 1);
  assert!(!sys.has_extension(&failing));
  sys.close().expect("close");
}
#[test]
fn support_multiple_instances_of_the_same_type_of_extension_with_different_ids() {
  let mut sys = new_sys("ExtensionsSpec05", ActorSystemSetup::empty());
  let (id1, id2) = (MultiExtId(1), MultiExtId(2));
  let (e1, e2, e1b) = (
    sys.register_extension(&id1).expect("1"),
    sys.register_extension(&id2).expect("2"),
    sys.register_extension(&id1).expect("1b"),
  );
  assert_eq!((e1.0, e2.0, e1b.0), (1, 2, 1));
  assert!(Arc::ptr_eq(&e1, &e1b) && !Arc::ptr_eq(&e1, &e2));
  sys.close().expect("close");
}
// ExtensionsImpl.scala:36 and ActorSystem.scala:1202 keep two maps.
#[test]
fn keep_the_extensions_of_the_classic_system_apart() {
  let mut sys = new_sys("ExtensionsSpec05Both", ActorSystemSetup::empty());
  let typed = sys.register_extension(&BothId).expect("typed");
  let not_classic = sys.classic().extension(&BothId).expect_err("the classic extension is not registered");
  assert_eq!(not_classic.cause_name(), "ExtensionNotRegistered");
  let classic =
    sys.classic().downgrade().register_extension_with(&BothId, |_| Ok(BothExt("classic"))).expect("classic");
  assert_eq!((typed.0, classic.0), ("typed", "classic"));
  assert!(Arc::ptr_eq(&typed, &sys.extension(&BothId).expect("still the typed one")));
  sys.close().expect("close");
}
#[test]
fn allow_for_auto_loading_of_library_extensions() {
  let name = "ExtensionsSpec06AutoLoad";
  let mut sys = new_sys(name, with_ext(TypedExtensionsSetup::new().with_library_extension(CountingId)));
  assert!(sys.has_extension(&CountingId) && CountingId::count(name) == 1);
  sys.close().expect("close");
}
#[test]
fn fail_the_system_if_a_library_extension_cannot_be_loaded() {
  let cfg = with_ext(TypedExtensionsSetup::new().with_library_extension(FailingExtId(Arc::default())));
  assert_eq!(try_sys("ExtensionsSpec07", cfg).err().expect("fail").cause_name(), "RuntimeException");
}
#[test]
fn fail_the_system_if_a_library_extension_is_missing() {
  let missing: Result<DummyExtId, ExtensionError> = Err(ExtensionError::new("ClassNotFoundException", "Missing"));
  let cfg = with_ext(TypedExtensionsSetup::new().with_library_extension_result(missing));
  assert_eq!(try_sys("ExtensionsSpec08", cfg).err().expect("fail").cause_name(), "ClassNotFoundException");
}
#[test]
fn load_an_extension_via_singleton_get_accessor() {
  let mut sys = new_sys("ExtensionsSpec09", ActorSystemSetup::empty());
  assert!(Arc::ptr_eq(&DummyExtId::instance().get(&sys).expect("1"), &DummyExtId::instance().get(&sys).expect("2")));
  sys.close().expect("close");
}
#[test]
fn load_registered_extensions_eagerly_even_for_classic_system() {
  let name = "ExtensionsSpecClassicEager";
  let before_creation = CountingId::count(name);
  let mut classic = ClassicActorSystem::new(name, Arc::new(ChannelBoundary::new()));
  let before = CountingId::count(name);
  let _ = CountingId.apply(&classic.to_typed().expect("the system has a typed view")).expect("registered");
  assert_eq!((before, CountingId::count(name)), (before_creation + 1, before));
  classic.close().expect("close");
}
#[test]
fn not_create_an_extension_multiple_times_when_using_the_actor_system_adapter() {
  let mut classic = ClassicActorSystem::new("ExtensionsSpecAdapter", Arc::new(ChannelBoundary::new()));
  assert!(Arc::ptr_eq(
    &DummyExtId.apply(&classic.to_typed().expect("the system has a typed view")).expect("1"),
    &DummyExtId.apply(&classic.to_typed().expect("the system has a typed view")).expect("2")
  ));
  classic.close().expect("close");
}
#[test]
fn override_extensions_via_actor_system_setup() {
  let ext =
    TypedExtensionsSetup::new().with_extension(DummyExtId).with_extension(SlowExtId(Arc::default(), Duration::ZERO));
  let cfg = with_ext(ext).with_setup(ExtensionSetup::new(&DummyExtId, |_| Ok(DummyExt(true))));
  let mut sys = new_sys("ExtensionsSpec10", cfg);
  let ext = sys.extension(&DummyExtId).expect("overridden");
  assert!(sys.has_extension(&DummyExtId) && ext.0);
  let (a1, a2) = (DummyExtId.apply(&sys).expect("a1"), DummyExtId.apply(&sys).expect("a2"));
  assert!(Arc::ptr_eq(&ext, &a1) && Arc::ptr_eq(&a1, &a2));
  assert_eq!(sys.extension(&SlowExtId(Arc::default(), Duration::ZERO)).expect("slow").0, 1);
  sys.close().expect("close");
}
#[test]
fn allow_for_interaction_with_log_from_extension_constructor() {
  let mut sys = new_sys("ExtensionsSpec11", with_ext(TypedExtensionsSetup::new().with_extension(ConstructorAccessId)));
  let ext = ConstructorAccessId.apply(&sys).expect("constructor");
  assert!(Arc::ptr_eq(&ext, &sys.extension(&ConstructorAccessId).expect("lookup")));
  sys.close().expect("close");
}
