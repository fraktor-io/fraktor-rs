// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2009-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! A router the user writes runs its routing logic outside the router's
//! lock, and is freed with the system that holds it.

use core::mem::ManuallyDrop;
use core::time::Duration;
use fraktor_testkit::test_kit_extension::TestTimeFactor;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::mpsc;
use std::sync::{Arc, Mutex, OnceLock, Weak};

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_kernel::kernel::actor::actor_ref::ActorRef;
use fraktor_actor_kernel::kernel::actor::actor_ref::WeakActorRef;
use fraktor_actor_kernel::kernel::actor::actor_system::ActorSystem;
use fraktor_actor_kernel::kernel::actor::deploy::CustomRouterRegistry;
use fraktor_actor_kernel::kernel::actor::deploy::DeployError;
use fraktor_actor_kernel::kernel::actor::deploy::Deployer;
use fraktor_actor_kernel::kernel::actor::deploy::DeploymentSection;
use fraktor_actor_kernel::kernel::actor::deploy::RouterSelection;
use fraktor_actor_kernel::kernel::actor::error::ActorCreationError;
use fraktor_actor_kernel::kernel::actor::setup::ActorSystemSetup;
use fraktor_actor_kernel::kernel::actor::supervision::ActorError;
use fraktor_actor_kernel::kernel::actor::Props;
use fraktor_actor_kernel::kernel::message::Message;
use fraktor_actor_kernel::kernel::routing::router_config::CustomRouterConfig;
use fraktor_actor_kernel::kernel::routing::router_config::FromConfig;
use fraktor_actor_kernel::kernel::routing::selection::SelectedRoutee;
use fraktor_actor_kernel::kernel::routing::CustomRoutee;
use fraktor_actor_kernel::kernel::routing::Routee;
use fraktor_actor_kernel::kernel::routing::Router;
use fraktor_actor_kernel::kernel::routing::RoutingLogic;

use std::thread;
const REENTERING: &str = "reentering";
const PLAIN: &str = "plain";
const PANICKING: &str = "panicking";

/// Records each message it is handed.
struct Recorder(Mutex<mpsc::Sender<&'static str>>);

impl CustomRoutee for Recorder {
  fn send(&self, message: Message, _sender: ActorRef) {
    let text = *message.downcast_ref::<&'static str>().expect("the cases send text");
    self.0.lock().unwrap().send(text).unwrap();
  }
}

/// Sends the router one more message from inside its first selection. It
/// holds the router weakly: the router holds this logic.
struct Reentering {
  router: Arc<OnceLock<WeakActorRef>>,
  sent: AtomicBool,
  recorder: Arc<Recorder>,
}

impl RoutingLogic for Reentering {
  fn select<'a>(&self, _message: &Message, _routees: &'a [Routee]) -> SelectedRoutee<'a> {
    if !self.sent.swap(true, Ordering::SeqCst) {
      let router = self.router.get().and_then(WeakActorRef::upgrade).expect("the router is told while it lives");
      router.tell("inner", router.clone());
    }
    SelectedRoutee::Owned(Routee::Custom(Arc::clone(&self.recorder) as Arc<dyn CustomRoutee>))
  }
}

struct ReenteringRouter {
  router: Arc<OnceLock<WeakActorRef>>,
  recorder: Arc<Recorder>,
}

impl CustomRouterConfig for ReenteringRouter {
  fn create_router(&self) -> Result<Router, ActorError> {
    let logic = Reentering {
      router: Arc::clone(&self.router),
      sent: AtomicBool::new(false),
      recorder: Arc::clone(&self.recorder),
    };
    Ok(Router::new(Arc::new(logic), Vec::new()))
  }
}

/// Selects no routee; holds `alive` for as long as it lives.
struct PlainRouter(#[expect(dead_code, reason = "held only to be counted")] Arc<()>);

impl CustomRouterConfig for PlainRouter {
  fn create_router(&self) -> Result<Router, ActorError> {
    Ok(Router::new(Arc::new(NoSelection), Vec::new()))
  }
}

struct NoSelection;

impl RoutingLogic for NoSelection {
  fn select<'a>(&self, _message: &Message, _routees: &'a [Routee]) -> SelectedRoutee<'a> {
    SelectedRoutee::None
  }
}

/// Creates a system whose path `/<name>` is the router `routers` holds
/// under `name`, and creates the router there.
fn system_with(name: &str, routers: &CustomRouterRegistry) -> (ActorSystem, ActorRef) {
  let section = DeploymentSection { router: RouterSelection::from_setting(name).into(), ..DeploymentSection::empty() };
  let deployer =
    Deployer::from_sections_with_routers([(format!("/{name}"), section)], routers).expect("the router is registered");
  let setup = ActorSystemSetup::empty().with_setup(deployer);
  let mut system = ActorSystem::with_setup("CustomRouterLockTest", Arc::new(ChannelBoundary::new()), setup);
  let router = system.actor_of_named(Props::empty().with_from_config(FromConfig::default()), name).unwrap();
  system.run_until_idle();
  (system, router)
}

// The original's `RoutedActorCell` reads its router from a volatile field
// and selects without a lock. A selection that tells the router again
// routes the inner message on the same thread; it would wait forever on a
// router lock held across the selection. The system is not dropped on a
// failure, since dropping it would wait on that lock too.
#[test]
fn a_selection_that_tells_its_own_router_routes_both_messages() {
  let (sender, received) = mpsc::channel();
  let router_ref = Arc::new(OnceLock::new());
  let recorder = Arc::new(Recorder(Mutex::new(sender)));
  let routers = CustomRouterRegistry::new().with_router(REENTERING, {
    let router_ref = Arc::clone(&router_ref);
    move |_| {
      Arc::new(ReenteringRouter { router: Arc::clone(&router_ref), recorder: Arc::clone(&recorder) })
        as Arc<dyn CustomRouterConfig>
    }
  });
  let (system, router) = system_with(REENTERING, &routers);
  let system = ManuallyDrop::new(system);
  assert!(router_ref.set(router.downgrade()).is_ok(), "set once");
  let teller = thread::spawn(move || router.tell("outer", router.clone()));
  let mut seen = vec![
    received.recv_timeout(TestTimeFactor::from_env().dilated(Duration::from_secs(5))).expect("a message is routed"),
    received
      .recv_timeout(TestTimeFactor::from_env().dilated(Duration::from_secs(5)))
      .expect("both messages are routed"),
  ];
  teller.join().unwrap();
  seen.sort_unstable();
  assert_eq!(seen, ["inner", "outer"]);
  drop(routers);
  drop(ManuallyDrop::into_inner(system));
  assert_eq!(Arc::strong_count(&router_ref), 1, "the router's logic is freed with the system");
}

// The deployer and the router head hold the user's router; neither keeps
// it once the system is gone.
#[test]
fn the_users_router_is_freed_with_the_system() {
  let alive = Arc::new(());
  let weak: Weak<()> = Arc::downgrade(&alive);
  let routers = CustomRouterRegistry::new()
    .with_router(PLAIN, move |_| Arc::new(PlainRouter(Arc::clone(&alive))) as Arc<dyn CustomRouterConfig>);
  let (system, router) = system_with(PLAIN, &routers);
  drop(routers);
  assert!(weak.upgrade().is_some(), "the deployer holds the router");
  drop(router);
  drop(system);
  assert!(weak.upgrade().is_none(), "nothing holds the router after the system is gone");
}

/// A router whose creation throws.
struct PanickingRouter;

impl CustomRouterConfig for PanickingRouter {
  fn create_router(&self) -> Result<Router, ActorError> {
    panic!("the user's router cannot be created")
  }
}

// The original creates the router in `RoutedActorCell.start`, inside the
// `try` of `LocalActorRefProvider.actorOf`, so a router that throws while
// it is created refuses the creation with a `ConfigurationError`.
#[test]
fn a_router_whose_creation_panics_refuses_the_creation() {
  let routers =
    CustomRouterRegistry::new().with_router(PANICKING, |_| Arc::new(PanickingRouter) as Arc<dyn CustomRouterConfig>);
  let section =
    DeploymentSection { router: RouterSelection::from_setting(PANICKING).into(), ..DeploymentSection::empty() };
  let deployer = Deployer::from_sections_with_routers([(format!("/{PANICKING}"), section)], &routers)
    .expect("the router is registered");
  let setup = ActorSystemSetup::empty().with_setup(deployer);
  let mut system = ActorSystem::with_setup("CustomRouterLockTest", Arc::new(ChannelBoundary::new()), setup);
  let result = system.try_actor_of(Props::empty().with_from_config(FromConfig::default()), Some(PANICKING));
  assert!(matches!(result, Err(ActorCreationError::Configuration(_))), "{result:?}");
}

// `createInstanceFor` returns what a router's constructor throws, and
// `Deployer.createRouterConfig` keeps it as the cause of its own exception
// (`Deployer.scala:296-318`).
#[test]
fn a_router_factory_that_panics_refuses_the_deployment() {
  let routers = CustomRouterRegistry::new()
    .with_router(PANICKING, |_| -> Arc<dyn CustomRouterConfig> { panic!("the user's router has no class") });
  let section =
    DeploymentSection { router: RouterSelection::from_setting(PANICKING).into(), ..DeploymentSection::empty() };
  let error = Deployer::from_sections_with_routers([(format!("/{PANICKING}"), section)], &routers).unwrap_err();
  let DeployError::RouterInstantiation { cause, .. } = &error else {
    panic!("expected RouterInstantiation, not {error:?}");
  };
  assert_eq!(cause.downcast_ref::<&'static str>(), Some(&"the user's router has no class"));
}
