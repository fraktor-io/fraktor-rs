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

//! Routers and resizers of the user that return an error, on a host that
//! catches no panic, as a `no_std` host is (`Deployer.scala:296-318`,
//! `ActorRefProvider.scala:745-762`, `RoutedActorCell.scala:114-134`,
//! `Resizer.scala:295-328`).

use std::collections::VecDeque;
use std::fmt::{self, Display};
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use fraktor_actor_kernel::kernel::actor::actor_ref::ActorRef;
use fraktor_actor_kernel::kernel::actor::actor_system::ActorSystem;
use fraktor_actor_kernel::kernel::actor::deploy::{
  CustomRouterRegistry, DeployError, Deployer, DeploymentSection, RouterSelection,
};
use fraktor_actor_kernel::kernel::actor::error::{ActorCreationError, ConfigurationException};
use fraktor_actor_kernel::kernel::actor::setup::ActorSystemSetup;
use fraktor_actor_kernel::kernel::actor::supervision::{ActorError, Directive, SupervisorStrategy};
use fraktor_actor_kernel::kernel::actor::{Actor, ActorContext, Props};
use fraktor_actor_kernel::kernel::executor::ShardBoundary;
use fraktor_actor_kernel::kernel::message::{Envelope, Message};
use fraktor_actor_kernel::kernel::routing::router_config::{CustomRouterConfig, FromConfig, PoolKind, RouterConfig};
use fraktor_actor_kernel::kernel::routing::{OptimalSizeExploringResizer, Resizer, Routee, Router};
use fraktor_actor_port::{
  define_execution_host, DeadlineDecision, DeadlineJob, DeadlineTimer, ExecutionHost, PanicPayload,
};

/// A host that catches nothing.
struct NoCatchHost(AtomicU64);

impl ExecutionHost for NoCatchHost {
  fn catch(&self, body: &mut dyn FnMut()) -> Result<(), PanicPayload> {
    body();
    Ok(())
  }

  fn resume(&self, _payload: PanicPayload) -> ! {
    panic!("a host that catches nothing has nothing to raise again")
  }

  fn context_id(&self) -> Option<usize> {
    None
  }

  fn random_u64(&self) -> u64 {
    self.0.fetch_add(1, Ordering::Relaxed)
  }
}

impl DeadlineTimer for NoCatchHost {
  fn schedule_after(&self, _delay: Duration, _decide: DeadlineDecision) -> DeadlineJob {
    Box::new(|| {})
  }
}

static HOST: NoCatchHost = NoCatchHost(AtomicU64::new(0));

define_execution_host!(HOST, deadlines);

#[derive(Default)]
struct QueueBoundary(Mutex<VecDeque<Envelope>>);

impl ShardBoundary for QueueBoundary {
  fn post(&self, envelope: Envelope) {
    self.0.lock().unwrap().push_back(envelope);
  }

  fn poll(&self) -> Option<Envelope> {
    self.0.lock().unwrap().pop_front()
  }

  fn poll_within(&self, _max: Duration) -> Option<Envelope> {
    self.poll()
  }

  fn has_pending(&self) -> bool {
    !self.0.lock().unwrap().is_empty()
  }

  fn close(&self) {}
}

/// The error the user's code returns.
#[derive(Debug, PartialEq)]
struct Refusal(&'static str);

fn refusal<T>(place: &'static str) -> Result<T, ActorError> {
  Err(ActorError::custom(Refusal(place)))
}

impl Display for Refusal {
  fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
    formatter.write_str(self.0)
  }
}

struct Worker(Arc<AtomicUsize>);

impl Actor for Worker {
  fn receive(&mut self, _context: &mut ActorContext<'_>, _message: Message) -> Result<(), ActorError> {
    self.0.fetch_add(1, Ordering::Relaxed);
    Ok(())
  }
}

/// Fails in the call `fails_at` names. `resized` counts the resizes begun.
#[derive(Default)]
struct FailingResizer {
  fails_at: &'static str,
  resized: Arc<AtomicUsize>,
}

impl Resizer for FailingResizer {
  fn is_time_for_resize(&self, message_counter: u64) -> Result<bool, ActorError> {
    match (self.fails_at, message_counter) {
      | ("initial time check", 0) => refusal("initial time check"),
      | ("later resize", 0) => Ok(false),
      | _ => Ok(true),
    }
  }

  fn resize(&self, _current_routees: &[Routee]) -> Result<i32, ActorError> {
    self.resized.fetch_add(1, Ordering::Relaxed);
    match self.fails_at {
      | "initial resize" | "later resize" => refusal(self.fails_at),
      | _ => Ok(0),
    }
  }

  fn as_optimal_size_exploring(&self) -> Option<&dyn OptimalSizeExploringResizer> {
    Some(self)
  }
}

impl OptimalSizeExploringResizer for FailingResizer {
  fn report_message_count(&self, _current_routees: &[Routee], _message_counter: u64) -> Result<(), ActorError> {
    match self.fails_at {
      | "message count" => refusal("message count"),
      | _ => Ok(()),
    }
  }
}

type Created = Arc<Mutex<Option<Result<ActorRef, ActorCreationError>>>>;

/// Creates `child` when it is told to, and keeps what its children fail with.
struct Parent {
  child: Props,
  created: Created,
  failures: Arc<Mutex<Vec<&'static str>>>,
}

impl Actor for Parent {
  fn receive(&mut self, context: &mut ActorContext<'_>, _message: Message) -> Result<(), ActorError> {
    let created = context.actor_of(self.child.clone(), "router");
    *self.created.lock().unwrap() = Some(created);
    Ok(())
  }

  fn supervisor_strategy(&self) -> SupervisorStrategy {
    let failures = Arc::clone(&self.failures);
    SupervisorStrategy::one_for_one(10).with_decider(move |_, cause| {
      let place = cause.with_ref::<Refusal, _>(|refusal| refusal.0).unwrap().unwrap_or("another failure");
      failures.lock().unwrap().push(place);
      Directive::Restart
    })
  }
}

struct Outcome {
  system: ActorSystem,
  router: Result<ActorRef, ActorCreationError>,
  failures: Arc<Mutex<Vec<&'static str>>>,
}

fn create_child(setup: ActorSystemSetup, child: Props) -> Outcome {
  let mut system = ActorSystem::with_setup("RouterFailure", Arc::new(QueueBoundary::default()), setup);
  let created = Created::default();
  let failures = Arc::default();
  let parent = Props::new({
    let (created, failures) = (Arc::clone(&created), Arc::clone(&failures));
    move || Parent { child: child.clone(), created: Arc::clone(&created), failures: Arc::clone(&failures) }
  });
  let parent = system.actor_of_named(parent, "parent").unwrap();
  system.run_until_idle();
  parent.tell((), system.dead_letters());
  system.run_until_idle();
  let router = created.lock().unwrap().take().expect("the parent created the router");
  Outcome { system, router, failures }
}

fn place_of(error: &ConfigurationException) -> Option<&'static str> {
  error.with_cause_ref::<Refusal, _>(|refusal| refusal.0).unwrap()
}

fn configuration_error(outcome: Outcome) -> ConfigurationException {
  match outcome.router {
    | Err(ActorCreationError::Configuration(error)) => error,
    | other => panic!("expected a ConfigurationException, not {other:?}"),
  }
}

struct FailingRouter;

impl CustomRouterConfig for FailingRouter {
  fn create_router(&self) -> Result<Router, ActorError> {
    refusal("router creation")
  }
}

const CUSTOM: &str = "com.example.Custom";

fn custom_section() -> [(String, DeploymentSection); 1] {
  let section =
    DeploymentSection { router: RouterSelection::from_setting(CUSTOM).into(), ..DeploymentSection::empty() };
  [(String::from("/parent/router"), section)]
}

#[test]
fn an_error_of_create_router_refuses_the_creation() {
  let routers =
    CustomRouterRegistry::new().with_router(CUSTOM, |_| Arc::new(FailingRouter) as Arc<dyn CustomRouterConfig>);
  let deployer = Deployer::from_sections_with_routers(custom_section(), &routers).unwrap();
  let setup = ActorSystemSetup::empty().with_setup(deployer);
  let error = configuration_error(create_child(setup, Props::empty().with_from_config(FromConfig::default())));
  assert_eq!(place_of(&error), Some("router creation"));
  assert!(error.to_string().starts_with("configuration problem while creating"), "{error}");
}

#[test]
fn an_error_of_a_router_factory_refuses_the_deployment() {
  let routers = CustomRouterRegistry::new().with_router(CUSTOM, |_| refusal("factory"));
  let error = Deployer::from_sections_with_routers(custom_section(), &routers).unwrap_err();
  let DeployError::RouterInstantiation { selection, cause, .. } = &error else {
    panic!("expected RouterInstantiation, not {error:?}");
  };
  assert_eq!((selection.as_str(), cause.downcast_ref::<Refusal>()), (CUSTOM, Some(&Refusal("factory"))));
  assert_eq!(error, error.clone());
  let again = Deployer::from_sections_with_routers(custom_section(), &routers).unwrap_err();
  assert_ne!(error, again, "another call of the factory is another failure");
}

fn failing_pool(resizer: FailingResizer, delivered: &Arc<AtomicUsize>) -> Props {
  let delivered = Arc::clone(delivered);
  Props::new(move || Worker(Arc::clone(&delivered)))
    .with_router(RouterConfig::new(PoolKind::RoundRobin, 1).with_resizer(resizer))
}

#[test]
fn an_error_in_the_initial_resize_refuses_the_pool() {
  for fails_at in ["initial time check", "message count", "initial resize"] {
    let props = failing_pool(FailingResizer { fails_at, ..FailingResizer::default() }, &Arc::default());
    let outcome = create_child(ActorSystemSetup::empty(), props);
    assert_eq!(*outcome.failures.lock().unwrap(), [""; 0], "{fails_at}: the creation fails, not an actor");
    assert_eq!(place_of(&configuration_error(outcome)), Some(fails_at));
  }
}

// `ResizablePoolCell.resize` clears the flag in its `finally`, so the pool
// tries again with the next message.
#[test]
fn an_error_in_a_later_resize_fails_the_head_and_ends_the_resize() {
  let resized = Arc::new(AtomicUsize::new(0));
  let delivered = Arc::new(AtomicUsize::new(0));
  let resizer = FailingResizer { fails_at: "later resize", resized: Arc::clone(&resized) };
  let outcome = create_child(ActorSystemSetup::empty(), failing_pool(resizer, &delivered));
  let mut system = outcome.system;
  let router = outcome.router.expect("the pool starts");
  for sent in 1..=2 {
    router.tell("work", system.dead_letters());
    system.run_until_idle();
    assert_eq!(resized.load(Ordering::Relaxed), sent, "each message starts a resize of its own");
    assert_eq!(*outcome.failures.lock().unwrap(), vec!["later resize"; sent]);
    assert_eq!(delivered.load(Ordering::Relaxed), sent, "the message itself is routed");
  }
}
