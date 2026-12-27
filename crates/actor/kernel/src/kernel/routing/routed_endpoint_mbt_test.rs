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

//! Model-based tests that replay `specs/router_select_reentry.qnt` traces
//! against [`RoutedEndpoint`](super::super::RoutedEndpoint) via
//! `quint-connect` (#1365).
//!
//! The driver builds an endpoint over the head mailbox of a live actor and
//! routes through it directly. Its routing logic is the model's user code:
//! each selection reports whether the endpoint's lock is held and, when it
//! is free and the step asks for it, routes one more message through the
//! same endpoint. The added routees report whether the lock is held during
//! delivery and destruction. Removal matches an actor reference with an
//! inert endpoint so the replaced router can release the last live endpoint.

use alloc::{format, vec::Vec};

use fraktor_testkit_itf::replay::{ReplayDriver, StepView};
use portable_atomic::{AtomicBool, AtomicUsize, Ordering};
use quint_connect::{Driver, Result, State, Step};
use serde::Deserialize;

use super::super::RoutedEndpoint;
use crate::kernel::routing::selection::SelectedRoutee;
use crate::kernel::{
  actor::actor_ref::{next_actor_ref, ActorRef},
  actor::actor_system::ActorSystem,
  actor::{dead_letter::DeadLetter, Actor, ActorContext, Props},
  event::EventClass,
  executor::FunctionBoundary,
  message::Message,
  routing::{Broadcast, CustomRoutee, Routee, Router, RoutingLogic},
  sync::{Arc, Weak},
  tests::{assert_rejects_mutants, pick_bool, run_mbt, ChannelBoundary, TraceMutant},
};

use crate::kernel::actor::supervision::ActorError;
use core::result;
use std::io;
const SPEC: &str = "../../crates/actor/kernel/specs/impl/router_select_reentry_impl.qnt";

/// What the user code observed, shared by the logic and the routees.
#[derive(Default)]
struct Observed {
  endpoint: spin::Mutex<Option<Weak<RoutedEndpoint>>>,
  holds_lock: AtomicBool,
  reenter: AtomicBool,
  nested_routed: AtomicBool,
  delivered: AtomicUsize,
  dead_letters: AtomicUsize,
  dropped: AtomicUsize,
}

impl Observed {
  /// Records whether the endpoint's lock is held, and returns the endpoint
  /// when it is free.
  fn check_lock(&self) -> Option<Arc<RoutedEndpoint>> {
    let endpoint = self.endpoint.lock().as_ref().and_then(Weak::upgrade)?;
    let held = endpoint.router.try_with(|_| ()).is_none();
    self.holds_lock.store(held, Ordering::SeqCst);
    (!held).then_some(endpoint)
  }
}

struct Recording(Arc<Observed>);

impl CustomRoutee for Recording {
  fn send(&self, _message: Message, _sender: ActorRef) {
    self.0.delivered.fetch_add(1, Ordering::SeqCst);
  }
}

/// Marker message telling [`Selecting`] to return [`SelectedRoutee::None`].
#[derive(Clone, Copy)]
struct NoRouteeTrigger;

/// A probe owned by a routee's delivery handler.
struct Dropping(Arc<Observed>);

impl Dropping {
  fn record_delivery(&self) {
    let _endpoint = self.0.check_lock();
    self.0.delivered.fetch_add(1, Ordering::SeqCst);
  }
}

impl Drop for Dropping {
  fn drop(&mut self) {
    // The endpoint is gone when the driver tears the replay down.
    if self.0.endpoint.lock().as_ref().and_then(Weak::upgrade).is_some() {
      let _endpoint = self.0.check_lock();
      self.0.dropped.fetch_add(1, Ordering::SeqCst);
    }
  }
}

struct Selecting {
  observed: Arc<Observed>,
  recording: Routee,
  sender: ActorRef,
}

impl RoutingLogic for Selecting {
  fn select<'a>(&self, message: &Message, _routees: &'a [Routee]) -> SelectedRoutee<'a> {
    let endpoint = self.observed.check_lock();
    if message.is::<NoRouteeTrigger>() {
      return SelectedRoutee::None;
    }
    if let Some(endpoint) = endpoint {
      if self.observed.reenter.swap(false, Ordering::SeqCst) {
        self.observed.nested_routed.store(true, Ordering::SeqCst);
        endpoint.route_message(Message::new(()), self.sender.clone());
      }
    }
    SelectedRoutee::Owned(self.recording.clone())
  }
}

struct Idle;

impl Actor for Idle {
  fn receive(&mut self, _context: &mut ActorContext<'_>, _message: Message) -> result::Result<(), ActorError> {
    Ok(())
  }
}

struct DeadLetterCounter(Arc<Observed>);

impl Actor for DeadLetterCounter {
  fn receive(&mut self, _context: &mut ActorContext<'_>, message: Message) -> result::Result<(), ActorError> {
    if message.is::<DeadLetter>() {
      self.0.dead_letters.fetch_add(1, Ordering::SeqCst);
    }
    Ok(())
  }
}

struct Fixture {
  system: ActorSystem,
  endpoint: Arc<RoutedEndpoint>,
  observed: Arc<Observed>,
}

impl Fixture {
  fn new() -> Self {
    let mut system = ActorSystem::new("RouterSelectReentry", Arc::new(ChannelBoundary::new()));
    let head = system.actor_of(Props::new(|| Idle));
    let observed = Arc::new(Observed::default());
    let counter_observed = Arc::clone(&observed);
    let dead_letter_listener = system.actor_of(Props::new(move || DeadLetterCounter(Arc::clone(&counter_observed))));
    assert!(
      system.event_stream().subscribe(Some(dead_letter_listener), EventClass::of::<DeadLetter>()),
      "dead-letter listener subscribes"
    );
    system.run_until_idle();
    let mailbox = Arc::clone(head.mailbox_endpoint().expect("an actor has a mailbox"));
    let logic = Selecting {
      observed: Arc::clone(&observed),
      recording: Routee::Custom(Arc::new(Recording(Arc::clone(&observed)))),
      sender: system.dead_letters(),
    };
    let endpoint =
      Arc::new(RoutedEndpoint::new(mailbox, Router::new(Arc::new(logic), Vec::new()), system.dead_letters()));
    *observed.endpoint.lock() = Some(Arc::downgrade(&endpoint));
    Self { system, endpoint, observed }
  }
}

#[derive(Debug, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "camelCase")]
struct EndpointState {
  routees: usize,
  delivered: usize,
  dead_letters: usize,
  dropped: usize,
  holds_lock: bool,
  nested_routed: bool,
}

#[derive(Default)]
struct EndpointDriver {
  fixture: Option<Fixture>,
}

impl EndpointDriver {
  fn fixture(&self) -> Result<&Fixture> {
    self.fixture.as_ref().ok_or_else(|| io::Error::other("a step before init").into())
  }
}

impl State<EndpointDriver> for EndpointState {
  fn from_driver(driver: &EndpointDriver) -> Result<Self> {
    let fixture = driver.fixture()?;
    if fixture.endpoint.router.try_with(|_| ()).is_none() {
      return Err(io::Error::other("the endpoint's lock is held between steps").into());
    }
    let observed = &fixture.observed;
    Ok(Self {
      routees: fixture.endpoint.routees().len(),
      delivered: observed.delivered.load(Ordering::SeqCst),
      dead_letters: observed.dead_letters.load(Ordering::SeqCst),
      dropped: observed.dropped.load(Ordering::SeqCst),
      holds_lock: observed.holds_lock.load(Ordering::SeqCst),
      nested_routed: observed.nested_routed.load(Ordering::SeqCst),
    })
  }
}

impl ReplayDriver for EndpointDriver {
  type State = EndpointState;

  fn step(&mut self, step: &dyn StepView) -> Result {
    match step.action_taken() {
      | "init" => {
        self.fixture = None;
        self.fixture = Some(Fixture::new());
        Ok(())
      },
      | "route" => {
        let fixture = self.fixture()?;
        let reenter = pick_bool(step, "reenter")?;
        fixture.observed.reenter.store(reenter, Ordering::SeqCst);
        fixture.observed.nested_routed.store(false, Ordering::SeqCst);
        fixture.endpoint.route_message(Message::new(()), fixture.system.dead_letters());
        Ok(())
      },
      | "routeNoRoutee" => {
        let fixture = self.fixture.as_mut().ok_or_else(|| io::Error::other("a step before init"))?;
        fixture.observed.reenter.store(false, Ordering::SeqCst);
        fixture.endpoint.route_message(Message::new(NoRouteeTrigger), fixture.system.dead_letters());
        fixture.system.run_until_idle();
        Ok(())
      },
      | "broadcast" => {
        let fixture = self.fixture.as_mut().ok_or_else(|| io::Error::other("a step before init"))?;
        fixture.endpoint.route_message(Message::new(Broadcast(Message::new(()))), fixture.system.dead_letters());
        fixture.system.run_until_idle();
        Ok(())
      },
      | "addRoutee" => {
        let fixture = self.fixture()?;
        let probe = Dropping(Arc::clone(&fixture.observed));
        let boundary = FunctionBoundary::new(Arc::new(move |_: &ActorRef, _: Message| probe.record_delivery()));
        let path = fixture.system.dead_letters().path().parent().with_child("routee");
        fixture.endpoint.add_routee(Routee::ActorRef(next_actor_ref(path, Arc::new(boundary))));
        Ok(())
      },
      | "removeRoutee" => {
        let fixture = self.fixture()?;
        let routees = fixture.endpoint.routees();
        let Some(Routee::ActorRef(routee)) = routees.first() else {
          return Err(io::Error::other("removeRoutee requires an actor routee").into());
        };
        let weak_routee = routee.downgrade();
        let target = Routee::ActorRef(weak_routee.unreachable());
        drop(routees);
        fixture.endpoint.remove_routee(&target);
        assert!(weak_routee.upgrade().is_none(), "the removed routee's endpoint is released");
        Ok(())
      },
      | "clearRoutees" => {
        self.fixture()?.endpoint.set_routees(Vec::new());
        Ok(())
      },
      | other => Err(io::Error::other(format!("unexpected endpoint action `{other}`")).into()),
    }
  }

  fn observe_state(&self) -> Result<Self::State> {
    State::from_driver(self)
  }
}

impl Driver for EndpointDriver {
  type State = EndpointState;

  fn step(&mut self, step: &Step) -> Result {
    ReplayDriver::step(self, step)
  }
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn router_select_reentry_mbt() {
  run_mbt("router_select_reentry_mbt", SPEC, None, "0x1365", 50, 10, EndpointDriver::default());
}

type Mutant = TraceMutant<'static, EndpointState>;

// Negative controls: each mutant states a broken endpoint, and the real
// endpoint rejects its traces at the first state that differs.
#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn router_select_reentry_mbt_rejects_each_mutant() {
  assert_rejects_mutants(
    "router_select_reentry_mbt",
    SPEC,
    None,
    ("0x1365", 50, 10),
    &[
      // The endpoint before #1365: the routing logic selects under the lock,
      // and a send to the same router from it never returns.
      Mutant {
        name: "select-under-the-lock",
        from: "    holdsLock' = false,\n    nestedRouted' = reenter,",
        to: "    holdsLock' = true,\n    nestedRouted' = reenter,",
        differs: |model, rust| model.holds_lock != rust.holds_lock,
      },
      // The endpoint before #1365 also dropped the router it replaced under
      // the lock, and with it the last reference to each cleared routee.
      Mutant {
        name: "drop-under-the-lock",
        from: "    holdsLock' = false,\n    dropped' = dropped + routees,",
        to: "    holdsLock' = true,\n    dropped' = dropped + routees,",
        differs: |model, rust| model.holds_lock != rust.holds_lock,
      },
      // A send from inside a selection is lost.
      Mutant {
        name: "nested-send-lost",
        from:
          "    holdsLock' = false,\n    nestedRouted' = reenter,\n    delivered' = delivered + (if (reenter) 2 else 1),",
        to: "    holdsLock' = false,\n    nestedRouted' = reenter,\n    delivered' = delivered + 1,",
        differs: |model, rust| model.delivered != rust.delivered,
      },
      // NoRoutee silently drops instead of forwarding to dead letters.
      Mutant {
        name: "no-routee-silent-drop",
        from: "    holdsLock' = false,\n    deadLetters' = deadLetters + 1,",
        to: "    holdsLock' = false,\n    deadLetters' = deadLetters,",
        differs: |model, rust| model.dead_letters != rust.dead_letters,
      },
      // Broadcast delivers nothing even when routees exist.
      Mutant {
        name: "broadcast-drops-all",
        from: "    delivered' = delivered + routees,",
        to: "    delivered' = delivered,",
        differs: |model, rust| model.delivered != rust.delivered,
      },
    ],
    EndpointDriver::default,
  );
}
