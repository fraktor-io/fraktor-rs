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

use core::fmt;
use std::sync::Arc;

use fraktor_actor_kernel::kernel::actor::actor_ref::ActorRef;
use fraktor_actor_kernel::kernel::actor::dead_letter::DeadLetter;
use fraktor_actor_kernel::kernel::actor::logging;
use fraktor_actor_kernel::kernel::event::EventClass;
use fraktor_testkit_itf::replay::{ReplayDriver, StepView};
use quint_connect::{Driver, Result, State, Step};
use serde::Deserialize;

use super::super::FraktorSpec;
use crate::event_filter::{EventFilter, EventSinkRegistry};
use crate::tests::{assert_rejected_as_named, pick, run_mbt, Mutant};

use std::io;
const SPEC: &str = "specs/interface/dead_letter_warning_subscription_contract.qnt";
const SEED: &str = "0x865";
const SAMPLES: usize = 48;
const STEPS: usize = 9;
const FILTER_SOURCE: &str = "event-filter-mbt";

struct AnError;

impl fmt::Debug for AnError {
  fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
    formatter.write_str("AnError")
  }
}

struct AnotherError;

impl fmt::Debug for AnotherError {
  fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
    formatter.write_str("AnotherError")
  }
}

#[derive(Debug, Default, Deserialize, PartialEq, Eq)]
#[serde(tag = "tag")]
enum Phase {
  #[default]
  BeforeStart,
  Listening,
  Stopped,
}

#[derive(Clone, Copy, Debug, Default, Deserialize, PartialEq, Eq)]
#[serde(tag = "tag")]
enum FilterKind {
  #[default]
  NoFilter,
  ClassicError,
  TypedAnError,
  NoCauseError,
  ClassicWarning,
}

#[derive(Clone, Copy, Debug, Default, Deserialize, PartialEq, Eq)]
#[serde(tag = "tag")]
enum EventKind {
  #[default]
  NoEvent,
  ErrorNoCause,
  ErrorAnError,
  ErrorAnotherError,
  WarningNoCause,
  WarningAnError,
}

#[derive(Debug, Default, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
struct Subscription {
  phase: Phase,
  direct_sent: usize,
  routed_sent: usize,
  direct_warnings: usize,
  routed_warnings: usize,
  removed: bool,
  active_filter: FilterKind,
  last_event: EventKind,
  last_matched: bool,
  filter_matched: usize,
  filter_passed: usize,
}

#[derive(Debug, Default, Deserialize, PartialEq, Eq)]
struct SubscriptionState {
  subscription: Subscription,
}

struct World {
  spec: FraktorSpec,
  listener: ActorRef,
  registry: Arc<EventSinkRegistry>,
  direct_filter: usize,
  routed_filter: usize,
  direct_sent: usize,
  routed_sent: usize,
  removed: bool,
  active_filter: FilterKind,
  active_filter_id: Option<usize>,
  last_event: EventKind,
  last_matched: bool,
  filter_matched: usize,
  filter_passed: usize,
}

impl World {
  fn new() -> Self {
    let spec = FraktorSpec::new("DeadLetterWarningSubscriptionMbt");
    let listener_path =
      spec.system().dead_letters().path().parent().with_child("system").with_child("TestkitDeadLetterListener");
    let listener = spec.system().resolve_actor_ref(&listener_path);
    let registry = spec.event_registry();
    let direct_filter = registry.arm(EventFilter::warning().with_message("received dead letter: direct"));
    let routed_filter = registry.arm(EventFilter::warning().with_message("received dead letter: routed"));
    registry.arm(EventFilter::info());
    Self {
      spec,
      listener,
      registry,
      direct_filter,
      routed_filter,
      direct_sent: 0,
      routed_sent: 0,
      removed: false,
      active_filter: FilterKind::NoFilter,
      active_filter_id: None,
      last_event: EventKind::NoEvent,
      last_matched: false,
      filter_matched: 0,
      filter_passed: 0,
    }
  }

  fn publish_direct(&self) {
    let dead_letters = self.spec.system().dead_letters();
    self.spec.system().event_stream().publish(DeadLetter::new("direct", dead_letters.clone(), dead_letters));
  }

  fn publish_routed(&self) {
    let dead_letters = self.spec.system().dead_letters();
    dead_letters.tell("routed", dead_letters.clone());
  }

  fn arm_filter(&mut self, kind: FilterKind) {
    if let Some(id) = self.active_filter_id.take() {
      self.registry.disarm(id);
    }
    let filter = match kind {
      | FilterKind::NoFilter => return,
      | FilterKind::ClassicError => EventFilter::error().with_source(FILTER_SOURCE),
      | FilterKind::TypedAnError => EventFilter::typed("AnError").with_source(FILTER_SOURCE),
      | FilterKind::NoCauseError => EventFilter::typed(logging::Error::NO_CAUSE_NAME).with_source(FILTER_SOURCE),
      | FilterKind::ClassicWarning => EventFilter::warning().with_source(FILTER_SOURCE),
    };
    self.active_filter_id = Some(self.registry.arm(filter));
    self.active_filter = kind;
    self.last_event = EventKind::NoEvent;
    self.last_matched = false;
  }

  fn disarm_filter(&mut self) {
    if let Some(id) = self.active_filter_id.take() {
      self.registry.disarm(id);
    }
    self.active_filter = FilterKind::NoFilter;
    self.last_event = EventKind::NoEvent;
    self.last_matched = false;
  }

  fn publish_log_event(&mut self, kind: EventKind) {
    let before = self.active_filter_id.map(|id| self.registry.matched(id)).unwrap_or(0);
    let source = FILTER_SOURCE.to_string();
    let stream = self.spec.system().event_stream();
    match kind {
      | EventKind::NoEvent => return,
      | EventKind::ErrorNoCause => {
        let event = logging::Error::new(source, 3, "this is an error");
        stream.publish(event);
      },
      | EventKind::ErrorAnError => {
        let event = logging::Error::with_cause(AnError, source, 3, "this is an error");
        stream.publish(event);
      },
      | EventKind::ErrorAnotherError => {
        let event = logging::Error::with_cause(AnotherError, source, 3, "this is an error");
        stream.publish(event);
      },
      | EventKind::WarningNoCause => {
        let event = logging::Warning::new(source, 3, "this is a warning");
        stream.publish(event);
      },
      | EventKind::WarningAnError => {
        let event = logging::Warning::with_cause(AnError, source, 3, "this is a warning", logging::empty_mdc());
        stream.publish(event);
      },
    }
    let after = self.active_filter_id.map(|id| self.registry.matched(id)).unwrap_or(0);
    let matched = after > before;
    self.last_event = kind;
    self.last_matched = matched;
    if matched {
      self.filter_matched += 1;
    } else {
      self.filter_passed += 1;
    }
  }

  fn stop(&mut self) {
    self.spec.system_mut().stop(&self.listener);
    self.spec.system_mut().run_until_idle();
    self.removed =
      !self.spec.system().event_stream().unsubscribe(Some(self.listener.clone()), EventClass::of::<DeadLetter>());
  }
}

#[derive(Default)]
struct SubscriptionDriver {
  world: Option<World>,
}

impl State<SubscriptionDriver> for SubscriptionState {
  fn from_driver(driver: &SubscriptionDriver) -> Result<Self> {
    let Some(world) = &driver.world else {
      return Ok(Self::default());
    };
    let phase =
      if world.spec.system().is_actor_terminated(&world.listener) { Phase::Stopped } else { Phase::Listening };
    Ok(Self {
      subscription: Subscription {
        phase,
        direct_sent: world.direct_sent,
        routed_sent: world.routed_sent,
        direct_warnings: world.registry.matched(world.direct_filter),
        routed_warnings: world.registry.matched(world.routed_filter),
        removed: world.removed,
        active_filter: world.active_filter,
        last_event: world.last_event,
        last_matched: world.last_matched,
        filter_matched: world.filter_matched,
        filter_passed: world.filter_passed,
      },
    })
  }
}

impl ReplayDriver for SubscriptionDriver {
  type State = SubscriptionState;

  fn step(&mut self, step: &dyn StepView) -> Result {
    match step.action_taken() {
      | "init" => self.world = None,
      | "start" => self.world = Some(World::new()),
      | action => {
        let world = self.world.as_mut().ok_or_else(|| io::Error::other("system has not started"))?;
        match action {
          | "publishDirect" => {
            world.publish_direct();
            world.direct_sent += 1;
          },
          | "publishRouted" => {
            world.publish_routed();
            world.routed_sent += 1;
          },
          | "armFilter" => world.arm_filter(pick(step, "filterKind")?),
          | "disarmFilter" => world.disarm_filter(),
          | "publishLogEvent" => world.publish_log_event(pick(step, "eventKind")?),
          | "stop" => world.stop(),
          | "publishAfterStop" => {
            world.publish_direct();
            world.publish_routed();
          },
          | action => return Err(io::Error::other(format!("unexpected action {action}")).into()),
        }
        world.spec.system_mut().run_until_idle();
      },
    }
    Ok(())
  }

  fn observe_state(&self) -> Result<Self::State> {
    State::from_driver(self)
  }
}

impl Driver for SubscriptionDriver {
  type State = SubscriptionState;

  fn step(&mut self, step: &Step) -> Result {
    ReplayDriver::step(self, step)
  }
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn dead_letter_warning_subscription_matches_quint_spec() {
  run_mbt("dead_letter_warning_subscription", SPEC, SEED, SAMPLES, STEPS, SubscriptionDriver::default())
    .expect("the listener follows the subscription lifecycle");
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn rust_rejects_traces_that_skip_direct_dead_letter_warnings() {
  let legacy = Mutant::new(
    "kernel_only_dead_letter_warnings",
    SPEC,
    "directWarnings: subscription.directWarnings + 1,",
    "directWarnings: subscription.directWarnings,",
  );
  // The real listener warns about direct event stream publications (#979).
  assert_rejected_as_named(
    "kernel_only_dead_letter_warnings",
    SubscriptionDriver::default(),
    |model, rust| model.subscription.direct_warnings != rust.subscription.direct_warnings,
    |observed| run_mbt("kernel_only_dead_letter_warnings", legacy.spec(), SEED, SAMPLES, STEPS, observed),
  );
}
