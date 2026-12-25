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

use std::io;
use std::panic::{catch_unwind, panic_any, AssertUnwindSafe};
use std::sync::Arc;

use fraktor_actor_kernel::kernel::actor::logging::{Debug, LogClass, LogLevel, LogPublisher, Mdc, MdcValue, Warning};
use fraktor_actor_kernel::kernel::actor::supervision::SupervisorStrategy;
use fraktor_actor_kernel::kernel::actor::{Kill, Props};
use fraktor_actor_kernel::kernel::event::EventStream;
use fraktor_testkit_itf::replay::{ReplayDriver, StepView};
use quint_connect::{Driver, Result, State, Step};
use serde::Deserialize;

use super::super::FraktorSpec;
use crate::event_filter::{EventFilter, EventSinkRegistry};
use crate::tests::{assert_invariant_rejects, assert_rejects_mutants, run_mbt, MbtMutant};

const SPEC: &str = "specs/interface/event_filter_intercept_contract.qnt";
const SEED: &str = "0x2528";
const SAMPLES: usize = 32;
const STEPS: usize = 9;
const SOURCE: &str = "event-filter-mbt";
const TEXT: &str = "matching warning";

fn warning_filter() -> EventFilter {
  EventFilter::warning().with_source(SOURCE).with_message(TEXT)
}

fn publish_warning(stream: &EventStream, text: &str) {
  stream.publish(Warning::new(SOURCE.to_string(), 0, text));
}

struct PublishOnDrop(EventStream);

impl Drop for PublishOnDrop {
  fn drop(&mut self) {
    publish_warning(&self.0, TEXT);
  }
}

struct BodyAborted;

#[derive(Debug, Deserialize, PartialEq, Eq)]
struct Capture {
  armed: bool,
  before: usize,
  matched: usize,
  last: String,
}

#[derive(Debug, Deserialize, PartialEq, Eq)]
struct CaptureState {
  capture: Capture,
}

struct World {
  spec: FraktorSpec,
  registry: Arc<EventSinkRegistry>,
  ids: Vec<usize>,
  armed: bool,
  before: usize,
  last: &'static str,
}

impl World {
  fn new() -> Self {
    let spec = FraktorSpec::new("EventFilterInterceptMbt");
    let registry = spec.event_registry();
    Self { spec, registry, ids: Vec::new(), armed: false, before: 0, last: "init" }
  }

  fn matched(&self) -> usize {
    self.ids.iter().map(|id| self.registry.matched(*id)).sum()
  }

  fn mute(&mut self) {
    self.ids = vec![self.registry.arm(warning_filter()), self.registry.arm(EventFilter::typed("ActorKilledException"))];
    self.armed = true;
    self.before = 0;
    self.last = "mute";
  }

  fn unmute(&mut self) {
    for id in &self.ids {
      self.registry.disarm(*id);
    }
    self.armed = false;
    self.before = 0;
    self.last = "unmute";
  }

  fn replace_for_inner(&mut self, stream: &EventStream, abort: bool) -> Result {
    let original = self.spec.system().event_sink().expect("the spec has a sink");
    self.spec.system().set_event_sink(Arc::new(EventSinkRegistry::new()));
    let outcome = catch_unwind(AssertUnwindSafe(|| {
      warning_filter().with_occurrences(1).intercept(self.spec.system_mut(), || {
        publish_warning(stream, TEXT);
        if abort {
          panic_any(BodyAborted);
        }
      });
    }));
    self.spec.system().set_event_sink(original);
    let expected = match outcome {
      | Ok(()) => !abort,
      | Err(panic) => abort && panic.is::<BodyAborted>(),
    };
    if !expected {
      return Err(io::Error::other("the inner intercept did not finish as specified").into());
    }
    publish_warning(stream, TEXT);
    Ok(())
  }

  fn flush_logger_mailbox(&mut self) -> Result {
    let system = self.spec.system_mut();
    let parent = system.actor_of(Props::empty());
    let logger = system.downgrade().try_spawn_child(
      &parent,
      Props::empty().with_mailbox("pekko.actor.mailbox.logger-queue"),
      Some("logger"),
      SupervisorStrategy::default_strategy(),
    )?;
    system.run_until_idle();
    logger.tell(Warning::new(SOURCE.to_string(), 0, TEXT), logger.no_sender());
    system.stop(&logger);
    Ok(())
  }

  fn publish(&mut self, action: &str) -> Result {
    let stream = self.spec.system().event_stream();
    self.before = self.matched();
    self.last = match action {
      | "publishPublisher" => {
        LogPublisher::new(&stream, SOURCE, LogClass::new(0)).log(LogLevel::Warning, "matching {}", &["warning"]);
        "publisher"
      },
      | "publishDirect" => {
        publish_warning(&stream, TEXT);
        "direct"
      },
      | "publishExecutor" => {
        let actor = self.spec.system_mut().actor_of(Props::empty());
        actor.tell(Kill, actor.no_sender());
        "executor"
      },
      | "publishUnmatched" => {
        publish_warning(&stream, "unmatched warning");
        "unmatched"
      },
      | "flushLoggerMailbox" => {
        self.flush_logger_mailbox()?;
        "flushed"
      },
      | "returnInner" => {
        self.replace_for_inner(&stream, false)?;
        "return"
      },
      | "abortInner" => {
        self.replace_for_inner(&stream, true)?;
        "abort"
      },
      | "publishOnDrop" => {
        let mdc = Mdc::from([("payload".into(), MdcValue::opaque(PublishOnDrop(stream.clone())))]);
        stream.publish(Debug::new(SOURCE.to_string(), 0, "drop the diagnostic payload").with_diagnostics(mdc, None));
        "drop"
      },
      | _ => return Err(io::Error::other(format!("unexpected action {action}")).into()),
    };
    self.spec.system_mut().run_until_idle();
    Ok(())
  }
}

impl Drop for World {
  fn drop(&mut self) {
    self.spec.terminate();
  }
}

#[derive(Default)]
struct CaptureDriver(Option<World>);

impl State<CaptureDriver> for CaptureState {
  fn from_driver(driver: &CaptureDriver) -> Result<Self> {
    let world = driver.0.as_ref().ok_or_else(|| io::Error::other("intercept world has not started"))?;
    Ok(Self {
      capture: Capture {
        armed: world.armed,
        before: world.before,
        matched: world.matched(),
        last: world.last.to_string(),
      },
    })
  }
}

impl ReplayDriver for CaptureDriver {
  type State = CaptureState;

  fn step(&mut self, step: &dyn StepView) -> Result {
    let action = step.action_taken();
    if action == "init" {
      self.0 = Some(World::new());
      return Ok(());
    }
    let world = self.0.as_mut().ok_or_else(|| io::Error::other("intercept world has not started"))?;
    match action {
      | "mute" => world.mute(),
      | "unmute" => world.unmute(),
      | _ => world.publish(action)?,
    }
    Ok(())
  }

  fn observe_state(&self) -> Result<Self::State> {
    State::from_driver(self)
  }
}

impl Driver for CaptureDriver {
  type State = CaptureState;

  fn step(&mut self, step: &Step) -> Result {
    ReplayDriver::step(self, step)
  }
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn event_filter_intercept_matches_quint_spec() {
  run_mbt("event_filter_intercept", SPEC, SEED, SAMPLES, STEPS, CaptureDriver::default())
    .expect("the spec counts each matching publication while the filter is armed");
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn event_filter_intercept_rejects_wrong_publication_counts() {
  let mutants: [MbtMutant<CaptureState>; 4] = [
    MbtMutant {
      name: "event_filter_counts_sink_only",
      from: r#"publishPublisher = observe("publisher", 1)"#,
      to: r#"publishPublisher = observe("publisher", 0)"#,
      at: "publishPublisher",
      differs: |model, rust| model.capture.matched + 1 == rust.capture.matched,
    },
    MbtMutant {
      name: "event_filter_counts_executor_copy_twice",
      from: r#"publishExecutor = observe("executor", 1)"#,
      to: r#"publishExecutor = observe("executor", 2)"#,
      at: "publishExecutor",
      differs: |model, rust| model.capture.matched == rust.capture.matched + 1,
    },
    MbtMutant {
      name: "event_filter_counts_logger_mailbox_flush",
      from: r#"flushLoggerMailbox = observe("flushed", 0)"#,
      to: r#"flushLoggerMailbox = observe("flushed", 1)"#,
      at: "flushLoggerMailbox",
      differs: |model, rust| model.capture.matched == rust.capture.matched + 1,
    },
    MbtMutant {
      name: "event_filter_keeps_the_replacement_registry",
      from: r#"abortInner = all { capture.armed, observe("abort", 1) }"#,
      to: r#"abortInner = all { capture.armed, observe("abort", 0) }"#,
      at: "abortInner",
      differs: |model, rust| model.capture.matched + 1 == rust.capture.matched,
    },
  ];
  assert_rejects_mutants::<CaptureDriver>(SPEC, SEED, SAMPLES, STEPS, &mutants);
  for mutant in &mutants {
    assert_invariant_rejects(SPEC, SEED, STEPS, mutant);
  }
}
