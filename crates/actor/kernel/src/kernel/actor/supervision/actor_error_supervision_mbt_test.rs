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

//! 1:1 model-based tests replaying `specs/actor_error_supervision.qnt` directly
//! against [`run_actor_hook`], [`ActorError`], and [`FailureCause`] via
//! `quint-connect`.
//!
//! Every step invokes the real production `run_actor_hook` (with `UnwindCatcher`
//! when `hasCatcher == true` and `None` when `hasCatcher == false`), bridges
//! any failure into [`FailureCause`], inspects concrete `TypeId` via
//! [`FailureCause::is`] / [`FailureCause::with_ref`], and asserts full state
//! equality with the Quint model. Unknown actions fail the test immediately.

use alloc::{boxed::Box, format, string::String};
use core::{error::Error, fmt};

use fraktor_actor_kernel_domain::supervision::HookOutcomeResolution;
use fraktor_actor_port::supervision::{FailureCatcher, RunOutcome};
use fraktor_testkit_itf::replay::{ReplayDriver, StepView};
use quint_connect::{Driver, Result, State, Step};
use serde::Deserialize;

use crate::kernel::{
  actor::supervision::{
    describing_catcher::DescribingCatcher, run_actor_hook, ActorError, FailureDescriptions, FailureKind, HookOutcome,
  },
  sync::Arc,
  tests::{assert_rejects_mutants, pick_bool, pick_value, run_mbt, TraceMutant, UnwindCatcher},
};

use core::any;
use core::result;
use std::io;
const SPEC: &str = "../../crates/actor/kernel/specs/impl/actor_error_supervision_impl.qnt";
const SEED: &str = "0x2193";
const SAMPLES: usize = 120;
const STEPS: usize = 12;

#[derive(Debug)]
struct DomainErrorA;

impl fmt::Display for DomainErrorA {
  fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
    formatter.write_str("domainA")
  }
}

impl Error for DomainErrorA {}

#[derive(Debug)]
struct DomainErrorB;

impl fmt::Display for DomainErrorB {
  fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
    formatter.write_str("domainB")
  }
}

impl Error for DomainErrorB {}

/// A panic payload that the system lists with its text.
struct ListedPanic;

impl fmt::Display for ListedPanic {
  fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
    formatter.write_str("listed")
  }
}

/// A panic payload that no system lists.
struct UnlistedPanic;

struct PanicOverErrorCatcher;

impl FailureCatcher for PanicOverErrorCatcher {
  fn run(&self, body: &mut dyn FnMut()) -> RunOutcome {
    body();
    RunOutcome::Failed {
      message: Some(String::from("panic over error")),
      cause_type: any::type_name::<&str>(),
      payload: Some(Box::new("panic over error")),
    }
  }
}

#[derive(Debug, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "camelCase")]
struct ActorErrorSupervisionState {
  has_catcher: bool,
  last_action: String,
  last_raised_tag: String,
  last_death_pact: bool,
  last_resolution: String,
  last_cause_type: String,
  last_message_present: bool,
  error_failure_count: i64,
  panic_failure_count: i64,
  supervision_entries: i64,
}

struct ActorErrorSupervisionDriver {
  has_catcher: bool,
  last_action: &'static str,
  last_raised_tag: &'static str,
  last_death_pact: bool,
  last_resolution: &'static str,
  last_cause_type: &'static str,
  last_message_present: bool,
  error_failure_count: i64,
  panic_failure_count: i64,
  supervision_entries: i64,
}

impl Default for ActorErrorSupervisionDriver {
  fn default() -> Self {
    Self {
      has_catcher: true,
      last_action: "idle",
      last_raised_tag: "none",
      last_death_pact: false,
      last_resolution: "completed",
      last_cause_type: "none",
      last_message_present: false,
      error_failure_count: 0,
      panic_failure_count: 0,
      supervision_entries: 0,
    }
  }
}

fn resolution_label(resolution: HookOutcomeResolution) -> &'static str {
  match resolution {
    | HookOutcomeResolution::Completed => "completed",
    | HookOutcomeResolution::Panic => "panic",
    | HookOutcomeResolution::ActorError => "actorError",
    | HookOutcomeResolution::DeathPact => "deathPact",
  }
}

fn make_domain_error(tag: &str) -> Result<(ActorError, &'static str)> {
  match tag {
    | "domainA" => Ok((ActorError::from(DomainErrorA), "domainA")),
    | "domainB" => Ok((ActorError::from(DomainErrorB), "domainB")),
    | other => Err(io::Error::other(format!("unexpected error tag `{other}`")).into()),
  }
}

/// The error in which a typed actor returns a panic that it caught.
fn make_returned_panic(tag: &str) -> Result<(ActorError, &'static str)> {
  match tag {
    | "listedPanic" => Ok((ActorError::from_panic_payload(Box::new(ListedPanic)), "listedPanic")),
    | "unlistedPanic" => Ok((ActorError::from_panic_payload(Box::new(UnlistedPanic)), "unlistedPanic")),
    | other => Err(io::Error::other(format!("unexpected panic tag `{other}`")).into()),
  }
}

impl ActorErrorSupervisionDriver {
  fn record_outcome(&mut self, outcome: HookOutcome) {
    match outcome {
      | HookOutcome::Completed => {
        self.last_resolution = "completed";
        self.last_cause_type = "none";
        self.last_message_present = false;
      },
      | HookOutcome::Failed { resolution, message, cause_type, cause } => {
        self.last_resolution = resolution_label(resolution);
        self.last_message_present = message.is_some();
        self.supervision_entries += 1;
        let rebuilt = HookOutcome::Failed { resolution, message, cause_type, cause };
        let failure_cause = rebuilt.into_failure_cause(FailureKind::MessageHandling);
        self.last_cause_type = if let Some(fc) = failure_cause.as_ref() {
          if fc.is::<DomainErrorA>() {
            "domainA"
          } else if fc.is::<DomainErrorB>() {
            "domainB"
          } else if fc.is::<ListedPanic>() {
            "listedPanic"
          } else if fc.is::<UnlistedPanic>() {
            "unlistedPanic"
          } else if fc.is::<&'static str>() {
            "panic"
          } else {
            "none"
          }
        } else {
          "none"
        };
      },
    }
  }
}

impl State<ActorErrorSupervisionDriver> for ActorErrorSupervisionState {
  fn from_driver(driver: &ActorErrorSupervisionDriver) -> Result<Self> {
    Ok(Self {
      has_catcher: driver.has_catcher,
      last_action: String::from(driver.last_action),
      last_raised_tag: String::from(driver.last_raised_tag),
      last_death_pact: driver.last_death_pact,
      last_resolution: String::from(driver.last_resolution),
      last_cause_type: String::from(driver.last_cause_type),
      last_message_present: driver.last_message_present,
      error_failure_count: driver.error_failure_count,
      panic_failure_count: driver.panic_failure_count,
      supervision_entries: driver.supervision_entries,
    })
  }
}

impl ReplayDriver for ActorErrorSupervisionDriver {
  type State = ActorErrorSupervisionState;

  fn step(&mut self, step: &dyn StepView) -> Result {
    let catcher = UnwindCatcher;
    let active_catcher: Option<&dyn FailureCatcher> = if self.has_catcher { Some(&catcher) } else { None };
    match step.action_taken() {
      | "init" => *self = Self::default(),
      | "toggleCatcher" => {
        self.has_catcher = !self.has_catcher;
        self.last_action = "idle";
        self.last_raised_tag = "none";
        self.last_death_pact = false;
        self.last_resolution = "completed";
        self.last_cause_type = "none";
        self.last_message_present = false;
      },
      | "succeedStep" => {
        let dp = pick_bool(step, "dp")?;
        let outcome = run_actor_hook(active_catcher, dp, || Ok(()));
        self.last_action = "succeed";
        self.last_raised_tag = "none";
        self.last_death_pact = dp;
        self.record_outcome(outcome);
      },
      | "failByErrorStep" => {
        let tag: String = pick_value(step, "tag")?;
        let dp = pick_bool(step, "dp")?;
        let (err, label) = make_domain_error(&tag)?;
        let outcome = run_actor_hook(active_catcher, dp, || Err(err));
        self.last_action = "failByError";
        self.last_raised_tag = label;
        self.last_death_pact = dp;
        self.error_failure_count += 1;
        self.record_outcome(outcome);
      },
      | "failByPanicStep" => {
        let dp = pick_bool(step, "dp")?;
        let outcome = run_actor_hook(active_catcher, dp, || -> result::Result<(), ActorError> {
          panic!("mbt panic");
        });
        self.last_action = "failByPanic";
        self.last_raised_tag = "panic";
        self.last_death_pact = dp;
        self.panic_failure_count += 1;
        self.record_outcome(outcome);
      },
      | "failByPanicOverErrorStep" => {
        let tag: String = pick_value(step, "tag")?;
        let dp = pick_bool(step, "dp")?;
        let (err, _) = make_domain_error(&tag)?;
        let over_catcher = PanicOverErrorCatcher;
        let outcome = run_actor_hook(Some(&over_catcher), dp, || Err(err));
        self.last_action = "failByPanicOverError";
        self.last_raised_tag = "panic";
        self.last_death_pact = dp;
        self.panic_failure_count += 1;
        self.record_outcome(outcome);
      },
      | "failByReturnedPanicStep" => {
        let tag: String = pick_value(step, "tag")?;
        let dp = pick_bool(step, "dp")?;
        let (err, label) = make_returned_panic(&tag)?;
        let inner = Arc::from(Box::new(UnwindCatcher) as Box<dyn FailureCatcher>);
        let describing = DescribingCatcher::wrap(inner, FailureDescriptions::empty().with::<ListedPanic>());
        let outcome = run_actor_hook(self.has_catcher.then_some(describing.as_ref()), dp, || Err(err));
        self.last_action = "failByReturnedPanic";
        self.last_raised_tag = label;
        self.last_death_pact = dp;
        self.panic_failure_count += 1;
        self.record_outcome(outcome);
      },
      | action => {
        return Err(io::Error::other(format!("unexpected action `{action}`")).into());
      },
    }
    Ok(())
  }

  fn observe_state(&self) -> Result<Self::State> {
    State::from_driver(self)
  }
}

impl Driver for ActorErrorSupervisionDriver {
  type State = ActorErrorSupervisionState;

  fn step(&mut self, step: &Step) -> Result {
    ReplayDriver::step(self, step)
  }
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn actor_error_supervision_matches_quint_spec() {
  run_mbt(
    stringify!(actor_error_supervision_matches_quint_spec),
    SPEC,
    None,
    SEED,
    SAMPLES,
    STEPS,
    ActorErrorSupervisionDriver::default(),
  );
}

type Mutant = TraceMutant<'static, ActorErrorSupervisionState>;

fn no_catcher_drops_actor_error_differs(model: &ActorErrorSupervisionState, rust: &ActorErrorSupervisionState) -> bool {
  model.last_action == "failByError"
    && !model.has_catcher
    && model.last_resolution == "completed"
    && rust.last_resolution != "completed"
    && model.supervision_entries + 1 == rust.supervision_entries
}

fn actor_error_loses_type_id_differs(model: &ActorErrorSupervisionState, rust: &ActorErrorSupervisionState) -> bool {
  model.last_action == "failByError"
    && model.last_resolution == rust.last_resolution
    && model.supervision_entries == rust.supervision_entries
    && model.last_cause_type == "none"
    && rust.last_cause_type == model.last_raised_tag
}

fn returned_panic_stays_an_error_differs(
  model: &ActorErrorSupervisionState,
  rust: &ActorErrorSupervisionState,
) -> bool {
  let loses_the_text =
    model.last_raised_tag == "listedPanic" && !model.last_message_present && rust.last_message_present;
  let is_no_panic = model.last_resolution == "actorError" && rust.last_resolution == "panic";
  model.last_action == "failByReturnedPanic"
    && model.has_catcher
    && model.last_cause_type == rust.last_cause_type
    && model.supervision_entries == rust.supervision_entries
    && (loses_the_text || is_no_panic)
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn actor_error_supervision_rejects_each_mutant() {
  assert_rejects_mutants(
    stringify!(actor_error_supervision_matches_quint_spec),
    SPEC,
    None,
    (SEED, SAMPLES, STEPS),
    &[
      Mutant {
        name: "no-catcher-drops-actor-error",
        from: "initWith(\"fixed\")",
        to: "initWith(\"noCatcherDropsActorError\")",
        differs: no_catcher_drops_actor_error_differs,
      },
      Mutant {
        name: "actor-error-loses-type-id",
        from: "initWith(\"fixed\")",
        to: "initWith(\"actorErrorLosesTypeId\")",
        differs: actor_error_loses_type_id_differs,
      },
      Mutant {
        name: "returned-panic-stays-an-error",
        from: "initWith(\"fixed\")",
        to: "initWith(\"returnedPanicStaysAnError\")",
        differs: returned_panic_stays_an_error_differs,
      },
    ],
    ActorErrorSupervisionDriver::default,
  );
}
