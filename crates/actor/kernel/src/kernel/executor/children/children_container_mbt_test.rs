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

//! `quint-connect` replay of `crates/actor/kernel/specs/impl/children_container_impl.qnt`
//! against a real per-parent [`ChildrenHub`] (#2440).

use alloc::collections::{BTreeMap, BTreeSet};
use alloc::format;
use alloc::string::{String, ToString};
use std::io;

use fraktor_actor_kernel_domain::actor::Address;
use fraktor_actor_kernel_domain::supervision::RestartHistory;
use fraktor_testkit_itf::replay::{ReplayConfig, ReplayDriver, StepView};
use quint_connect::{Config as DriverConfig, Driver, Result as ReplayResult, State, Step};
use serde::Deserialize;

use super::super::{ChildRecord, ChildrenHub, ReserveError, ReservedName, WaitReason};
use crate::kernel::actor::actor_path::{ActorPath, RootActorPath};
use crate::kernel::actor::actor_ref::{next_actor_ref, ActorRef, UidSelector};
use crate::kernel::actor::supervision::SupervisorStrategy;
use crate::kernel::executor::FunctionBoundary;
use crate::kernel::message::Message;
use crate::kernel::sync::{Arc, SpinLockFactory};
use crate::kernel::tests::{assert_rejects_mutants_at, pick_value, run_mbt, TraceMutant};

const SPEC: &str = "../../crates/actor/kernel/specs/impl/children_container_impl.qnt";
const SEED: &str = "0x2440";
const SAMPLES: usize = 300;
const STEPS: usize = 12;

#[derive(Clone, Copy, Debug, PartialEq, Eq, Deserialize)]
#[serde(tag = "tag")]
enum Slot {
  Empty,
  Reserved,
  Noted,
  Visible,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Deserialize)]
#[serde(tag = "tag")]
enum WaitKind {
  NoWait,
  WaitCreation,
  WaitRecreation,
  WaitTermination,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Deserialize)]
#[serde(tag = "tag")]
enum Outcome {
  Ok,
  NameTaken,
  RefusedTerminating,
  WaitCompleted,
  NoOp,
}

#[derive(Clone, Debug, PartialEq, Eq, Deserialize)]
struct ModelState {
  slots: BTreeMap<String, Slot>,
  dying: BTreeSet<String>,
  wait: WaitKind,
  terminated: bool,
  #[serde(rename = "fnRefs")]
  fn_refs: BTreeSet<String>,
  #[serde(rename = "fnClosed")]
  fn_closed: bool,
  #[serde(rename = "lastOutcome")]
  last_outcome: Outcome,
}

struct ContainerDriver {
  hub: Arc<ChildrenHub>,
  parent_path: ActorPath,
  strategy: SupervisorStrategy,
  reserved: BTreeMap<String, ReservedName>,
  children: BTreeMap<String, ActorRef>,
  fn_refs: BTreeMap<String, ActorRef>,
  last_outcome: Outcome,
}

impl ContainerDriver {
  fn new() -> Self {
    let parent_path = ActorPath::from_root(RootActorPath::new(Address::new("pekko", "ChildrenMbt"))).with_child("user");
    Self {
      hub: Arc::new(ChildrenHub::new(&SpinLockFactory)),
      parent_path,
      strategy: SupervisorStrategy::default_strategy(),
      reserved: BTreeMap::new(),
      children: BTreeMap::new(),
      fn_refs: BTreeMap::new(),
      last_outcome: Outcome::Ok,
    }
  }

  fn handle(&self, name: &str) -> ActorRef {
    next_actor_ref(
      self.parent_path.with_child(name),
      Arc::new(FunctionBoundary::new(Arc::new(|_: &ActorRef, _: Message| {}))),
    )
  }

  fn slot_of(&self, name: &str) -> Slot {
    if self.hub.child(name).is_some() {
      Slot::Visible
    } else if self.hub.installed_child(name).is_some() {
      Slot::Noted
    } else if self.hub.has_child_name(name) {
      Slot::Reserved
    } else {
      Slot::Empty
    }
  }

  fn wait_kind(&self) -> WaitKind {
    if self.hub.state.with(|s| s.is_terminated_final()) {
      return WaitKind::NoWait;
    }
    if self.hub.is_terminating() {
      return WaitKind::WaitTermination;
    }
    if self.hub.waits_for_children() {
      return WaitKind::WaitCreation;
    }
    WaitKind::NoWait
  }

  fn assert_single_child_precedence(&self, name: &str) -> ReplayResult {
    let picked = self.hub.get_single_child(true, name, UidSelector::ANY);
    let expected = if self.hub.state.with(|s| s.is_terminated_final()) {
      None
    } else if let Some(cell) = self.hub.child(name) {
      Some(cell)
    } else {
      self.fn_refs.get(name).cloned()
    };
    if picked != expected {
      return Err(
        io::Error::other(format!("get_single_child({name}) mismatch: got {picked:?}, want {expected:?}")).into(),
      );
    }
    Ok(())
  }
}

impl State<ContainerDriver> for ModelState {
  fn from_driver(driver: &ContainerDriver) -> ReplayResult<Self> {
    let mut slots = BTreeMap::new();
    for name in ["a", "b"] {
      driver.assert_single_child_precedence(name)?;
      slots.insert(name.to_string(), driver.slot_of(name));
    }
    let dying: BTreeSet<String> =
      driver.hub.dying_children_for_test().into_iter().map(|child| child.path().name().to_string()).collect();
    let fn_refs: BTreeSet<String> =
      driver.hub.state.with(|s| s.function_refs.values().flatten().map(|r| r.path().name().to_string()).collect());
    Ok(Self {
      slots,
      dying,
      wait: driver.wait_kind(),
      terminated: driver.hub.state.with(|s| s.is_terminated_final()),
      fn_refs,
      fn_closed: driver.hub.is_function_ref_registration_closed(),
      last_outcome: driver.last_outcome,
    })
  }
}

impl ReplayDriver for ContainerDriver {
  type State = ModelState;

  fn config() -> ReplayConfig {
    ReplayConfig::from(DriverConfig { state: &["now"], nondet: &[] })
  }

  fn step(&mut self, step: &dyn StepView) -> ReplayResult {
    match step.action_taken() {
      | "init" => *self = Self::new(),
      | "reserveAny" => {
        let name: String = pick_value(step, "name")?;
        match self.hub.reserve_child(self.parent_path.with_child(&name)) {
          | Ok(token) => {
            self.reserved.insert(name, token);
            self.last_outcome = Outcome::Ok;
          },
          | Err(ReserveError::NameTaken(_)) => self.last_outcome = Outcome::NameTaken,
          | Err(ReserveError::Terminating) => self.last_outcome = Outcome::RefusedTerminating,
        }
      },
      | "unreserveAny" => {
        let name: String = pick_value(step, "name")?;
        self.last_outcome = if self.reserved.remove(&name).is_some() { Outcome::Ok } else { Outcome::NoOp };
      },
      | "commitNotedAny" | "commitReadyAny" => {
        let name: String = pick_value(step, "name")?;
        let ready = step.action_taken() == "commitReadyAny";
        if let Some(token) = self.reserved.remove(&name) {
          let child = self.handle(&name);
          let record = ChildRecord { child: child.clone(), history: RestartHistory::new(), spawn_strategy: None };
          match self.hub.commit_reserved_child(token, record, &self.strategy, ready) {
            | Ok(()) => {
              self.children.insert(name, child);
              self.last_outcome = Outcome::Ok;
            },
            | Err(refused) => {
              drop(refused);
              self.last_outcome = Outcome::NoOp;
            },
          }
        } else {
          self.last_outcome = Outcome::NoOp;
        }
      },
      | "initChildAny" => {
        let name: String = pick_value(step, "name")?;
        let promoted = self.children.get(&name).is_some_and(|child| self.hub.init_child(child));
        self.last_outcome = if promoted { Outcome::Ok } else { Outcome::NoOp };
      },
      | "markDyingAny" => {
        let name: String = pick_value(step, "name")?;
        if let Some(child) = self.children.get(&name) {
          self.hub.mark_dying(child);
          self.last_outcome = Outcome::Ok;
        } else {
          self.last_outcome = Outcome::NoOp;
        }
      },
      | "beginStopForCreation" | "beginStopForTermination" => {
        if self.hub.state.with(|s| s.is_terminated_final()) {
          self.last_outcome = Outcome::NoOp;
        } else {
          let wait_reason = if step.action_taken() == "beginStopForTermination" {
            WaitReason::Termination
          } else {
            WaitReason::Creation
          };
          drop(self.hub.begin_stop_children(wait_reason));
          self.last_outcome = Outcome::Ok;
        }
      },
      | "removeChildAny" => {
        let name: String = pick_value(step, "name")?;
        if let Some(child) = self.children.remove(&name) {
          match self.hub.remove_child(&child) {
            | Some((_, Some(_), _)) => {
              if self.hub.state.with(|s| s.is_terminated_final()) {
                self.reserved.clear();
                self.children.clear();
              }
              self.last_outcome = Outcome::WaitCompleted;
            },
            | Some((_, None, _)) => self.last_outcome = Outcome::Ok,
            | None => self.last_outcome = Outcome::NoOp,
          }
        } else {
          self.last_outcome = Outcome::NoOp;
        }
      },
      | "addFunctionRefAny" => {
        let name: String = pick_value(step, "name")?;
        if self.fn_refs.contains_key(&name) {
          self.last_outcome = Outcome::NoOp;
        } else {
          let reference = self.handle(&name);
          match self.hub.add_function_ref(reference.clone()) {
            | Ok(()) => {
              self.fn_refs.insert(name, reference);
              self.last_outcome = Outcome::Ok;
            },
            | Err(_) => self.last_outcome = Outcome::NoOp,
          }
        }
      },
      | "removeFunctionRefAny" => {
        let name: String = pick_value(step, "name")?;
        if let Some(reference) = self.fn_refs.remove(&name) {
          self.last_outcome = if self.hub.remove_function_ref(&reference) { Outcome::Ok } else { Outcome::NoOp };
        } else {
          self.last_outcome = Outcome::NoOp;
        }
      },
      | "clearOnTerminate" => {
        self.reserved.clear();
        self.children.clear();
        self.fn_refs.clear();
        drop(self.hub.clear_on_terminate());
        self.last_outcome = Outcome::Ok;
      },
      | other => return Err(io::Error::other(format!("unexpected action `{other}`")).into()),
    }
    Ok(())
  }

  fn observe_state(&self) -> ReplayResult<Self::State> {
    State::from_driver(self)
  }
}

impl Driver for ContainerDriver {
  type State = ModelState;

  fn config() -> DriverConfig {
    <Self as ReplayDriver>::config().into()
  }

  fn step(&mut self, step: &Step) -> ReplayResult {
    ReplayDriver::step(self, step)
  }
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn children_container_matches_quint_spec() {
  run_mbt("children_container_matches_quint_spec", SPEC, None, SEED, SAMPLES, STEPS, ContainerDriver::new());
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn children_container_rejects_each_mutant() {
  type Mutant = TraceMutant<'static, ModelState>;
  assert_rejects_mutants_at(
    "children_container_rejects_each_mutant",
    SPEC,
    None,
    (SEED, SAMPLES, STEPS),
    &[
      (
        Mutant {
          name: "terminating-parent-allows-reserve",
          from: "if (terminating) { ...now, lastOutcome: RefusedTerminating }",
          to: "if (false) { ...now, lastOutcome: RefusedTerminating }",
          differs: |model, rust| {
            matches!(model.last_outcome, Outcome::Ok | Outcome::NameTaken)
              && rust.last_outcome == Outcome::RefusedTerminating
          },
        },
        "reserveAny",
      ),
      (
        Mutant {
          name: "commit-noted-skips-hidden-state",
          from: "{ ...now, slots: now.slots.set(name, Noted), lastOutcome: Ok }",
          to: "{ ...now, slots: now.slots.set(name, Visible), lastOutcome: Ok }",
          differs: |model, rust| {
            ["a", "b"]
              .iter()
              .any(|n| model.slots.get(*n) == Some(&Slot::Visible) && rust.slots.get(*n) == Some(&Slot::Noted))
          },
        },
        "commitNotedAny",
      ),
      (
        Mutant {
          name: "remove-completes-wait-while-dying-remains",
          from: "val completed = wasInstalled and nextDying == Set() and now.wait != NoWait",
          to: "val completed = wasInstalled and now.wait != NoWait",
          differs: |model, rust| model.last_outcome == Outcome::WaitCompleted && rust.last_outcome == Outcome::Ok,
        },
        "removeChildAny",
      ),
    ],
    ContainerDriver::new,
  );
}
