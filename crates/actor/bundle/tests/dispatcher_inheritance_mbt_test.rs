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

//! 1:1 MBT replay of `crates/actor/kernel/specs/interface/dispatcher_inheritance_contract.qnt`
//! against `ActorSystem`, `Dispatchers`, and `Deployer` (#1511).

use fraktor_testkit::test_kit_extension::TestTimeFactor;
use std::num::NonZeroUsize;
use std::sync::{mpsc, Arc, Mutex};
use std::time::Duration;

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_adaptor_std::{condvar::CondvarSignalFactory, thread_pool::ThreadPoolExecutorFactory};
use fraktor_actor_kernel::kernel::actor::actor_ref::ActorRef;
use fraktor_actor_kernel::kernel::actor::actor_system::ActorSystem;
use fraktor_actor_kernel::kernel::actor::deploy::{Deployer, DeploymentSection, DISPATCHER_SAME_AS_PARENT};
use fraktor_actor_kernel::kernel::actor::error::ActorCreationError;
use fraktor_actor_kernel::kernel::actor::error::ConfigurationException;
use fraktor_actor_kernel::kernel::actor::setup::ActorSystemSetup;
use fraktor_actor_kernel::kernel::actor::supervision::ActorError;
use fraktor_actor_kernel::kernel::actor::Actor;
use fraktor_actor_kernel::kernel::actor::ActorContext;
use fraktor_actor_kernel::kernel::actor::Props;
use fraktor_actor_kernel::kernel::dispatch::{
  DispatcherPrerequisites, Dispatchers, Throughput, DEFAULT_BLOCKING_IO_DISPATCHER_ID, DEFAULT_DISPATCHER_ID,
  INTERNAL_DISPATCHER_ID,
};
use fraktor_actor_kernel::kernel::message::Message;
use serde::Deserialize;

use std::thread;
const SYSTEM_NAME: &str = "DispatcherInheritanceMbt";
const CUSTOM_DISPATCHER: &str = "myapp.custom-dispatcher";
const MISSING_DISPATCHER: &str = "myapp.missing-dispatcher";
const TIMEOUT: Duration = Duration::from_secs(10);

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct SpecState {
  guardian_disp: String,
  parent_disp: String,
  child_disp: String,
  grandchild_disp: String,
  last_action: String,
  last_parent_at_spawn: String,
  last_has_deploy: bool,
  last_deploy_input: String,
  last_props_input: String,
  last_configured: bool,
  last_resolved: String,
  last_throughput: u32,
}

#[derive(Debug, Deserialize)]
struct TraceStep {
  action: String,
  state: SpecState,
}

#[derive(Debug, PartialEq, Eq)]
struct ObservedState {
  guardian_disp: String,
  parent_disp: String,
  child_disp: String,
  grandchild_disp: String,
  last_action: String,
  last_parent_at_spawn: String,
  last_has_deploy: bool,
  last_deploy_input: String,
  last_props_input: String,
  last_configured: bool,
  last_resolved: String,
  last_throughput: u32,
}

#[derive(Debug)]
struct Divergence {
  step: usize,
  action: String,
  actual: ObservedState,
  expected: ObservedState,
}

impl ObservedState {
  fn from_spec(spec: &SpecState) -> Self {
    Self {
      guardian_disp: spec.guardian_disp.clone(),
      parent_disp: spec.parent_disp.clone(),
      child_disp: spec.child_disp.clone(),
      grandchild_disp: spec.grandchild_disp.clone(),
      last_action: spec.last_action.clone(),
      last_parent_at_spawn: spec.last_parent_at_spawn.clone(),
      last_has_deploy: spec.last_has_deploy,
      last_deploy_input: spec.last_deploy_input.clone(),
      last_props_input: spec.last_props_input.clone(),
      last_configured: spec.last_configured,
      last_resolved: spec.last_resolved.clone(),
      last_throughput: spec.last_throughput,
    }
  }
}

struct ProbeThread(Arc<Mutex<mpsc::Sender<String>>>);

struct SpawnChildCmd {
  name: &'static str,
  props_tag: String,
  reply: Arc<Mutex<mpsc::Sender<Result<ActorRef, ActorCreationError>>>>,
}

struct NodeActor;

impl Actor for NodeActor {
  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if let Some(ProbeThread(tx)) = message.downcast_ref::<ProbeThread>() {
      let thread_name = thread::current().name().unwrap_or("").to_string();
      tx.lock().unwrap().send(thread_name).unwrap();
    } else if let Some(cmd) = message.downcast_ref::<SpawnChildCmd>() {
      let props = props_for_tag(&cmd.props_tag);
      let result = context.actor_of(props, cmd.name);
      cmd.reply.lock().unwrap().send(result).unwrap();
    }
    Ok(())
  }
}

fn tag_to_dispatcher_id(tag: &str) -> Option<&'static str> {
  match tag {
    | "none" => None,
    | ".." => Some(DISPATCHER_SAME_AS_PARENT),
    | "default" => Some(DEFAULT_DISPATCHER_ID),
    | "internal" => Some(INTERNAL_DISPATCHER_ID),
    | "blocking" => Some(DEFAULT_BLOCKING_IO_DISPATCHER_ID),
    | "custom" => Some(CUSTOM_DISPATCHER),
    | "missing" => Some(MISSING_DISPATCHER),
    | other => panic!("unknown dispatcher tag: {other}"),
  }
}

fn props_for_tag(tag: &str) -> Props {
  let props = Props::new(|| NodeActor);
  match tag_to_dispatcher_id(tag) {
    | Some(id) => props.with_dispatcher(id),
    | None => props,
  }
}

fn dispatcher_id_to_tag(id: &str) -> &'static str {
  match id {
    | DEFAULT_DISPATCHER_ID => "default",
    | INTERNAL_DISPATCHER_ID => "internal",
    | DEFAULT_BLOCKING_IO_DISPATCHER_ID => "blocking",
    | CUSTOM_DISPATCHER => "custom",
    | MISSING_DISPATCHER => "missing",
    | DISPATCHER_SAME_AS_PARENT => "..",
    | other => panic!("unexpected dispatcher id in thread name: {other}"),
  }
}

/// Extracts the actually rejected dispatcher id from a `ConfigurationException`
/// message (`Dispatcher [<id>] not configured ...`) instead of copying inputs.
fn extract_rejected_dispatcher_tag(error: &ActorCreationError) -> String {
  assert!(error.is::<ConfigurationException>(), "expected ConfigurationException, got {error:?}");
  let text = error.to_string();
  let after =
    text.strip_prefix("Dispatcher [").unwrap_or_else(|| panic!("expected 'Dispatcher [<id>] ...', got {text:?}"));
  let id = after.split(']').next().unwrap_or_else(|| panic!("missing closing bracket in {text:?}"));
  dispatcher_id_to_tag(id).to_string()
}

fn observe_actor_dispatcher(system: &ActorSystem, actor: &ActorRef) -> (&'static str, u32) {
  let (tx, rx) = mpsc::channel();
  actor.tell(ProbeThread(Arc::new(Mutex::new(tx))), system.dead_letters());
  let thread_name = rx.recv_timeout(TestTimeFactor::from_env().dilated(TIMEOUT)).expect("actor answered thread probe");
  let prefix = format!("{SYSTEM_NAME}-");
  let rest = thread_name
    .strip_prefix(&prefix)
    .unwrap_or_else(|| panic!("thread name {thread_name:?} did not start with {prefix:?}"));
  let dispatcher_id =
    rest.rsplit_once('-').map(|(id, _)| id).unwrap_or_else(|| panic!("thread name {thread_name:?} had no thread id"));
  let throughput = system
    .lookup_dispatcher(dispatcher_id)
    .unwrap_or_else(|error| panic!("lookup for {dispatcher_id} failed: {error}"))
    .throughput()
    .messages();
  (dispatcher_id_to_tag(dispatcher_id), throughput)
}

fn parse_spawn_args(action: &str) -> (bool, String, String) {
  let open = action.find('(').expect("open paren");
  let close = action.rfind(')').expect("close paren");
  let parts: Vec<&str> = action[open + 1..close].split(',').map(str::trim).collect();
  assert_eq!(parts.len(), 3, "expected 3 args in {action}");
  let has_deploy = parts[0].parse::<bool>().expect("bool arg");
  let deploy_tag = parts[1].trim_matches('"').to_string();
  let props_tag = parts[2].trim_matches('"').to_string();
  (has_deploy, deploy_tag, props_tag)
}

fn parse_guardian_arg(action: &str) -> String {
  let open = action.find('(').expect("open paren");
  let close = action.rfind(')').expect("close paren");
  action[open + 1..close].trim().trim_matches('"').to_string()
}

fn build_setup(steps: &[TraceStep]) -> ActorSystemSetup {
  let pool = || Arc::new(ThreadPoolExecutorFactory::new(NonZeroUsize::new(2).expect("two threads")));
  // Intentionally do NOT register `internal-dispatcher` or
  // `default-blocking-io-dispatcher`: both must work out of the box (#1511).
  let dispatchers = Dispatchers::with_defaults()
    .with_executor(DEFAULT_DISPATCHER_ID, pool(), Throughput::new(5))
    .with_executor(CUSTOM_DISPATCHER, pool(), Throughput::new(5));
  let mut sections: Vec<(String, DeploymentSection)> = Vec::new();
  for step in steps {
    if step.action.contains("DeploySameAsParentIgnored") {
      sections.push((
        "/parent/child".to_string(),
        DeploymentSection { dispatcher: DISPATCHER_SAME_AS_PARENT.to_string().into(), ..DeploymentSection::empty() },
      ));
      continue;
    }
    let path = if step.action.starts_with("spawnParent(") {
      "/parent"
    } else if step.action.starts_with("spawnChild(") {
      "/parent/child"
    } else if step.action.starts_with("spawnGrandchild(") {
      "/parent/child/grandchild"
    } else {
      continue;
    };
    let (has_deploy, deploy_tag, _) = parse_spawn_args(&step.action);
    if has_deploy {
      let dispatcher = tag_to_dispatcher_id(&deploy_tag).unwrap_or("").to_string();
      sections
        .push((path.to_string(), DeploymentSection { dispatcher: dispatcher.into(), ..DeploymentSection::empty() }));
    }
  }
  let deployer = Deployer::from_sections(sections).expect("valid trace deployer");
  ActorSystemSetup::empty()
    .with_setup(DispatcherPrerequisites::new(Arc::new(CondvarSignalFactory)))
    .with_setup(dispatchers)
    .with_setup(deployer)
}

fn replay_trace(name: &str, steps: &[TraceStep]) -> Result<(), Box<Divergence>> {
  let mut system = ActorSystem::with_setup(SYSTEM_NAME, Arc::new(ChannelBoundary::new()), build_setup(steps));
  let mut custom_guardian: Option<ActorRef> = None;
  let mut parent_ref: Option<ActorRef> = None;
  let mut child_ref: Option<ActorRef> = None;
  let mut observed = ObservedState {
    guardian_disp: "default".to_string(),
    parent_disp: "none".to_string(),
    child_disp: "none".to_string(),
    grandchild_disp: "none".to_string(),
    last_action: "init".to_string(),
    last_parent_at_spawn: "default".to_string(),
    last_has_deploy: false,
    last_deploy_input: "none".to_string(),
    last_props_input: "default".to_string(),
    last_configured: true,
    last_resolved: "default".to_string(),
    last_throughput: 5,
  };

  for (idx, step) in steps.iter().enumerate() {
    if step.action == "init" {
      // Initial state already matches `init`.
    } else if step.action.starts_with("setUserGuardian(") {
      let props_tag = parse_guardian_arg(&step.action);
      let guardian_props = props_for_tag(&props_tag);
      system =
        ActorSystem::with_guardian(SYSTEM_NAME, Arc::new(ChannelBoundary::new()), build_setup(steps), guardian_props);
      let guardian = system.guardian();
      let (tag, throughput) = observe_actor_dispatcher(&system, &guardian);
      custom_guardian = Some(guardian);
      observed.guardian_disp = tag.to_string();
      observed.last_action = "setUserGuardian".to_string();
      observed.last_parent_at_spawn = "default".to_string();
      observed.last_has_deploy = false;
      observed.last_deploy_input = "none".to_string();
      observed.last_props_input = props_tag;
      observed.last_configured = true;
      observed.last_resolved = tag.to_string();
      observed.last_throughput = throughput;
    } else if step.action.starts_with("spawnParent(") || step.action.starts_with("bug") {
      let (has_deploy, deploy_tag, props_tag) = if step.action.starts_with("spawnParent(") {
        parse_spawn_args(&step.action)
      } else if step.action.contains("MissingBuiltins") {
        (false, "none".to_string(), "internal".to_string())
      } else if step.action.contains("WrongBlockingThroughput") {
        (false, "none".to_string(), "blocking".to_string())
      } else if step.action.contains("IgnoresParentInheritance") || step.action.contains("DeploySameAsParentIgnored") {
        let target = parent_ref.as_ref().expect("parent must exist for child mutant");
        let is_deploy_mutant = step.action.contains("DeploySameAsParentIgnored");
        let props_tag = if is_deploy_mutant { "custom" } else { ".." };
        let (tx, rx) = mpsc::channel();
        target.tell(
          SpawnChildCmd { name: "child", props_tag: props_tag.to_string(), reply: Arc::new(Mutex::new(tx)) },
          system.dead_letters(),
        );
        let result = rx.recv_timeout(TestTimeFactor::from_env().dilated(TIMEOUT)).expect("parent answered spawn");
        observed.last_action = "spawnChild".to_string();
        observed.last_parent_at_spawn = observed.parent_disp.clone();
        observed.last_has_deploy = is_deploy_mutant;
        observed.last_deploy_input = if is_deploy_mutant { "..".to_string() } else { "none".to_string() };
        observed.last_props_input = props_tag.to_string();
        match result {
          | Ok(child) => {
            let (tag, throughput) = observe_actor_dispatcher(&system, &child);
            observed.child_disp = tag.to_string();
            observed.last_configured = true;
            observed.last_resolved = tag.to_string();
            observed.last_throughput = throughput;
            child_ref = Some(child);
          },
          | Err(error) => {
            observed.last_configured = false;
            observed.last_resolved = extract_rejected_dispatcher_tag(&error);
            observed.last_throughput = 0;
          },
        }
        let expected = ObservedState::from_spec(&step.state);
        if observed != expected {
          return Err(Box::new(Divergence { step: idx, action: step.action.clone(), actual: observed, expected }));
        }
        continue;
      } else {
        panic!("unsupported mutant action: {}", step.action);
      };
      observed.last_action = "spawnParent".to_string();
      observed.last_parent_at_spawn = observed.guardian_disp.clone();
      observed.last_has_deploy = has_deploy;
      observed.last_deploy_input = deploy_tag;
      observed.last_props_input = props_tag.clone();
      let spawn_result = if let Some(guardian) = custom_guardian.as_ref() {
        let (tx, rx) = mpsc::channel();
        guardian
          .tell(SpawnChildCmd { name: "parent", props_tag, reply: Arc::new(Mutex::new(tx)) }, system.dead_letters());
        rx.recv_timeout(TestTimeFactor::from_env().dilated(TIMEOUT)).expect("custom guardian answered spawn")
      } else {
        system.try_actor_of(props_for_tag(&props_tag), Some("parent"))
      };
      match spawn_result {
        | Ok(actor) => {
          let (tag, throughput) = observe_actor_dispatcher(&system, &actor);
          observed.parent_disp = tag.to_string();
          observed.last_configured = true;
          observed.last_resolved = tag.to_string();
          observed.last_throughput = throughput;
          parent_ref = Some(actor);
        },
        | Err(error) => {
          observed.last_configured = false;
          observed.last_resolved = extract_rejected_dispatcher_tag(&error);
          observed.last_throughput = 0;
        },
      }
    } else if step.action.starts_with("spawnChild(") {
      let (has_deploy, deploy_tag, props_tag) = parse_spawn_args(&step.action);
      let parent = parent_ref.as_ref().expect("parent actor exists");
      let (tx, rx) = mpsc::channel();
      parent.tell(
        SpawnChildCmd { name: "child", props_tag: props_tag.clone(), reply: Arc::new(Mutex::new(tx)) },
        system.dead_letters(),
      );
      let result = rx.recv_timeout(TestTimeFactor::from_env().dilated(TIMEOUT)).expect("parent answered spawn");
      observed.last_action = "spawnChild".to_string();
      observed.last_parent_at_spawn = observed.parent_disp.clone();
      observed.last_has_deploy = has_deploy;
      observed.last_deploy_input = deploy_tag;
      observed.last_props_input = props_tag;
      match result {
        | Ok(child) => {
          let (tag, throughput) = observe_actor_dispatcher(&system, &child);
          observed.child_disp = tag.to_string();
          observed.last_configured = true;
          observed.last_resolved = tag.to_string();
          observed.last_throughput = throughput;
          child_ref = Some(child);
        },
        | Err(error) => {
          observed.last_configured = false;
          observed.last_resolved = extract_rejected_dispatcher_tag(&error);
          observed.last_throughput = 0;
        },
      }
    } else if step.action.starts_with("spawnGrandchild(") {
      let (has_deploy, deploy_tag, props_tag) = parse_spawn_args(&step.action);
      let child = child_ref.as_ref().expect("child actor exists");
      let (tx, rx) = mpsc::channel();
      child.tell(
        SpawnChildCmd { name: "grandchild", props_tag: props_tag.clone(), reply: Arc::new(Mutex::new(tx)) },
        system.dead_letters(),
      );
      let result = rx.recv_timeout(TestTimeFactor::from_env().dilated(TIMEOUT)).expect("child answered spawn");
      observed.last_action = "spawnGrandchild".to_string();
      observed.last_parent_at_spawn = observed.child_disp.clone();
      observed.last_has_deploy = has_deploy;
      observed.last_deploy_input = deploy_tag;
      observed.last_props_input = props_tag;
      match result {
        | Ok(grandchild) => {
          let (tag, throughput) = observe_actor_dispatcher(&system, &grandchild);
          observed.grandchild_disp = tag.to_string();
          observed.last_configured = true;
          observed.last_resolved = tag.to_string();
          observed.last_throughput = throughput;
        },
        | Err(error) => {
          observed.last_configured = false;
          observed.last_resolved = extract_rejected_dispatcher_tag(&error);
          observed.last_throughput = 0;
        },
      }
    } else {
      panic!("unexpected action in trace {name}: {}", step.action);
    }

    let expected = ObservedState::from_spec(&step.state);
    if observed != expected {
      return Err(Box::new(Divergence { step: idx, action: step.action.clone(), actual: observed, expected }));
    }
  }
  Ok(())
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct Traces {
  #[serde(default)]
  builtin_internal_and_blocking_test: Vec<TraceStep>,
  #[serde(default)]
  transitive_parent_inheritance_test: Vec<TraceStep>,
  #[serde(default)]
  deploy_same_as_parent_overrides_props_test: Vec<TraceStep>,
  #[serde(default)]
  deploy_without_dispatcher_leaves_props_same_as_parent_unexpanded_test: Vec<TraceStep>,
  #[serde(default)]
  user_guardian_same_as_parent_uses_default_test: Vec<TraceStep>,
  #[serde(default)]
  missing_dispatcher_rejected_test: Vec<TraceStep>,
  #[serde(default)]
  bug_missing_builtins_test: Vec<TraceStep>,
  #[serde(default)]
  bug_wrong_blocking_throughput_test: Vec<TraceStep>,
  #[serde(default)]
  bug_ignores_parent_inheritance_test: Vec<TraceStep>,
  #[serde(default)]
  bug_deploy_same_as_parent_ignored_test: Vec<TraceStep>,
}

#[test]
fn dispatcher_inheritance_matches_quint_spec() {
  let traces: Traces = itf::from_str(include_str!("dispatcher_inheritance_traces.json")).expect("valid trace json");
  for (name, steps) in [
    ("builtinInternalAndBlockingTest", &traces.builtin_internal_and_blocking_test),
    ("transitiveParentInheritanceTest", &traces.transitive_parent_inheritance_test),
    ("deploySameAsParentOverridesPropsTest", &traces.deploy_same_as_parent_overrides_props_test),
    (
      "deployWithoutDispatcherLeavesPropsSameAsParentUnexpandedTest",
      &traces.deploy_without_dispatcher_leaves_props_same_as_parent_unexpanded_test,
    ),
    ("userGuardianSameAsParentUsesDefaultTest", &traces.user_guardian_same_as_parent_uses_default_test),
    ("missingDispatcherRejectedTest", &traces.missing_dispatcher_rejected_test),
  ] {
    assert!(!steps.is_empty(), "{name} trace must not be empty");
    replay_trace(name, steps).unwrap_or_else(|divergence| panic!("{name}: {divergence:?}"));
  }
}

#[test]
fn dispatcher_inheritance_rejects_broken_mutants() {
  // Each mutant departs from the spec at its last step. The system must part from it there, in
  // the state the spec reaches by the correct step from the same state.
  let original: Traces = itf::from_str(include_str!("dispatcher_inheritance_traces.json")).expect("valid trace json");
  let rejects = |name: &str, steps: &[TraceStep], correct: ObservedState| {
    let last = steps.len() - 1;
    let divergence = replay_trace(name, steps).expect_err("the system follows the mutant");
    assert_eq!((divergence.step, divergence.action.as_str()), (last, steps[last].action.as_str()), "{name}");
    assert_eq!(divergence.expected, ObservedState::from_spec(&steps[last].state), "{name}: state of the mutant");
    assert_eq!(divergence.actual, correct, "{name}: state of the spec");
  };

  // The built-in internal dispatcher is configured, as `spawnParent` with internal props shows.
  let m1: Traces =
    itf::from_str(include_str!("dispatcher_inheritance_missing_builtins_traces.json")).expect("valid mutant 1");
  rejects(
    "bugMissingBuiltinsTest",
    &m1.bug_missing_builtins_test,
    ObservedState::from_spec(&original.builtin_internal_and_blocking_test[1].state),
  );

  // The blocking dispatcher keeps its throughput of 1.
  let m2: Traces = itf::from_str(include_str!("dispatcher_inheritance_wrong_blocking_throughput_traces.json"))
    .expect("valid mutant 2");
  let steps = &m2.bug_wrong_blocking_throughput_test;
  rejects(
    "bugWrongBlockingThroughputTest",
    steps,
    ObservedState { last_throughput: 1, ..ObservedState::from_spec(&steps[1].state) },
  );

  // A child with `..` props inherits the parent's custom dispatcher.
  let m3: Traces = itf::from_str(include_str!("dispatcher_inheritance_ignores_parent_inheritance_traces.json"))
    .expect("valid mutant 3");
  rejects(
    "bugIgnoresParentInheritanceTest",
    &m3.bug_ignores_parent_inheritance_test,
    ObservedState::from_spec(&original.transitive_parent_inheritance_test[2].state),
  );

  // A deployment of `..` overrides custom props with the parent's dispatcher.
  let m4: Traces = itf::from_str(include_str!("dispatcher_inheritance_deploy_same_as_parent_ignored_traces.json"))
    .expect("valid mutant 4");
  rejects(
    "bugDeploySameAsParentIgnoredTest",
    &m4.bug_deploy_same_as_parent_ignored_test,
    ObservedState::from_spec(&original.deploy_same_as_parent_overrides_props_test[2].state),
  );
}
