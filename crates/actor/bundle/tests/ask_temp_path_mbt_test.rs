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

//! Replays the named runs of `crates/actor/bundle/specs/interface/ask_temp_path_contract.qnt`
//! (#126) against a real `ActorSystem` (`ActorRef::ask_with_timeout`,
//! `ActorSelection::ask_with_timeout`, and `PromiseActorRef` completion).
//!
//! Positive runs verify:
//! - GAP-ASK-005: `ActorRef` ask encodes the target leaf name (`myName`), while `ActorSelection`
//!   ask encodes the selection path (`_user_myName`).
//! - GAP-ASK-006: reading the temporary reply `ActorRef`'s path after ask completion still contains
//!   the encoded target name (`pathPrefix`).
//!
//! Negative controls verify that the real runtime rejects prefix-swap and
//! post-completion path-loss mutant traces.

use core::time::Duration;
use std::collections::BTreeMap;

use fraktor_actor_kernel::kernel::{
  actor::{actor_ref::ActorRef, supervision::ActorError, Actor, ActorContext, Props},
  message::Message,
  pattern::AskFuture,
  timing::timeout::Timeout,
};
use fraktor_testkit::{fraktorspec::FraktorSpec, test_kit::TestProbe, test_kit_extension::TestTimeFactor};
use serde::Deserialize;

const ASK_TIMEOUT: Duration = Duration::from_secs(2);
const AWAIT_TIMEOUT: Duration = Duration::from_secs(5);

#[derive(Clone, Debug, Default, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
struct Observation {
  phase: String,
  registered: bool,
  ask_kind: String,
  target: String,
  temp_name_prefix: String,
  path_contains_target: bool,
  last_path_read_after_complete: bool,
  read_path_has_target: bool,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Step {
  action: String,
  phase: String,
  registered: bool,
  ask_kind: String,
  target: String,
  temp_name_prefix: String,
  path_contains_target: bool,
  last_path_read_after_complete: bool,
  read_path_has_target: bool,
}

impl Step {
  fn observation(&self) -> Observation {
    Observation {
      phase: self.phase.clone(),
      registered: self.registered,
      ask_kind: self.ask_kind.clone(),
      target: self.target.clone(),
      temp_name_prefix: self.temp_name_prefix.clone(),
      path_contains_target: self.path_contains_target,
      last_path_read_after_complete: self.last_path_read_after_complete,
      read_path_has_target: self.read_path_has_target,
    }
  }
}

#[derive(Debug)]
struct Difference {
  action: String,
  model: Observation,
  actual: Observation,
}

/// Captures the temporary reply `ActorRef` (`context.sender()`) and forwards
/// it to `probe` so the MBT harness can inspect its name, path, and lifecycle.
struct CaptureReplySender {
  probe: ActorRef,
}

impl Actor for CaptureReplySender {
  fn receive(&mut self, context: &mut ActorContext<'_>, _message: Message) -> Result<(), ActorError> {
    self.probe.tell(context.sender(), context.self_ref());
    Ok(())
  }
}

fn dilated(duration: Duration) -> Duration {
  TestTimeFactor::from_env().dilated(duration)
}

fn temp_name_prefix_of(replier: &ActorRef) -> String {
  let path = replier.path();
  let name = path.name();
  name.split_once('$').map(|(prefix, _)| prefix).unwrap_or(name).to_string()
}

struct Replay {
  spec: FraktorSpec,
  probe: TestProbe,
  targets: BTreeMap<String, ActorRef>,
  current_future: Option<AskFuture>,
  current_replier: Option<ActorRef>,
  phase: String,
  ask_kind: String,
  target: String,
  last_path_read_after_complete: bool,
  read_path_has_target: bool,
}

impl Replay {
  fn new(system_name: &str) -> Self {
    let mut spec = FraktorSpec::new(system_name);
    let probe = TestProbe::new(spec.system_mut());
    let mut targets = BTreeMap::new();
    for name in ["myName", "pathPrefix"] {
      let reporter = probe.ref_handle();
      let actor = spec
        .system_mut()
        .actor_of_named(Props::new(move || CaptureReplySender { probe: reporter.clone() }), name)
        .expect("spawn named target actor");
      targets.insert(name.to_string(), actor);
    }
    Self {
      spec,
      probe,
      targets,
      current_future: None,
      current_replier: None,
      phase: "idle".to_string(),
      ask_kind: "none".to_string(),
      target: "none".to_string(),
      last_path_read_after_complete: false,
      read_path_has_target: false,
    }
  }

  fn finish(mut self) {
    self.spec.terminate();
  }

  fn parse_target_arg(action: &str, prefix: &str) -> String {
    let rest = action
      .strip_prefix(prefix)
      .and_then(|s| s.strip_prefix("(\""))
      .and_then(|s| s.strip_suffix("\")"))
      .unwrap_or_else(|| panic!("malformed action argument in {action}"));
    rest.to_string()
  }

  fn start_actor_ref_ask(&mut self, target_name: &str) {
    let actor = self.targets.get(target_name).expect("registered target actor").clone();
    let future = actor.ask_with_timeout("ask", Timeout::new(dilated(ASK_TIMEOUT)));
    let replier = self.probe.expect_msg_type::<ActorRef>();
    self.record_started("actorRef", target_name, future, replier);
  }

  fn start_actor_selection_ask(&mut self, target_name: &str) {
    let actor = self.targets.get(target_name).expect("registered target actor");
    let selection = self.spec.system().actor_selection(&actor.path());
    let future = selection.ask_with_timeout("ask", Timeout::new(dilated(ASK_TIMEOUT)));
    let replier = self.probe.expect_msg_type::<ActorRef>();
    self.record_started("actorSelection", target_name, future, replier);
  }

  fn record_started(&mut self, ask_kind: &str, target_name: &str, future: AskFuture, replier: ActorRef) {
    let path_str = replier.path().to_string();
    assert!(path_str.contains("/temp/"), "temporary reply path must be under /temp: {path_str}");
    let has_target = path_str.contains(target_name);
    self.current_future = Some(future);
    self.current_replier = Some(replier);
    self.phase = "pending".to_string();
    self.ask_kind = ask_kind.to_string();
    self.target = target_name.to_string();
    self.last_path_read_after_complete = false;
    self.read_path_has_target = has_target;
  }

  fn complete_ask(&mut self) {
    let replier = self.current_replier.as_ref().expect("pending temporary reply actor");
    let future = self.current_future.take().expect("pending ask future");
    replier.tell("complete", self.spec.system().dead_letters());
    let completed = future.try_await_result(dilated(AWAIT_TIMEOUT)).expect("ask completes with reply");
    assert_eq!(completed.downcast_ref::<&str>(), Some(&"complete"));
    self.phase = "completed".to_string();
    self.last_path_read_after_complete = false;
  }

  fn read_path(&mut self) {
    let replier = self.current_replier.as_ref().expect("temporary reply actor");
    let path_str = replier.path().to_string();
    self.last_path_read_after_complete = self.phase == "completed";
    self.read_path_has_target = path_str.contains(&self.target);
  }

  fn apply(&mut self, action: &str) {
    if action == "init" {
      return;
    }
    if action.starts_with("askActorRef(") || action.starts_with("bugAskActorRefWithSelectionPrefix(") {
      let fn_name = action.split('(').next().expect("action name");
      let target = Self::parse_target_arg(action, fn_name);
      self.start_actor_ref_ask(&target);
      return;
    }
    if action.starts_with("askActorSelection(") || action.starts_with("bugAskActorSelectionWithRefPrefix(") {
      let fn_name = action.split('(').next().expect("action name");
      let target = Self::parse_target_arg(action, fn_name);
      self.start_actor_selection_ask(&target);
      return;
    }
    if action == "completeAsk" || action == "bugCompleteDropsPath" {
      self.complete_ask();
      return;
    }
    if action == "readPath" {
      self.read_path();
      return;
    }
    panic!("unknown ask_temp_path action: {action}");
  }

  fn observe(&self) -> Observation {
    let (registered, temp_name_prefix, path_contains_target) = match &self.current_replier {
      | None => (false, String::new(), false),
      | Some(replier) => {
        let path = replier.path();
        let resolved = self.spec.system().resolve_actor_ref(&path);
        let registered = resolved == *replier;
        let expected_terminated = self.phase == "completed";
        assert_eq!(
          replier.is_terminated(),
          expected_terminated,
          "temporary reply termination state must match phase {}",
          self.phase
        );
        let prefix = temp_name_prefix_of(replier);
        let contains = path.to_string().contains(&self.target);
        (registered, prefix, contains)
      },
    };
    Observation {
      phase: self.phase.clone(),
      registered,
      ask_kind: self.ask_kind.clone(),
      target: self.target.clone(),
      temp_name_prefix,
      path_contains_target,
      last_path_read_after_complete: self.last_path_read_after_complete,
      read_path_has_target: self.read_path_has_target,
    }
  }
}

fn replay_run(system_name: &str, steps: &[Step]) -> Result<(), Box<Difference>> {
  let mut replay = Replay::new(system_name);
  let mut result = Ok(());
  for step in steps {
    replay.apply(&step.action);
    let actual = replay.observe();
    let model = step.observation();
    if actual != model {
      result = Err(Box::new(Difference { action: step.action.clone(), model, actual }));
      break;
    }
  }
  replay.finish();
  result
}

#[derive(Default, Deserialize)]
#[serde(rename_all = "camelCase", default)]
struct Traces {
  encode_target_name_actor_ref_and_selection_test: Vec<Step>,
  proper_path_after_promise_terminated_test: Vec<Step>,
  selection_proper_path_after_promise_terminated_test: Vec<Step>,
  bug_ref_uses_selection_prefix_test: Vec<Step>,
  bug_selection_uses_ref_prefix_test: Vec<Step>,
  bug_complete_drops_path_test: Vec<Step>,
}

fn load_traces(json: &str) -> Traces {
  itf::from_str(json).expect("valid ask_temp_path trace fixture JSON")
}

#[test]
fn ask_temp_path_replays_positive_runs() {
  let traces = load_traces(include_str!("ask_temp_path_traces.json"));
  let runs: [(&str, &[Step]); 3] = [
    ("encodeTargetNameActorRefAndSelectionTest", &traces.encode_target_name_actor_ref_and_selection_test),
    ("properPathAfterPromiseTerminatedTest", &traces.proper_path_after_promise_terminated_test),
    ("selectionProperPathAfterPromiseTerminatedTest", &traces.selection_proper_path_after_promise_terminated_test),
  ];
  for (run_name, steps) in runs {
    assert!(!steps.is_empty(), "{run_name} trace must not be empty");
    if let Err(diff) = replay_run(&format!("AskTempPath-{run_name}"), steps) {
      panic!(
        "positive run {run_name} diverged at action {}:\n  model:  {:?}\n  actual: {:?}",
        diff.action, diff.model, diff.actual
      );
    }
  }
}

fn assert_mutant_divergence(
  mutant_name: &str,
  steps: &[Step],
  expected_action: &str,
  expected_model: &Observation,
  expected_actual: &Observation,
) {
  assert!(!steps.is_empty(), "mutant {mutant_name} trace must not be empty");
  let diff = replay_run(&format!("AskTempPathMutant-{mutant_name}"), steps)
    .expect_err(&format!("mutant {mutant_name} must diverge from real runtime"));
  assert_eq!(
    diff.action, expected_action,
    "mutant {mutant_name} diverged at unexpected action: got {}, expected {expected_action}",
    diff.action
  );
  assert_eq!(&diff.model, expected_model, "mutant {mutant_name} model observation mismatch");
  assert_eq!(&diff.actual, expected_actual, "mutant {mutant_name} actual observation mismatch");
}

#[test]
fn ask_temp_path_rejects_each_mutant() {
  let ref_traces = load_traces(include_str!("ask_temp_path_ref_uses_selection_prefix_traces.json"));
  let sel_traces = load_traces(include_str!("ask_temp_path_selection_uses_ref_prefix_traces.json"));
  let drop_traces = load_traces(include_str!("ask_temp_path_complete_drops_path_traces.json"));

  let ref_model = Observation {
    phase: "pending".to_string(),
    registered: true,
    ask_kind: "actorRef".to_string(),
    target: "myName".to_string(),
    temp_name_prefix: "_user_myName".to_string(),
    path_contains_target: true,
    last_path_read_after_complete: false,
    read_path_has_target: true,
  };
  let ref_actual = Observation { temp_name_prefix: "myName".to_string(), ..ref_model.clone() };
  assert_mutant_divergence(
    "ref_uses_selection_prefix",
    &ref_traces.bug_ref_uses_selection_prefix_test,
    "bugAskActorRefWithSelectionPrefix(\"myName\")",
    &ref_model,
    &ref_actual,
  );

  let sel_model = Observation {
    phase: "pending".to_string(),
    registered: true,
    ask_kind: "actorSelection".to_string(),
    target: "myName".to_string(),
    temp_name_prefix: "myName".to_string(),
    path_contains_target: true,
    last_path_read_after_complete: false,
    read_path_has_target: true,
  };
  let sel_actual = Observation { temp_name_prefix: "_user_myName".to_string(), ..sel_model.clone() };
  assert_mutant_divergence(
    "selection_uses_ref_prefix",
    &sel_traces.bug_selection_uses_ref_prefix_test,
    "bugAskActorSelectionWithRefPrefix(\"myName\")",
    &sel_model,
    &sel_actual,
  );

  let drop_model = Observation {
    phase: "completed".to_string(),
    registered: false,
    ask_kind: "actorRef".to_string(),
    target: "pathPrefix".to_string(),
    temp_name_prefix: String::new(),
    path_contains_target: false,
    last_path_read_after_complete: false,
    read_path_has_target: false,
  };
  let drop_actual = Observation {
    temp_name_prefix: "pathPrefix".to_string(),
    path_contains_target: true,
    read_path_has_target: true,
    ..drop_model.clone()
  };
  assert_mutant_divergence(
    "complete_drops_path",
    &drop_traces.bug_complete_drops_path_test,
    "bugCompleteDropsPath",
    &drop_model,
    &drop_actual,
  );
}
