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

//! Replays runs of `specs/failure_cause.qnt` on a grandparent, a parent and
//! a child (#714).
//!
//! The traces come from `tests/failure_cause_traces.json`, written by
//! `scripts/quint_run_fixtures.py`; each state keeps the action that led to
//! it. The run's actions script the system: each `decideAtP(answer)` and
//! `decideAtG(answer)` is the next answer of the parent's and the
//! grandparent's decider (`AThrow` panics in the decider), and each
//! `restartChild(ok)` says whether the child's next `post_restart` returns.
//! `childThrows` is the input: the child is told a message it fails on. The
//! rest (`restartParent`, `stopChild`, `stopParent`) is the system's own work.
//!
//! Every value a failure raises is a [`Token`] numbered in the order the
//! values are raised, as the model numbers them. The replay compares the
//! causes each decider received, and the reasons each `post_restart`
//! received, read through [`FailureCause`], with the model's, before each
//! input and at the end of the run.
//!
//! The child also answers `sender()` from its `pre_restart` and its
//! `post_stop_with_context` (#1542, Ticket669Spec). The failing message comes
//! from a sender of its own for each value, numbered as the model numbers the
//! sender (`cFailingSender`), and the hooks record the number of the sender
//! they answer, compared with `cPreReplies` and `cPostStopReplies`. A hook
//! that answers no failing message's sender records nothing, as the model
//! records nothing without a failing message; a hook that lost the sender
//! then shows as a missing answer.
//!
//! Each broken mode must first differ at the action and on the decider or
//! the hook that the mode changes.

use alloc::{collections::VecDeque, string::String, vec::Vec};

use serde::Deserialize;

use super::with_catcher;
use crate::kernel::{
  actor::actor_ref::ActorRef,
  actor::actor_system::ActorSystem,
  actor::supervision::{Directive, FailureCause, FailureKind, SupervisorStrategy},
  actor::{Actor, ActorContext, Props},
  message::Message,
  sync::Arc,
};

use crate::kernel::actor::supervision;
use crate::kernel::actor::supervision::ActorError;
use alloc::format;
use alloc::vec;
#[cfg(test)]
use std::panic;
#[derive(Debug, Deserialize)]
struct Step {
  action: String,
  w: World,
}

#[derive(Debug, Deserialize)]
struct World {
  seen: Seen,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct Seen {
  p_decider: Vec<Cause>,
  g_decider: Vec<Cause>,
  p_post: Vec<Cause>,
  c_post: Vec<Cause>,
  c_pre_replies: Vec<i64>,
  c_post_stop_replies: Vec<i64>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Deserialize)]
#[serde(tag = "tag")]
enum Kind {
  Thrown,
  PostRestart,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Deserialize)]
struct Cause {
  kind: Kind,
  value: i64,
  original: i64,
}

// Written by scripts/quint_run_fixtures.py. A mutant's fixture holds only
// some of the runs.
#[derive(Deserialize, Default)]
#[serde(rename_all = "camelCase", default)]
struct Traces {
  restart_hands_the_thrown_value_to_the_hooks_test: Vec<Step>,
  a_failed_post_restart_wraps_the_restart_cause_test: Vec<Step>,
  escalate_hands_the_same_value_up_and_to_the_survivor_test: Vec<Step>,
  a_throwing_decider_escalates_its_own_value_test: Vec<Step>,
  pre_restart_replies_to_failing_sender_test: Vec<Step>,
  post_stop_replies_to_failing_sender_test: Vec<Step>,
}

impl Traces {
  fn load(text: &str) -> Self {
    itf::from_str(text).expect("decode the failure cause traces")
  }

  fn runs(self) -> Vec<(&'static str, Vec<Step>)> {
    [
      ("restartHandsTheThrownValueToTheHooksTest", self.restart_hands_the_thrown_value_to_the_hooks_test),
      ("aFailedPostRestartWrapsTheRestartCauseTest", self.a_failed_post_restart_wraps_the_restart_cause_test),
      (
        "escalateHandsTheSameValueUpAndToTheSurvivorTest",
        self.escalate_hands_the_same_value_up_and_to_the_survivor_test,
      ),
      ("aThrowingDeciderEscalatesItsOwnValueTest", self.a_throwing_decider_escalates_its_own_value_test),
      ("preRestartRepliesToFailingSenderTest", self.pre_restart_replies_to_failing_sender_test),
      ("postStopRepliesToFailingSenderTest", self.post_stop_replies_to_failing_sender_test),
    ]
    .into_iter()
    .filter(|(_, steps)| !steps.is_empty())
    .collect()
  }
}

#[derive(Debug, PartialEq, Eq)]
struct Rejection<'a> {
  index: usize,
  action: &'a str,
  difference: Difference,
}

#[derive(Debug, PartialEq, Eq)]
enum Difference {
  ParentDecider { model: Vec<Cause>, system: Vec<Cause> },
  GrandparentDecider { model: Vec<Cause>, system: Vec<Cause> },
  ParentPostRestart { model: Vec<Cause>, system: Vec<Cause> },
  ChildPostRestart { model: Vec<Cause>, system: Vec<Cause> },
  ChildPreRestartReplies { model: Vec<i64>, system: Vec<i64> },
  ChildPostStopReplies { model: Vec<i64>, system: Vec<i64> },
}

/// The value every failure of the replay raises.
#[derive(Debug)]
struct Token(i64);

#[derive(Clone, Copy, Debug)]
enum Answer {
  Restart,
  Stop,
  Escalate,
  Throw,
}

impl Answer {
  fn parse(text: &str) -> Self {
    match text {
      | "ARestart" => Self::Restart,
      | "AStop" => Self::Stop,
      | "AEscalate" => Self::Escalate,
      | "AThrow" => Self::Throw,
      | other => panic!("unknown answer {other}"),
    }
  }
}

/// What the run's actions script, and what the deciders received.
#[derive(Default)]
struct Script {
  parent_answers: VecDeque<Answer>,
  grandparent_answers: VecDeque<Answer>,
  child_restarts: VecDeque<bool>,
  next_value: i64,
  parent_decider: Vec<Cause>,
  grandparent_decider: Vec<Cause>,
  parent_post_restart: Vec<Cause>,
  child_post_restart: Vec<Cause>,
  child: Option<ActorRef>,
  /// The senders of the failing messages, by the model's number.
  senders: Vec<(i64, ActorRef)>,
  child_pre_replies: Vec<i64>,
  child_post_stop_replies: Vec<i64>,
}

type Shared = Arc<spin::Mutex<Script>>;

impl Script {
  fn of(run: &str, steps: &[Step]) -> Self {
    let mut script = Self { next_value: 1, ..Self::default() };
    for step in steps {
      let action = step.action.as_str();
      if let Some(answer) = action.strip_prefix("decideAtP(").and_then(|rest| rest.strip_suffix(')')) {
        script.parent_answers.push_back(Answer::parse(answer));
      } else if let Some(answer) = action.strip_prefix("decideAtG(").and_then(|rest| rest.strip_suffix(')')) {
        script.grandparent_answers.push_back(Answer::parse(answer));
      } else {
        match action {
          | "restartChild(true)" => script.child_restarts.push_back(true),
          | "restartChild(false)" => script.child_restarts.push_back(false),
          | "init" | "childThrows" | "restartParent" | "stopChild" | "stopParent" => {},
          | other => panic!("{run}: the replay does not know the action {other}"),
        }
      }
    }
    script
  }
}

fn next_value(shared: &Shared) -> i64 {
  let mut script = shared.lock();
  let value = script.next_value;
  script.next_value += 1;
  value
}

/// The model's number of the sender `sender`, `None` when it is none of the
/// failing messages' senders: the hook runs without a failing message, as
/// after a failed `post_restart`, which the model does not record.
fn sender_number(shared: &Shared, sender: &ActorRef) -> Option<i64> {
  shared.lock().senders.iter().find(|(_, known)| known == sender).map(|(number, _)| *number)
}

fn raise(shared: &Shared) -> ! {
  panic::panic_any(Token(next_value(shared)))
}

fn token(cause: Option<&FailureCause>) -> i64 {
  cause.and_then(|cause| cause.with_ref::<Token, _>(|token| token.0).ok().flatten()).unwrap_or(0)
}

/// Reads a cause the way the model writes it.
fn observed(cause: &FailureCause) -> Cause {
  match cause.kind() {
    | FailureKind::PostRestart => {
      Cause { kind: Kind::PostRestart, value: token(cause.cause()), original: token(cause.original_cause().as_ref()) }
    },
    | _ => Cause { kind: Kind::Thrown, value: token(Some(cause)), original: 0 },
  }
}

fn answer(shared: &Shared, next: Option<Answer>) -> Directive {
  match next {
    | Some(Answer::Restart) => Directive::Restart,
    | Some(Answer::Stop) | None => Directive::Stop,
    | Some(Answer::Escalate) => Directive::Escalate,
    | Some(Answer::Throw) => raise(shared),
  }
}

/// The child: fails on `fail` and fails its `post_restart` when the script
/// says so.
struct Child {
  shared: Shared,
}

impl Actor for Child {
  fn receive(&mut self, _context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if message == "fail" {
      raise(&self.shared);
    };
    Ok(())
  }

  /// Ticket669Spec's `preRestart`: answers the sender of the failing message.
  fn pre_restart(
    &mut self,
    context: &mut ActorContext<'_>,
    _reason: &supervision::FailureCause,
    _message: Option<&Message>,
  ) -> Result<(), ActorError> {
    let sender = context.sender();
    if let Some(number) = sender_number(&self.shared, &sender) {
      self.shared.lock().child_pre_replies.push(number);
    }
    sender.tell("failure1", context.self_ref());
    Ok(())
  }

  /// Ticket669Spec's `postStop`: answers the sender of the failing message.
  fn post_stop_with_context(&mut self, context: &mut ActorContext<'_>) -> Result<(), ActorError> {
    let sender = context.sender();
    if let Some(number) = sender_number(&self.shared, &sender) {
      self.shared.lock().child_post_stop_replies.push(number);
    }
    sender.tell("failure2", context.self_ref());
    Ok(())
  }

  fn post_restart(&mut self, _context: &mut ActorContext<'_>, reason: &FailureCause) -> Result<(), ActorError> {
    let ok = {
      let mut script = self.shared.lock();
      script.child_post_restart.push(observed(reason));
      script.child_restarts.pop_front().unwrap_or(true)
    };
    if !ok {
      raise(&self.shared);
    };
    Ok(())
  }
}

/// The parent: starts the child once, keeps it across its own restart, and
/// decides for it from the script.
struct Parent {
  shared: Shared,
}

impl Actor for Parent {
  fn pre_start(&mut self, context: &mut ActorContext<'_>) -> Result<(), ActorError> {
    if context.child("c").is_none() {
      let shared = self.shared.clone();
      let child = context.actor_of(Props::new(move || Child { shared: shared.clone() }), "c").expect("start the child");
      self.shared.lock().child = Some(child);
    };
    Ok(())
  }

  fn receive(&mut self, _context: &mut ActorContext<'_>, _message: Message) -> Result<(), ActorError> {
    Ok(())
  }

  fn pre_restart(
    &mut self,
    _context: &mut ActorContext<'_>,
    _reason: &supervision::FailureCause,
    _message: Option<&Message>,
  ) -> Result<(), ActorError> {
    Ok(())
  }

  fn post_restart(&mut self, _context: &mut ActorContext<'_>, reason: &FailureCause) -> Result<(), ActorError> {
    self.shared.lock().parent_post_restart.push(observed(reason));
    Ok(())
  }

  fn supervisor_strategy(&self) -> SupervisorStrategy {
    let shared = self.shared.clone();
    SupervisorStrategy::one_for_one(10).with_decider(move |_child, cause| {
      let next = {
        let mut script = shared.lock();
        script.parent_decider.push(observed(cause));
        script.parent_answers.pop_front()
      };
      answer(&shared, next)
    })
  }
}

/// The grandparent: decides for the parent from the script.
struct Grandparent {
  shared: Shared,
}

impl Actor for Grandparent {
  fn receive(&mut self, _context: &mut ActorContext<'_>, _message: Message) -> Result<(), ActorError> {
    Ok(())
  }

  fn supervisor_strategy(&self) -> SupervisorStrategy {
    let shared = self.shared.clone();
    SupervisorStrategy::one_for_one(10).with_decider(move |_child, cause| {
      let next = {
        let mut script = shared.lock();
        script.grandparent_decider.push(observed(cause));
        script.grandparent_answers.pop_front()
      };
      answer(&shared, next)
    })
  }
}

/// Starts the grandparent and, below it, the parent under its strategy.
fn spawn_family(system: &mut ActorSystem, shared: &Shared) {
  let grandparent = system.actor_of(Props::new({
    let shared = shared.clone();
    move || Grandparent { shared: shared.clone() }
  }));
  system.run_until_idle();
  let parent = Props::new({
    let shared = shared.clone();
    move || Parent { shared: shared.clone() }
  });
  system.executor_for_test().spawn_named_child(&grandparent, parent, "p").expect("start the parent");
  system.run_until_idle();
}

fn first_difference(model: &Seen, shared: &Shared) -> Option<Difference> {
  let script = shared.lock();
  if model.p_decider != script.parent_decider {
    return Some(Difference::ParentDecider { model: model.p_decider.clone(), system: script.parent_decider.clone() });
  }
  if model.g_decider != script.grandparent_decider {
    return Some(Difference::GrandparentDecider {
      model: model.g_decider.clone(),
      system: script.grandparent_decider.clone(),
    });
  }
  if model.p_post != script.parent_post_restart {
    return Some(Difference::ParentPostRestart {
      model: model.p_post.clone(),
      system: script.parent_post_restart.clone(),
    });
  }
  if model.c_post != script.child_post_restart {
    return Some(Difference::ChildPostRestart {
      model: model.c_post.clone(),
      system: script.child_post_restart.clone(),
    });
  }
  if model.c_pre_replies != script.child_pre_replies {
    return Some(Difference::ChildPreRestartReplies {
      model: model.c_pre_replies.clone(),
      system: script.child_pre_replies.clone(),
    });
  }
  (model.c_post_stop_replies != script.child_post_stop_replies).then(|| Difference::ChildPostStopReplies {
    model: model.c_post_stop_replies.clone(),
    system: script.child_post_stop_replies.clone(),
  })
}

/// Replays one run and returns the first observation that differs.
fn replay<'a>(run: &str, steps: &'a [Step]) -> Result<(), Rejection<'a>> {
  let mut system = with_catcher(run);
  let shared: Shared = Arc::new(spin::Mutex::new(Script::of(run, steps)));
  spawn_family(&mut system, &shared);
  let child = shared.lock().child.clone().expect("the parent started its child");

  for (index, step) in steps.iter().enumerate() {
    let input = step.action == "childThrows";
    if input {
      // The failing message comes from a sender numbered as the model numbers
      // it: the value the failure raises.
      let number = shared.lock().next_value;
      let sender = system.function_ref(&format!("s{number}"), |_: Option<&ActorRef>, _: Message| {});
      shared.lock().senders.push((number, sender.clone()));
      child.tell("fail", sender);
      system.run_until_idle();
    }
    if steps.get(index + 1).is_some_and(|next| next.action != "childThrows") {
      continue;
    }
    if let Some(difference) = first_difference(&step.w.seen, &shared) {
      return Err(Rejection { index, action: &step.action, difference });
    }
  }
  Ok(())
}

#[test]
fn failure_cause_runs_replay_on_the_system() {
  let runs = Traces::load(include_str!("../../../../../bundle/tests/failure_cause_traces.json")).runs();
  assert_eq!(runs.len(), 6, "every replayed run is in the fixture");
  for (run, steps) in runs {
    replay(run, &steps).unwrap_or_else(|rejection| panic!("{run}: {rejection:?}"));
  }
}

fn assert_rejects_mode(mode: &str, fixture: &str, expected: &[(&str, &Rejection<'_>)]) {
  let runs = Traces::load(fixture).runs();
  assert_eq!(runs.len(), expected.len(), "the fixture for {mode} has the expected runs");
  for ((run, steps), &(expected_run, expected_rejection)) in runs.into_iter().zip(expected) {
    assert_eq!(run, expected_run, "run in the fixture for {mode}");
    let Err(rejection) = replay(run, &steps) else {
      panic!("the system replays {run} in the broken mode {mode}");
    };
    assert_eq!(&rejection, expected_rejection, "{mode} in {run}");
  }
}

fn thrown(value: i64) -> Cause {
  Cause { kind: Kind::Thrown, value, original: 0 }
}

#[test]
fn failure_cause_replay_rejects_each_broken_mode() {
  assert_rejects_mode(
    "KindOnly",
    include_str!("../../../../../bundle/tests/failure_cause_kind_only_traces.json"),
    &[(
      "restartHandsTheThrownValueToTheHooksTest",
      &Rejection {
        index: 3,
        action: "restartChild(true)",
        difference: Difference::ParentDecider { model: vec![thrown(0)], system: vec![thrown(1)] },
      },
    )],
  );
  assert_rejects_mode(
    "DropsOriginal",
    include_str!("../../../../../bundle/tests/failure_cause_drops_original_traces.json"),
    &[(
      "aFailedPostRestartWrapsTheRestartCauseTest",
      &Rejection {
        index: 5,
        action: "stopChild",
        difference: Difference::ParentDecider {
          model: vec![thrown(1), Cause { kind: Kind::PostRestart, value: 2, original: 0 }],
          system: vec![thrown(1), Cause { kind: Kind::PostRestart, value: 2, original: 1 }],
        },
      },
    )],
  );
  assert_rejects_mode(
    "PostRestartWithoutCause",
    include_str!("../../../../../bundle/tests/failure_cause_post_restart_without_cause_traces.json"),
    &[(
      "restartHandsTheThrownValueToTheHooksTest",
      &Rejection {
        index: 3,
        action: "restartChild(true)",
        difference: Difference::ChildPostRestart { model: vec![thrown(0)], system: vec![thrown(1)] },
      },
    )],
  );
  // #1542 (Ticket669Spec): a hook that lost the failing message's sender
  // answers the dead letters (0); the child answers sender 1.
  assert_rejects_mode(
    "ClearsSenderBeforePreRestart",
    include_str!("../../../../../bundle/tests/failure_cause_clears_sender_before_pre_restart_traces.json"),
    &[(
      "preRestartRepliesToFailingSenderTest",
      &Rejection {
        index: 3,
        action: "restartChild(true)",
        difference: Difference::ChildPreRestartReplies { model: vec![0], system: vec![1] },
      },
    )],
  );
  assert_rejects_mode(
    "ClearsSenderBeforePostStop",
    include_str!("../../../../../bundle/tests/failure_cause_clears_sender_before_post_stop_traces.json"),
    &[(
      "postStopRepliesToFailingSenderTest",
      &Rejection {
        index: 3,
        action: "stopChild",
        difference: Difference::ChildPostStopReplies { model: vec![0], system: vec![1] },
      },
    )],
  );
}
