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

// Replays `specs/guardian_delivery.qnt` traces against Pekko v2.0.0 behaviour:
// `Kill` fails a guardian and `PoisonPill` stops it (`ActorCell.scala:594-595`);
// the root's failure is logged once as "guardian {} failed, shutting down!"
// (`ActorRefProvider.scala:485-488`), a later `/system` failure as "guardian
// failed, shutting down system" (`ActorRefProvider.scala:525-529`); a message
// left in a guardian going down reaches dead letters with its own sender and
// recipient (`dispatch/Mailbox.scala:354-369`, `dispatch/Mailboxes.scala:70-71`).
// `ActorSystem.stop` stops `/user` itself, which ends the system, and stops a
// top-level actor through an ordinary `StopChild` to `/user`
// (`ActorSystem.scala:970-978`, `ActorRefProvider.scala:326-329`, `:620-627`).

use std::sync::{mpsc, Arc};

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_kernel::kernel::actor::actor_ref::ActorRef;
use fraktor_actor_kernel::kernel::actor::actor_system::ActorSystem;
use fraktor_actor_kernel::kernel::actor::{dead_letter::DeadLetter, Kill, PoisonPill};
use fraktor_actor_kernel::kernel::event::EventClass;
use fraktor_actor_kernel::kernel::message::Message;
use serde::Deserialize;

use crate::{ErrorEvent, World};

use std::panic;
#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Step {
  input: String,
  system_terminated: bool,
  errors: Vec<ErrorEvent>,
  root_kill_letters: Vec<(String, String)>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct StopStep {
  input: String,
  child_stopped: bool,
  system_terminated: bool,
  errors: Vec<ErrorEvent>,
  child_letters: Vec<String>,
}

// Written by scripts/guardian_delivery_traces.py; the direct /user run is
// replayed in user_guardian_child_terminated_spec.rs.
#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Traces {
  overlapping_stop_test: Vec<Step>,
  down_root_test: Vec<Step>,
  user_stop_test: Vec<StopStep>,
  top_level_stop_test: Vec<StopStep>,
}

const USER_STOP: &[&str] = &["ready", "stop_user", "drain"];
const TOP_LEVEL_STOP: &[&str] = &["ready", "tell_child", "stop_child", "run_child", "drain"];

/// The first step after which the guardians differ from a run, and the
/// fields of the run that differ there.
#[derive(Debug, PartialEq)]
struct Divergence {
  input: String,
  fields: Vec<&'static str>,
}

impl Divergence {
  fn at(input: &str, fields: &[&'static str]) -> Self {
    Self { input: input.to_string(), fields: fields.to_vec() }
  }
}

fn traces() -> Traces {
  traces_from(include_str!("../guardian_delivery_traces.json"))
}

fn traces_from(text: &str) -> Traces {
  itf::from_str(text).expect("decode the guardian delivery traces")
}

/// Whether replaying `steps` fails one of its comparisons.
fn replay_fails(steps: Vec<Step>, expected_inputs: &[&str]) -> bool {
  panic::catch_unwind(panic::AssertUnwindSafe(|| replay(steps, expected_inputs))).is_err()
}

/// Records what `pick` takes from each dead letter of `world`.
fn observe_dead_letters<T, F>(world: &mut World, pick: F) -> (ActorSystem, mpsc::Receiver<T>)
where
  T: Send + 'static,
  F: Fn(&DeadLetter) -> Option<T> + Send + Sync + 'static,
{
  let (record, letters) = mpsc::channel();
  // Root failure stops the system branch. Keep the observer in another system.
  let mut outside = ActorSystem::new("Outside", Arc::new(ChannelBoundary::new()));
  let listener = outside.function_ref("dead-letter-observer", move |_, message: Message| {
    if let Some(picked) = message.downcast_ref::<DeadLetter>().and_then(&pick) {
      record.send(picked).expect("the recorder is live");
    }
  });
  world.system.event_stream().subscribe(Some(listener), EventClass::of::<DeadLetter>());
  world.system.run_until_idle();
  (outside, letters)
}

fn observe_kills(world: &mut World) -> (ActorSystem, mpsc::Receiver<(ActorRef, ActorRef)>) {
  observe_dead_letters(world, |letter| {
    letter.message().is::<Kill>().then(|| (letter.sender().clone(), letter.recipient().clone()))
  })
}

fn replay(steps: Vec<Step>, expected_inputs: &[&str]) {
  let inputs: Vec<_> = steps.iter().map(|step| step.input.as_str()).collect();
  assert_eq!(inputs.as_slice(), expected_inputs);

  let mut world = World::with_a_and_b();
  let root = world.root_guardian();
  let a = world.system.resolve_actor_ref(&World::path(&["user", "a"]));
  let observer = inputs.contains(&"kill_root_direct").then(|| observe_kills(&mut world));

  let mut observed = Vec::new();
  for step in steps {
    let input = step.input.as_str();
    match input {
      | "ready" => {},
      | "drain" => world.system.run_until_idle(),
      | _ => {
        assert!(!world.system.is_terminated(), "the boundary closed before {input}");
        match input {
          | "poison_user_selected" => world.tell_guardian(&["user"], PoisonPill),
          | "kill_root_selected" => world.tell_guardian(&[], Kill),
          | "kill_system_selected" => world.tell_guardian(&["system"], Kill),
          | "kill_root_direct" => root.tell(Kill, a.clone()),
          | _ => panic!("unknown guardian shutdown input {input}"),
        }
        assert!(world.system.run_one(), "run_one did not deliver {input}");
      },
    }
    assert_eq!(world.errors(), step.errors, "{input}: guardian errors");
    let expected: Vec<_> = step
      .root_kill_letters
      .iter()
      .map(|(sender, recipient)| {
        assert_eq!((sender.as_str(), recipient.as_str()), ("a", "root"));
        (a.clone(), root.clone())
      })
      .collect();
    if let Some((_, kills)) = &observer {
      observed.extend(kills.try_iter());
    }
    assert_eq!(observed, expected, "{input}: root Kill dead letters");
    if matches!(input, "ready" | "drain") {
      assert_eq!(world.system.is_terminated(), step.system_terminated, "{input}: system terminated");
    }
  }
}

#[test]
fn guardian_delivery_replay_m2() {
  replay(
    traces().overlapping_stop_test,
    &["ready", "poison_user_selected", "kill_root_selected", "kill_system_selected", "drain"],
  );
}

#[test]
fn guardian_delivery_replay_m14() {
  replay(traces().down_root_test, &["ready", "kill_root_selected", "kill_root_direct", "drain"]);
}

// Negative controls (#739): the same runs of a copy of the spec with one
// change, written by scripts/guardian_delivery_traces.py. The real guardians
// must not replay them.
#[test]
fn guardian_delivery_replay_m2_rejects_a_root_stop_that_leaves_system_up() {
  let mutant = traces_from(include_str!("../guardian_delivery_root_leaves_system_traces.json"));
  assert!(replay_fails(
    mutant.overlapping_stop_test,
    &["ready", "poison_user_selected", "kill_root_selected", "kill_system_selected", "drain"],
  ));
}

#[test]
fn guardian_delivery_replay_m14_rejects_a_down_root_that_drops_kill() {
  let mutant = traces_from(include_str!("../guardian_delivery_down_root_drops_traces.json"));
  assert!(replay_fails(mutant.down_root_test, &["ready", "kill_root_selected", "kill_root_direct", "drain"]));
}

/// Replays a stop run on `/user/a`, which has no child, and returns the
/// first step after which the guardians differ from it.
fn replay_stop(steps: Vec<StopStep>, expected_inputs: &[&str]) -> Result<(), Divergence> {
  let inputs: Vec<_> = steps.iter().map(|step| step.input.as_str()).collect();
  assert_eq!(inputs.as_slice(), expected_inputs);

  let mut world = World::with_a();
  let user = world.user_guardian();
  let a = world.system.resolve_actor_ref(&World::path(&["user", "a"]));
  let recipient = a.clone();
  let (_outside, letters) = observe_dead_letters(&mut world, move |letter| {
    letter.message().downcast_ref::<&'static str>().copied().filter(|_| letter.recipient() == &recipient)
  });

  let mut child_letters = Vec::new();
  for step in steps {
    let input = step.input.as_str();
    match input {
      | "ready" => {},
      | "tell_child" => a.tell("hello", world.system.dead_letters()),
      | "stop_user" => world.system.stop(&user),
      | "stop_child" => world.system.stop(&a),
      | "run_child" => assert!(world.system.run_one(), "run_one did not deliver {input}"),
      | "drain" => world.system.run_until_idle(),
      | _ => panic!("unknown guardian stop input {input}"),
    }
    child_letters.extend(letters.try_iter());
    let fields: Vec<_> = [
      ("childStopped", world.system.is_actor_terminated(&a) != step.child_stopped),
      ("systemTerminated", world.system.is_terminated() != step.system_terminated),
      ("errors", world.errors() != step.errors),
      ("childLetters", child_letters != step.child_letters),
    ]
    .into_iter()
    .filter_map(|(field, differs)| differs.then_some(field))
    .collect();
    if !fields.is_empty() {
      return Err(Divergence { input: step.input, fields });
    }
  }
  Ok(())
}

#[test]
fn guardian_delivery_replay_user_stop() {
  assert_eq!(replay_stop(traces().user_stop_test, USER_STOP), Ok(()));
}

#[test]
fn guardian_delivery_replay_top_level_stop() {
  assert_eq!(replay_stop(traces().top_level_stop_test, TOP_LEVEL_STOP), Ok(()));
}

// Negative controls in the form of #980: the real guardians must first
// differ from the mutant at the step and in the fields that the mutant breaks.
#[test]
fn guardian_delivery_replay_user_stop_rejects_a_stop_that_leaves_the_system_up() {
  let mutant = traces_from(include_str!("../guardian_delivery_user_stop_leaves_system_traces.json"));
  assert_eq!(
    replay_stop(mutant.user_stop_test, USER_STOP),
    Err(Divergence::at("drain", &["childStopped", "systemTerminated"]))
  );
}

#[test]
fn guardian_delivery_replay_top_level_stop_rejects_a_terminate_sent_to_the_child() {
  let mutant = traces_from(include_str!("../guardian_delivery_top_level_terminate_direct_traces.json"));
  assert_eq!(
    replay_stop(mutant.top_level_stop_test, TOP_LEVEL_STOP),
    Err(Divergence::at("run_child", &["childStopped", "childLetters"]))
  );
}
