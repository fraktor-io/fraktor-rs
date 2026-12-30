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

//! `persistence/src/test/scala/org/apache/pekko/persistence/PersistentActorStashingSpec.scala`.

use std::time::Duration;

use fraktor_actor_kernel::kernel::{
  actor::{
    actor_ref::ActorRef,
    error::IllegalStateError,
    supervision::{ActorError, Directive, FailureCause, SupervisorStrategy},
    Actor, ActorContext, Props,
  },
  message::Message,
};
use fraktor_persistence_kernel::classic::{
  CommandContext, EventsourcedActor, PersistentActorBehavior, RecoveryContext, RecoveryEvent,
};
use fraktor_testkit::{fraktorspec::FraktorSpec, test_kit::TestProbe};

use crate::{
  fixture::{dilated, expect, inmem_setup, single_expect, spec, GetState},
  stepping_journal::{stepping_setup, Stepper, STEPPING_JOURNAL},
};

type Outcome = Result<(), ActorError>;

#[derive(Clone)]
struct Cmd(&'static str);

/// Where an actor calls `unstashAll()` when it receives `Cmd("c")`.
#[derive(Clone, Copy, PartialEq)]
enum Unstash {
  InCommand,
  InHandler,
}

fn event(data: &str) -> Message {
  Message::new(data.to_string())
}

fn data_of(event: &Message) -> String {
  event.downcast_ref::<String>().expect("an event").clone()
}

fn persistent_actor<B: PersistentActorBehavior>(
  spec: &mut FraktorSpec,
  create: impl Fn() -> B + Send + Sync + 'static,
) -> ActorRef {
  spec.system_mut().actor_of(EventsourcedActor::props(create))
}

/// `UserStashPersistentActor` and `UserStashWithinHandlerPersistentActor`.
struct UserStash {
  unstash: Unstash,
  stashed: bool,
}

impl PersistentActorBehavior for UserStash {
  fn persistence_id(&self) -> &str {
    "user-stash"
  }

  fn receive_recover(&mut self, _: &mut RecoveryContext<'_, '_, Self>, _: RecoveryEvent) -> Outcome {
    Ok(())
  }

  fn receive_command(&mut self, context: &mut CommandContext<'_, '_, Self>, message: Message) -> Outcome {
    let Some(Cmd(data)) = message.downcast_ref::<Cmd>() else { return Ok(()) };
    let (sender, self_ref) = (context.sender(), context.self_ref());
    match (*data, self.unstash) {
      | ("a", _) if !self.stashed => {
        context.stash()?;
        self.stashed = true;
      },
      | ("a", _) => sender.tell("a", self_ref),
      | ("b", _) => context.persist(event("b"), |_, context, _| {
        context.sender().tell("b", context.self_ref());
        Ok(())
      })?,
      | ("c", Unstash::InCommand) => {
        context.unstash_all();
        sender.tell("c", self_ref);
      },
      | ("c", Unstash::InHandler) => context.persist(event("c"), |_, context, _| {
        context.sender().tell("c", context.self_ref());
        context.unstash_all();
        Ok(())
      })?,
      | _ => {},
    }
    Ok(())
  }
}

/// `UserStashManyPersistentActor`, `UserStashFailurePersistentActor` and the two that unstash in the handler.
struct UserStashMany {
  unstash: Unstash,
  /// A command that fails the actor.
  failing: Option<&'static str>,
  events: Vec<String>,
  /// Whether `context.become` has replaced the receive function.
  waits_for_c: bool,
}

impl UserStashMany {
  fn receive_c(&self, context: &mut CommandContext<'_, '_, Self>) -> Outcome {
    let in_handler = self.unstash == Unstash::InHandler;
    context.persist(event("c"), move |this, context, event| {
      this.events.push(data_of(&event));
      this.waits_for_c = false;
      if in_handler {
        context.unstash_all();
      }
      Ok(())
    })?;
    if !in_handler {
      context.unstash_all();
    }
    Ok(())
  }
}

impl PersistentActorBehavior for UserStashMany {
  fn persistence_id(&self) -> &str {
    "user-stash-many"
  }

  fn receive_recover(&mut self, _: &mut RecoveryContext<'_, '_, Self>, recovered: RecoveryEvent) -> Outcome {
    if let RecoveryEvent::Event(event) = recovered {
      self.events.push(data_of(&event.payload));
    }
    Ok(())
  }

  fn receive_command(&mut self, context: &mut CommandContext<'_, '_, Self>, message: Message) -> Outcome {
    let data = message.downcast_ref::<Cmd>().map(|Cmd(data)| *data);
    match data {
      | Some("c") if self.waits_for_c => self.receive_c(context),
      | _ if self.waits_for_c => context.stash(),
      | Some(data) if self.failing == Some(data) => Err(IllegalStateError::new("boom".into()).into()),
      | Some(data) => context.persist(event(data), |this, _, event| {
        let data = data_of(&event);
        this.waits_for_c = data == "a";
        this.events.push(data);
        Ok(())
      }),
      | None => {
        if message.is::<GetState>() {
          context.sender().tell(self.events.clone(), context.self_ref());
        }
        Ok(())
      },
    }
  }
}

/// `AsyncStashingPersistentActor` and `AsyncStashingWithinHandlerPersistentActor`.
struct AsyncStashing {
  unstash: Unstash,
  events: Vec<String>,
  stashed: bool,
}

impl PersistentActorBehavior for AsyncStashing {
  fn persistence_id(&self) -> &str {
    "async-stashing"
  }

  fn receive_recover(&mut self, _: &mut RecoveryContext<'_, '_, Self>, _: RecoveryEvent) -> Outcome {
    Ok(())
  }

  fn receive_command(&mut self, context: &mut CommandContext<'_, '_, Self>, message: Message) -> Outcome {
    if message.is::<GetState>() {
      context.sender().tell(self.events.clone(), context.self_ref());
      return Ok(());
    }
    let Some(Cmd(data)) = message.downcast_ref::<Cmd>() else { return Ok(()) };
    if *data == "b" && !self.stashed {
      context.stash()?;
      self.stashed = true;
      return Ok(());
    }
    let unstash = (*data == "c").then_some(self.unstash);
    context.persist_async(event(data), move |this, context, event| {
      this.events.push(data_of(&event));
      if unstash == Some(Unstash::InHandler) {
        context.unstash_all();
      }
      Ok(())
    })?;
    if unstash == Some(Unstash::InCommand) {
      context.unstash_all();
    }
    Ok(())
  }
}

/// `StashWithinHandlerPersistentActor`.
struct StashWithinHandler;

fn stash_within_handler(
  _: &mut StashWithinHandler,
  context: &mut CommandContext<'_, '_, StashWithinHandler>,
  _: Message,
) -> Outcome {
  context.stash()
}

impl PersistentActorBehavior for StashWithinHandler {
  fn persistence_id(&self) -> &str {
    "stash-within-handler"
  }

  fn receive_recover(&mut self, _: &mut RecoveryContext<'_, '_, Self>, _: RecoveryEvent) -> Outcome {
    Ok(())
  }

  fn receive_command(&mut self, context: &mut CommandContext<'_, '_, Self>, message: Message) -> Outcome {
    match message.downcast_ref::<Cmd>() {
      | Some(Cmd("a")) => context.persist(event("a"), stash_within_handler),
      | Some(Cmd("b")) => context.persist_async(event("b"), stash_within_handler),
      | Some(Cmd("c")) => {
        context.persist(event("x"), |_, _, _| Ok(()))?;
        context.defer_async(self, event("c"), stash_within_handler)
      },
      | _ => Ok(()),
    }
  }
}

/// `StashWithinHandlerSupervisor`.
struct StashWithinHandlerSupervisor {
  target: ActorRef,
  child: Option<ActorRef>,
}

impl Actor for StashWithinHandlerSupervisor {
  fn pre_start(&mut self, context: &mut ActorContext<'_>) -> Outcome {
    self.child = Some(context.actor_of_anonymous(EventsourcedActor::props(|| StashWithinHandler)));
    Ok(())
  }

  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Outcome {
    if let (Some(child), true) = (&self.child, message.is::<Cmd>()) {
      child.tell(message, context.self_ref());
    }
    Ok(())
  }

  fn supervisor_strategy(&self) -> SupervisorStrategy {
    let target = self.target.clone();
    SupervisorStrategy::one_for_one(u32::MAX).with_logging_enabled(false).with_decider(
      move |_, cause: &FailureCause| {
        target.tell(cause.message().unwrap_or_default().to_string(), target.no_sender());
        Directive::Resume
      },
    )
  }
}

fn expect_msg(probe: &mut TestProbe, expected: &'static str) {
  expect(probe, &expected);
}

fn expect_events(probe: &mut TestProbe, actor: &ActorRef, expected: &[String]) {
  probe.send(actor, GetState);
  expect(probe, &expected.to_vec());
}

/// `stash`: support user stash operations.
fn supports_user_stash_operations(unstash: Unstash) {
  let mut spec = spec("InmemPersistentActorStashingSpec", inmem_setup());
  let mut probe = TestProbe::new(spec.system_mut());
  let actor = persistent_actor(&mut spec, move || UserStash { unstash, stashed: false });
  for data in ["a", "b", "c"] {
    probe.send(&actor, Cmd(data));
  }
  expect_msg(&mut probe, "b");
  expect_msg(&mut probe, "c");
  expect_msg(&mut probe, "a");
}

fn user_stash_many(spec: &mut FraktorSpec, unstash: Unstash, failing: Option<&'static str>) -> ActorRef {
  persistent_actor(spec, move || UserStashMany { unstash, failing, events: Vec::new(), waits_for_c: false })
}

/// `stashWithSeveralMessages`: support user stash operations with several stashed messages.
fn supports_several_stashed_messages(unstash: Unstash) {
  let mut spec = spec("InmemPersistentActorStashingSpec", inmem_setup());
  let mut probe = TestProbe::new(spec.system_mut());
  let actor = user_stash_many(&mut spec, unstash, None);
  let repeated = |data: [&'static str; 4]| (0..10).flat_map(move |_| data);
  for data in repeated(["a", "b-1", "b-2", "c"]) {
    probe.send(&actor, Cmd(data));
  }
  let expected: Vec<String> = repeated(["a", "c", "b-1", "b-2"]).map(String::from).collect();
  expect_events(&mut probe, &actor, &expected);
}

/// `stashUnderFailures`: support user stash operations under failures.
fn supports_user_stash_under_failures(unstash: Unstash) {
  let mut spec = spec("InmemPersistentActorStashingSpec", inmem_setup());
  let mut probe = TestProbe::new(spec.system_mut());
  let actor = user_stash_many(&mut spec, unstash, Some("b-2"));
  let bs = ["b-1", "b-2", "b-3", "b-4", "b-5", "b-6", "b-7", "b-8", "b-9", "b-10"];
  for data in ["a"].into_iter().chain(bs).chain(["c"]) {
    probe.send(&actor, Cmd(data));
  }
  let kept = bs.into_iter().filter(|data| *data != "b-2");
  let expected: Vec<String> = ["a", "c"].into_iter().chain(kept).map(String::from).collect();
  expect_events(&mut probe, &actor, &expected);
}

/// `SteppingInMemPersistentActorStashingSpec.stash`: handle async callback not happening until next message has been
/// stashed.
fn handles_async_callback_after_the_next_message_is_stashed(unstash: Unstash) {
  let mut spec = spec("SteppingInMemPersistentActorStashingSpec", stepping_setup());
  let mut probe = TestProbe::new(spec.system_mut());
  let actor = persistent_actor(&mut spec, move || AsyncStashing { unstash, events: Vec::new(), stashed: false });
  let mut journal = Stepper::of(&mut spec, STEPPING_JOURNAL);

  // The initial read of the highest sequence number.
  journal.step();
  probe.send(&actor, Cmd("a"));
  probe.send(&actor, Cmd("b"));
  // Let the write end, after the stash.
  journal.step();
  probe.send(&actor, Cmd("c"));
  // The writes of c and b.
  journal.step();
  journal.step();

  let expected = ["a", "c", "b"].map(String::from).to_vec();
  spec.await_assert(dilated(Duration::from_secs(3)), dilated(Duration::from_millis(100)), || {
    probe.send(&actor, GetState);
    assert_eq!(probe.expect_msg_type_within::<Vec<String>>(dilated(Duration::from_secs(1))), expected);
  });
}

// Stashing in a persistent actor must: support user stash operations
#[test]
fn support_user_stash_operations() {
  supports_user_stash_operations(Unstash::InCommand);
}

// Stashing in a persistent actor must: support user stash operations with several stashed messages
#[test]
fn support_user_stash_operations_with_several_stashed_messages() {
  supports_several_stashed_messages(Unstash::InCommand);
}

// Stashing in a persistent actor must: support user stash operations under failures
#[test]
fn support_user_stash_operations_under_failures() {
  supports_user_stash_under_failures(Unstash::InCommand);
}

// Stashing(unstashAll called in handler) in a persistent actor must: support user stash operations
#[test]
fn unstash_all_in_handler_support_user_stash_operations() {
  supports_user_stash_operations(Unstash::InHandler);
}

// Stashing(unstashAll called in handler) in a persistent actor must:
// support user stash operations with several stashed messages
#[test]
fn unstash_all_in_handler_support_user_stash_operations_with_several_stashed_messages() {
  supports_several_stashed_messages(Unstash::InHandler);
}

// Stashing(unstashAll called in handler) in a persistent actor must: support user stash operations under failures
#[test]
fn unstash_all_in_handler_support_user_stash_operations_under_failures() {
  supports_user_stash_under_failures(Unstash::InHandler);
}

// Stashing(stash called in handler) in a persistent actor must: fail when calling stash in persist handler
#[test]
fn fail_when_calling_stash_in_persist_handler() {
  let mut spec = spec("InmemPersistentActorStashingSpec", inmem_setup());
  let mut probe = TestProbe::new(spec.system_mut());
  let target = probe.ref_handle();
  let supervisor = Props::new(move || StashWithinHandlerSupervisor { target: target.clone(), child: None });
  let actor = spec.system_mut().actor_of(supervisor);
  for data in ["a", "b", "c"] {
    probe.send(&actor, Cmd(data));
    let message = probe.expect_msg_type_within::<String>(single_expect());
    assert!(message.starts_with("Do not call stash"), "{data}: {message}");
  }
}

// Stashing in a persistent actor mixed with persistAsync must:
// handle async callback not happening until next message has been stashed
#[test]
fn persist_async_handle_async_callback_after_the_next_message_is_stashed() {
  handles_async_callback_after_the_next_message_is_stashed(Unstash::InCommand);
}

// Stashing(unstashAll called in handler) in a persistent actor mixed with persistAsync must:
// handle async callback not happening until next message has been stashed
#[test]
fn unstash_all_in_handler_with_persist_async_handle_async_callback_after_the_next_message_is_stashed() {
  handles_async_callback_after_the_next_message_is_stashed(Unstash::InHandler);
}
