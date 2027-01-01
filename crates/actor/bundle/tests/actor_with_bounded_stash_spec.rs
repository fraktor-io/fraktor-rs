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

// Ported from Pekko v2.0.0 (SHA 9fbd2283b1cf701c90a1223bf621942c191db61f):
//   actor-tests/src/test/scala/org/apache/pekko/actor/ActorWithBoundedStashSpec.scala
//
// The original's five cases under "An Actor with Stash must" are kept as
// one test each. The original gives the dispatcher and mailbox definitions
// as HOCON text; the port gives the same definitions as typed
// `DispatchSettings` values (design issue-192-specs.md section 1.2 and the
// faithfulness note E2 in section 5): dispatcher-1 and mailbox-1 are a
// bounded mailbox of capacity 10 with a stash capacity of 20,
// dispatcher-2 and mailbox-2 are a bounded mailbox of capacity 100 with a
// stash capacity of 20, and the aliases chain aliased-2 -> aliased-1 ->
// dispatcher-1. The original's `try { stash() } catch {
// StashOverflowException }` is a match on the `Err` of `ActorContext::stash`.

use std::num::NonZeroUsize;
use std::sync::Arc;
use std::time::Duration;

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_adaptor_std::{condvar::CondvarSignalFactory, thread_pool::ThreadPoolExecutorFactory, UnwindCatcher};
use fraktor_actor_kernel::kernel::actor::actor_ref::ActorRef;
use fraktor_actor_kernel::kernel::actor::actor_system::ActorSystem;
use fraktor_actor_kernel::kernel::actor::dispatch_settings::{DispatchSettings, MailboxDefinition, PushTimeout};
use fraktor_actor_kernel::kernel::actor::setup::ActorSystemSetup;
use fraktor_actor_kernel::kernel::actor::{
  dead_letter::DeadLetter,
  error::StashError,
  logging::{Error, LogEvent},
  Actor, ActorContext, PoisonPill, Props,
};
use fraktor_actor_kernel::kernel::dispatch::{DispatcherPrerequisites, Dispatchers, Throughput, DEFAULT_DISPATCHER_ID};
use fraktor_actor_kernel::kernel::event::EventClass;
use fraktor_actor_kernel::kernel::message::Message;
use fraktor_testkit::test_kit::TestKit;

use fraktor_actor_kernel::kernel::actor::supervision::ActorError;
const HELLOS: [&str; 21] = [
  "hello1", "hello2", "hello3", "hello4", "hello5", "hello6", "hello7", "hello8", "hello9", "hello10", "hello11",
  "hello12", "hello13", "hello14", "hello15", "hello16", "hello17", "hello18", "hello19", "hello20", "hello21",
];

fn text_of(message: &Message) -> &str {
  message.downcast_ref::<&'static str>().copied().unwrap_or("")
}

fn settings(push_timeout: PushTimeout) -> DispatchSettings {
  let mut settings = DispatchSettings::new();
  settings.define_dispatcher("my-dispatcher-1", MailboxDefinition::bounded(10, 20).with_push_timeout(push_timeout));
  settings.define_dispatcher("my-dispatcher-2", MailboxDefinition::bounded(100, 20).with_push_timeout(push_timeout));
  settings.define_mailbox("my-mailbox-1", MailboxDefinition::bounded(10, 20).with_push_timeout(push_timeout));
  settings.define_mailbox("my-mailbox-2", MailboxDefinition::bounded(100, 20).with_push_timeout(push_timeout));
  settings.define_dispatcher("my-dispatcher-3", MailboxDefinition::bounded(3, 20).with_push_timeout(push_timeout));
  settings.alias_dispatcher("my-aliased-dispatcher-1", "my-dispatcher-1");
  settings.alias_dispatcher("my-aliased-dispatcher-2", "my-aliased-dispatcher-1");
  settings
}

fn kit_second() -> TestKit {
  kit()
}

fn kit() -> TestKit {
  let pool = Arc::new(ThreadPoolExecutorFactory::new(NonZeroUsize::new(4).expect("non-zero threads")));
  let dispatchers = Dispatchers::with_defaults().with_executor(DEFAULT_DISPATCHER_ID, pool, Throughput::new(5));
  let setup = ActorSystemSetup::empty()
    .with_setup(DispatcherPrerequisites::new(Arc::new(CondvarSignalFactory)))
    .with_setup(dispatchers)
    .with_setup(settings(PushTimeout::from_duration(Duration::from_millis(500))));
  let system = ActorSystem::with_setup_and_failure_catcher(
    "ActorWithBoundedStashSpec",
    Arc::new(ChannelBoundary::new()),
    setup,
    Arc::new(UnwindCatcher),
  );
  TestKit::new(system)
}

fn manual_kit() -> TestKit {
  let setup = ActorSystemSetup::empty().with_setup(settings(PushTimeout::ZERO));
  let system = ActorSystem::with_setup_and_failure_catcher(
    "ActorWithBoundedStashSpec",
    Arc::new(ChannelBoundary::new()),
    setup,
    Arc::new(UnwindCatcher),
  );
  TestKit::new(system)
}

// Original: `StashingActor`. Stashes every "hello" and answers "ok"; on
// "world" it switches to a behaviour that stashes everything it receives
// and unstashes. The unstashed messages are therefore stashed again.
struct StashingActor {
  after_world: bool,
}

impl Actor for StashingActor {
  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if self.after_world {
      context.stash()?;
      return Ok(());
    }
    let text = text_of(&message);
    if text == "world" {
      self.after_world = true;
      context.unstash_all();
    } else if text.starts_with("hello") {
      context.stash()?;
      let sender = context.sender();
      context.tell(&sender, "ok");
    };
    Ok(())
  }
}

// Original: `StashingActorWithOverflow`. Counts the stashed messages; the
// twenty-first stash overflows, is answered with "STASHOVERFLOW", and the
// actor stops itself.
struct StashingActorWithOverflow {
  stashed: usize,
}

impl Actor for StashingActorWithOverflow {
  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if !text_of(&message).starts_with("hello") {
      return Ok(());
    }
    self.stashed += 1;
    let sender = context.sender();
    match context.stash() {
      | Ok(()) => context.tell(&sender, "ok"),
      | Err(_) => {
        if self.stashed == 21 {
          context.tell(&sender, "STASHOVERFLOW");
          let me = context.self_ref();
          context.stop(&me);
        } else {
          context.tell(&sender, "Unexpected StashOverflowException");
        }
      },
    };
    Ok(())
  }
}

fn expect_dead_letter(kit: &mut TestKit, expected: &'static str, sender: &ActorRef, recipient: &ActorRef) {
  let dead = kit.expect_msg_type::<DeadLetter>();
  assert_eq!(dead.message().downcast_ref::<&'static str>().copied(), Some(expected), "dead letter message");
  assert!(dead.sender() == sender, "dead letter sender for {expected}");
  assert!(dead.recipient() == recipient, "dead letter recipient for {expected}");
}

// Original: `testDeadLetters`.
fn test_dead_letters(kit: &mut TestKit, stasher: ActorRef) {
  let test_actor = kit.test_actor();
  kit.system().event_stream().subscribe(Some(test_actor.clone()), EventClass::of::<DeadLetter>());
  for text in &HELLOS[..11] {
    stasher.tell(*text, test_actor.clone());
    kit.expect_msg("ok");
  }
  stasher.tell("world", test_actor.clone());
  expect_dead_letter(kit, "hello1", &test_actor, &stasher);
  stasher.tell(PoisonPill, test_actor.clone());
  for text in &HELLOS[1..11] {
    expect_dead_letter(kit, text, &test_actor, &stasher);
  }
}

// Original: `testStashOverflowException`.
fn test_stash_overflow(kit: &mut TestKit, stasher: ActorRef) {
  let test_actor = kit.test_actor();
  kit.system().event_stream().subscribe(Some(test_actor.clone()), EventClass::of::<DeadLetter>());
  for text in &HELLOS[..20] {
    stasher.tell(*text, test_actor.clone());
    kit.expect_msg("ok");
  }
  stasher.tell("hello21", test_actor.clone());
  kit.expect_msg("STASHOVERFLOW");
  for text in &HELLOS[..20] {
    expect_dead_letter(kit, text, &test_actor, &stasher);
  }
}

// Original: "end up in DeadLetters in case of a capacity violation when configured via dispatcher"
#[test]
fn bounded_stash_dead_letters_on_unstash_overflow_via_dispatcher() {
  let mut kit = kit();
  let stasher =
    kit.system_mut().actor_of(Props::new(|| StashingActor { after_world: false }).with_dispatcher("my-dispatcher-1"));
  test_dead_letters(&mut kit, stasher);
}

// Original: "end up in DeadLetters in case of a capacity violation when configured via mailbox"
#[test]
fn bounded_stash_dead_letters_on_unstash_overflow_via_mailbox() {
  let mut kit = kit();
  let stasher =
    kit.system_mut().actor_of(Props::new(|| StashingActor { after_world: false }).with_mailbox("my-mailbox-1"));
  test_dead_letters(&mut kit, stasher);
}

// Original: "throw a StashOverflowException in case of a stash capacity violation when configured via dispatcher"
#[test]
fn bounded_stash_overflows_at_the_twenty_first_stash_via_dispatcher() {
  let mut kit = kit();
  let stasher = kit
    .system_mut()
    .actor_of(Props::new(|| StashingActorWithOverflow { stashed: 0 }).with_dispatcher("my-dispatcher-2"));
  test_stash_overflow(&mut kit, stasher);
}

// Original: "throw a StashOverflowException in case of a stash capacity violation when configured via mailbox"
#[test]
fn bounded_stash_overflows_at_the_twenty_first_stash_via_mailbox() {
  let mut kit = kit();
  let stasher =
    kit.system_mut().actor_of(Props::new(|| StashingActorWithOverflow { stashed: 0 }).with_mailbox("my-mailbox-2"));
  test_stash_overflow(&mut kit, stasher);
}

// `StashOverflowException` mixes in `NoStackTrace` (Stash.scala:284), so the supervisor's log of an
// actor that passes it on has no stack trace (Logging.scala:1167, #4051). Every other failure has one.
#[test]
fn a_passed_on_stash_overflow_is_logged_without_a_stack_trace() {
  for (stashes_twice, is_no_stack_trace) in [(false, true), (true, false)] {
    let mut kit = manual_kit();
    let test_actor = kit.test_actor();
    kit.system().event_stream().subscribe(Some(test_actor.clone()), EventClass::of::<Error>());
    let stasher =
      kit.system_mut().actor_of(Props::new(move || PassingOn { stashes_twice }).with_mailbox("my-mailbox-2"));
    for text in &HELLOS[..if stashes_twice { 1 } else { 21 }] {
      stasher.tell(*text, test_actor.clone());
    }
    let logged = kit.expect_msg_type::<Error>();
    let overflowed = logged.with_cause_ref(|error: &StashError| matches!(error, StashError::Overflow(_)));
    assert_eq!(overflowed, Ok(Some(is_no_stack_trace)));
    assert_eq!(logged.cause_is_no_stack_trace(), is_no_stack_trace);
    assert_eq!(logged.cause_stack_trace().is_none(), is_no_stack_trace);
  }
}

/// Stashes each message, or the first one twice, and fails with what `stash` answers.
struct PassingOn {
  stashes_twice: bool,
}

impl Actor for PassingOn {
  fn receive(&mut self, context: &mut ActorContext<'_>, _message: Message) -> Result<(), ActorError> {
    context.stash()?;
    if self.stashes_twice {
      context.stash()?;
    }
    Ok(())
  }
}

// Original: "get stash capacity from aliased dispatchers"
#[test]
fn bounded_stash_resolves_stash_capacity_through_dispatcher_aliases() {
  let mut kit = kit();
  let stasher = kit
    .system_mut()
    .actor_of(Props::new(|| StashingActor { after_world: false }).with_dispatcher("my-aliased-dispatcher-2"));
  test_dead_letters(&mut kit, stasher);
  // The alias resolves the stash capacity of 20 as well: through the
  // alias, the overflow case also ends at the twenty-first stash. The
  // alias points at dispatcher-1, whose mailbox capacity is 10, so at
  // the stop the ten oldest stashed messages overflow newest victim
  // first and the remaining ten follow in order.
  let mut kit = kit_second();
  let stasher = kit
    .system_mut()
    .actor_of(Props::new(|| StashingActorWithOverflow { stashed: 0 }).with_dispatcher("my-aliased-dispatcher-2"));
  let test_actor = kit.test_actor();
  kit.system().event_stream().subscribe(Some(test_actor.clone()), EventClass::of::<DeadLetter>());
  for text in &HELLOS[..20] {
    stasher.tell(*text, test_actor.clone());
    kit.expect_msg("ok");
  }
  stasher.tell("hello21", test_actor.clone());
  kit.expect_msg("STASHOVERFLOW");
  for text in HELLOS[..10].iter().rev() {
    expect_dead_letter(&mut kit, text, &test_actor, &stasher);
  }
  for text in &HELLOS[10..20] {
    expect_dead_letter(&mut kit, text, &test_actor, &stasher);
  }
}

// Regression (review of #192), not a ported case: at stop, the
// messages already queued for the actor share the mailbox capacity,
// so the overflow at stop counts them. A sender inside the system
// queues "die" and the two late messages in one turn, so the late
// messages are certainly in the local queue when the stop runs.
struct StashingActorThatStops;

impl Actor for StashingActorThatStops {
  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    let text = text_of(&message);
    if text == "die" {
      let me = context.self_ref();
      context.stop(&me);
    } else if text.starts_with("hello") {
      context.stash()?;
      let sender = context.sender();
      context.tell(&sender, "ok");
    };
    Ok(())
  }
}

struct BacklogSender {
  stasher: ActorRef,
}

impl Actor for BacklogSender {
  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if text_of(&message) == "go" {
      context.tell(&self.stasher, "die");
      context.tell(&self.stasher, "late1");
      context.tell(&self.stasher, "late2");
    };
    Ok(())
  }
}

#[test]
fn bounded_stash_stop_counts_the_queued_backlog_against_the_mailbox_capacity() {
  let mut kit = manual_kit();
  let stasher = kit.system_mut().actor_of(Props::new(|| StashingActorThatStops).with_dispatcher("my-dispatcher-3"));
  let test_actor = kit.test_actor();
  kit.system().event_stream().subscribe(Some(test_actor.clone()), EventClass::of::<DeadLetter>());
  for text in &HELLOS[..3] {
    stasher.tell(*text, test_actor.clone());
    kit.expect_msg("ok");
  }
  let sender = kit.system_mut().actor_of(Props::new({
    let stasher = stasher.clone();
    move || BacklogSender { stasher: stasher.clone() }
  }));
  sender.tell("go", test_actor.clone());
  expect_dead_letter(&mut kit, "hello2", &test_actor, &stasher);
  expect_dead_letter(&mut kit, "hello1", &test_actor, &stasher);
  expect_dead_letter(&mut kit, "hello3", &test_actor, &stasher);
  expect_dead_letter(&mut kit, "late1", &sender, &stasher);
  expect_dead_letter(&mut kit, "late2", &sender, &stasher);
}
