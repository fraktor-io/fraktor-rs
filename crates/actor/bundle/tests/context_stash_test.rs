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

// Regression cases for `ActorContext::stash` and `ActorContext::unstash_all`.
//
// These are not ported from a Pekko test file and are not counted in the
// ledger. They pin the parts of Pekko's `UnrestrictedStash` contract that the
// two ported FSM cases (AbstractFSMActorTest and AbstractFSMWithStashActorTest)
// do not reach:
//
// - `unstashAll` prepends the stash to the mailbox, so stashed messages are
//   handled before messages that were already queued for the actor, whether
//   they wait at the shard boundary (sent from outside) or in the shard's local
//   queue (sent by an actor of the same shard).
// - The stash is first in, first out.
// - `preRestart` returns the stash to the mailbox, so the new instance
//   handles it.
// - A stop releases the stash (Pekko hands it to dead letters; where it goes is
//   pinned by the executor's unit test, because the port's dead letters do not
//   publish a `DeadLetter` event yet), and a new actor built from the same
//   recipe starts with an empty stash.
// - Terminating the system releases every stash while the system value is
//   still held, as it releases the queues.
// - An unstashed `Terminated` is re-received, and an `unwatch` of its target
//   right after `unstashAll` cancels it, because Pekko's `enqueueFirst` queues
//   it again as a DeathWatch notice (`terminatedQueuedFor`). The first case is
//   the runtime contract of ActorWithStashSpec's "re-receive unstashed
//   Terminated messages", which `actor_with_stash_spec.rs` ports.
// - Notices for one watched actor share one DeathWatch record, as Pekko keys
//   `terminatedQueued` by the actor: two stashed `Terminated` for the same
//   target are re-received once, while each other target keeps its own.
// - A delivery may stash again after `unstashAll` emptied the stash, because
//   Pekko only refuses the delivery that is the stash's newest entry.
// - A stash that the stop hook returns to the mailbox is released by the stop.
// - A refused `stash` answers with a typed `StashError` and never panics. An
//   actor that returns it from `receive` fails with it, as an uncaught
//   exception of `stash()` reaches the supervisor in Pekko.

use fraktor_testkit::test_kit_extension::TestTimeFactor;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_kernel::kernel::actor::actor_ref::ActorRef;
use fraktor_actor_kernel::kernel::actor::actor_system::ActorSystem;
use fraktor_actor_kernel::kernel::actor::dispatch_settings::{DispatchSettings, MailboxDefinition};
use fraktor_actor_kernel::kernel::actor::error::{StashError, StashOverflowError};
use fraktor_actor_kernel::kernel::actor::setup::ActorSystemSetup;
use fraktor_actor_kernel::kernel::actor::supervision::{Directive, FailureCause, SupervisorStrategy};
use fraktor_actor_kernel::kernel::actor::{Actor, ActorContext, Props, Terminated};
use fraktor_actor_kernel::kernel::message::Message;
use fraktor_testkit::fraktorspec::FraktorSpec;
use fraktor_testkit::test_kit::TestProbe;

use core::time::Duration;
use fraktor_actor_kernel::kernel::actor::supervision::ActorError;
use std::sync::Mutex;
const SPEC_SYSTEM_NAME: &str = "ContextStashTest";

fn text_of(message: &Message) -> &'static str {
  message.downcast_ref::<&'static str>().copied().unwrap_or("<not a text>")
}

// Stashes every message until `go`, then unstashes and tells the probe every
// text it receives. A `ping` while stashing answers `pong`, so a test knows the
// messages before it have been stashed. A `crash` fails the actor; the
// restarted instance starts in the forwarding mode, so it shows what the
// restart put back.
struct Stasher {
  probe: ActorRef,
  forwarding: bool,
}

impl Stasher {
  fn props(probe: ActorRef) -> Props {
    Props::new(move || Stasher { probe: probe.clone(), forwarding: false })
  }
}

impl Actor for Stasher {
  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    match text_of(&message) {
      | "crash" => panic!("crash (expected)"),
      | "ping" if !self.forwarding => context.tell(&self.probe, "pong"),
      | "go" if !self.forwarding => {
        self.forwarding = true;
        context.unstash_all();
      },
      | _ if !self.forwarding => context.stash()?,
      | _ => context.tell(&self.probe, message),
    };
    Ok(())
  }

  fn post_restart(&mut self, _context: &mut ActorContext<'_>, _reason: &FailureCause) -> Result<(), ActorError> {
    self.forwarding = true;
    Ok(())
  }
}

// Sends the texts it is given to `target` in one delivery, so they all land in
// the shard's local queue before `target` handles the first one.
struct Burst {
  target: ActorRef,
  texts: &'static [&'static str],
}

impl Actor for Burst {
  fn receive(&mut self, context: &mut ActorContext<'_>, _message: Message) -> Result<(), ActorError> {
    for text in self.texts {
      context.tell(&self.target, *text);
    }
    Ok(())
  }
}

fn expect_texts(probe: &mut TestProbe, expected: &[&str]) {
  for text in expected {
    probe.expect_msg(*text);
  }
}

#[test]
fn unstash_all_puts_the_stash_ahead_of_messages_waiting_at_the_boundary() {
  let mut spec = FraktorSpec::new(SPEC_SYSTEM_NAME);
  let mut probe = TestProbe::new(spec.system_mut());
  let stasher = spec.system_mut().actor_of(Stasher::props(probe.ref_handle()));
  let sender = spec.system().dead_letters();

  for text in ["a", "b", "go", "c"] {
    stasher.tell(text, sender.clone());
  }

  expect_texts(&mut probe, &["a", "b", "c"]);
  spec.terminate();
}

#[test]
fn unstash_all_puts_the_stash_ahead_of_messages_in_the_local_queue() {
  let mut spec = FraktorSpec::new(SPEC_SYSTEM_NAME);
  let mut probe = TestProbe::new(spec.system_mut());
  let stasher = spec.system_mut().actor_of(Stasher::props(probe.ref_handle()));
  let burst = spec.system_mut().actor_of(Props::new({
    let target = stasher;
    move || Burst { target: target.clone(), texts: &["a", "b", "go", "c", "d"] }
  }));

  burst.tell("start", spec.system().dead_letters());

  expect_texts(&mut probe, &["a", "b", "c", "d"]);
  spec.terminate();
}

#[test]
fn unstash_all_keeps_the_stash_first_in_first_out_across_rounds() {
  let mut spec = FraktorSpec::new(SPEC_SYSTEM_NAME);
  let mut probe = TestProbe::new(spec.system_mut());
  let stasher = spec.system_mut().actor_of(Stasher::props(probe.ref_handle()));
  let sender = spec.system().dead_letters();

  for text in ["1", "2", "3", "4", "5", "go"] {
    stasher.tell(text, sender.clone());
  }

  expect_texts(&mut probe, &["1", "2", "3", "4", "5"]);
  spec.terminate();
}

#[test]
fn a_restart_returns_the_stash_to_the_new_instance_before_later_messages() {
  let mut spec = FraktorSpec::new(SPEC_SYSTEM_NAME);
  let mut probe = TestProbe::new(spec.system_mut());
  let stasher = spec.system_mut().actor_of(Stasher::props(probe.ref_handle()));
  let sender = spec.system().dead_letters();

  for text in ["a", "b", "crash", "c"] {
    stasher.tell(text, sender.clone());
  }

  expect_texts(&mut probe, &["a", "b", "c"]);
  spec.terminate();
}

// A payload that counts how many times it has been dropped, so a test can see
// that the stash holding it was released.
struct ReleaseCounter(Arc<AtomicUsize>);

impl Drop for ReleaseCounter {
  fn drop(&mut self) {
    self.0.fetch_add(1, Ordering::SeqCst);
  }
}

#[test]
fn a_stop_releases_the_stash_and_a_new_actor_does_not_inherit_it() {
  let mut spec = FraktorSpec::new(SPEC_SYSTEM_NAME);
  let mut probe = TestProbe::new(spec.system_mut());
  let stasher = spec.system_mut().actor_of(Stasher::props(probe.ref_handle()));
  probe.watch(&stasher);
  let sender = spec.system().dead_letters();
  let released = Arc::new(AtomicUsize::new(0));

  stasher.tell(ReleaseCounter(released.clone()), sender.clone());
  stasher.tell("a", sender.clone());
  stasher.tell("ping", sender.clone());
  probe.expect_msg("pong");
  assert_eq!(released.load(Ordering::SeqCst), 0, "the payload is held by the stash");

  spec.system_mut().stop(&stasher);
  probe.expect_msg_terminated_within(Duration::from_secs(3));
  assert_eq!(released.load(Ordering::SeqCst), 1, "the stop released the stash");

  // A new actor of the same recipe starts with an empty stash.
  let next = spec.system_mut().actor_of(Stasher::props(probe.ref_handle()));
  next.tell("b", sender.clone());
  next.tell("go", sender);
  probe.expect_msg("b");
  probe.expect_no_message(TestTimeFactor::from_env().dilated(Duration::from_millis(200)));
  spec.terminate();
}

#[test]
fn terminating_the_system_releases_the_stash_while_the_system_is_held() {
  let mut spec = FraktorSpec::new(SPEC_SYSTEM_NAME);
  let mut probe = TestProbe::new(spec.system_mut());
  let stasher = spec.system_mut().actor_of(Stasher::props(probe.ref_handle()));
  let sender = spec.system().dead_letters();
  let released = Arc::new(AtomicUsize::new(0));

  stasher.tell(ReleaseCounter(released.clone()), sender.clone());
  stasher.tell("ping", sender);
  probe.expect_msg("pong");
  assert_eq!(released.load(Ordering::SeqCst), 0, "the payload is held by the stash");

  spec.terminate();

  assert_eq!(released.load(Ordering::SeqCst), 1, "the terminate released the stash");
  drop(spec);
}

// Watches a child, stops it, and stashes the first `Terminated` for it before
// unstashing it at once, as ActorWithStashSpec's TerminatedMessageStashingActor
// does. Every `Terminated` it handles is reported to the probe. With
// `unwatch_after_unstash`, it unwatches the child right after `unstash_all`.
struct TerminatedStasher {
  probe: ActorRef,
  unwatch_after_unstash: bool,
  watched: Option<ActorRef>,
  stashed: bool,
}

impl TerminatedStasher {
  fn props(probe: ActorRef, unwatch_after_unstash: bool) -> Props {
    Props::new(move || TerminatedStasher { probe: probe.clone(), unwatch_after_unstash, watched: None, stashed: false })
  }
}

struct Idle;

impl Actor for Idle {
  fn receive(&mut self, _context: &mut ActorContext<'_>, _message: Message) -> Result<(), ActorError> {
    Ok(())
  }
}

impl Actor for TerminatedStasher {
  fn pre_start(&mut self, context: &mut ActorContext<'_>) -> Result<(), ActorError> {
    let watched = context.actor_of(Props::new(|| Idle), "watched").expect("the child name is free");
    context.watch(&watched)?;
    context.stop(&watched);
    self.watched = Some(watched);
    Ok(())
  }

  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if !message.is::<Terminated>() {
      return Ok(());
    }
    if !self.stashed {
      context.stash()?;
      self.stashed = true;
      context.unstash_all();
      if self.unwatch_after_unstash {
        let watched = self.watched.clone().expect("the child was started in pre_start");
        context.unwatch(&watched);
      }
    }
    context.tell(&self.probe, "terminated");
    Ok(())
  }
}

#[test]
fn an_unstashed_terminated_is_received_again() {
  let mut spec = FraktorSpec::new(SPEC_SYSTEM_NAME);
  let mut probe = TestProbe::new(spec.system_mut());
  spec.system_mut().actor_of(TerminatedStasher::props(probe.ref_handle(), false));

  probe.expect_msg("terminated");
  probe.expect_msg("terminated");
  spec.terminate();
}

#[test]
fn an_unwatch_after_unstash_all_cancels_the_unstashed_terminated() {
  let mut spec = FraktorSpec::new(SPEC_SYSTEM_NAME);
  let mut probe = TestProbe::new(spec.system_mut());
  spec.system_mut().actor_of(TerminatedStasher::props(probe.ref_handle(), true));

  probe.expect_msg("terminated");
  probe.expect_no_message(TestTimeFactor::from_env().dilated(Duration::from_millis(200)));
  spec.terminate();
}

// Watches every target on `watch`. Stashes the first notice for each target and
// watches that target again, which yields a second notice for it; stashes the
// second notice too and then unstashes everything. Every notice handled after
// that is counted per target.
struct RepeatWatcher {
  targets: Vec<ActorRef>,
  notices: Vec<usize>,
  replayed: Arc<Mutex<Vec<ActorRef>>>,
  probe: ActorRef,
}

impl Actor for RepeatWatcher {
  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    let Some(notice) = message.downcast_ref::<Terminated>() else {
      for target in self.targets.clone() {
        context.watch(&target)?;
      }
      context.tell(&self.probe, "watching");
      return Ok(());
    };
    let index = self.targets.iter().position(|target| target == notice.target()).expect("a watched target");
    self.notices[index] += 1;
    match self.notices[index] {
      | 1 => {
        context.stash()?;
        let target = self.targets[index].clone();
        context.watch(&target)?;
      },
      | 2 => {
        context.stash()?;
        if self.notices.iter().all(|count| *count >= 2) {
          context.unstash_all();
          context.tell(&self.probe, "unstashed");
        }
      },
      | _ => {
        self.replayed.lock().unwrap().push(notice.target().clone());
        context.tell(&self.probe, "replayed");
      },
    };
    Ok(())
  }
}

fn replayed_notices(target_count: usize) -> (Vec<ActorRef>, Vec<ActorRef>) {
  let mut spec = FraktorSpec::new(SPEC_SYSTEM_NAME);
  let mut probe = TestProbe::new(spec.system_mut());
  let targets: Vec<ActorRef> = (0..target_count).map(|_| spec.system_mut().actor_of(Props::new(|| Idle))).collect();
  let replayed = Arc::new(Mutex::new(Vec::new()));
  let watcher = spec.system_mut().actor_of(Props::new({
    let targets = targets.clone();
    let replayed = replayed.clone();
    let probe = probe.ref_handle();
    move || RepeatWatcher {
      targets: targets.clone(),
      notices: alloc_zeroes(targets.len()),
      replayed: replayed.clone(),
      probe: probe.clone(),
    }
  }));
  watcher.tell("watch", spec.system().dead_letters());
  probe.expect_msg("watching");
  for target in &targets {
    spec.system_mut().stop(target);
  }
  probe.expect_msg("unstashed");
  for _ in 0..target_count {
    probe.expect_msg("replayed");
  }
  probe.expect_no_message(TestTimeFactor::from_env().dilated(Duration::from_millis(200)));
  let replayed = replayed.lock().unwrap().clone();
  spec.terminate();
  (targets, replayed)
}

fn alloc_zeroes(len: usize) -> Vec<usize> {
  vec![0; len]
}

#[test]
fn two_stashed_terminated_for_one_target_are_received_again_once() {
  let (targets, replayed) = replayed_notices(1);
  assert_eq!(replayed, targets);
}

#[test]
fn stashed_terminated_for_different_targets_are_each_received_again_once() {
  let (targets, mut replayed) = replayed_notices(2);
  replayed.sort_by_key(|target| targets.iter().position(|known| known == target));
  assert_eq!(replayed, targets);
}

// In its first delivery, stashes, unstashes, stashes again, and unstashes
// again, as a Pekko actor may. Every delivery is reported to the probe.
struct Restasher {
  probe: ActorRef,
  deliveries: usize,
}

impl Actor for Restasher {
  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    self.deliveries += 1;
    if self.deliveries == 1 {
      context.stash()?;
      context.unstash_all();
      context.stash()?;
      context.unstash_all();
    }
    context.tell(&self.probe, message);
    Ok(())
  }
}

#[test]
fn a_delivery_may_stash_again_after_unstash_all() {
  let mut spec = FraktorSpec::new(SPEC_SYSTEM_NAME);
  let mut probe = TestProbe::new(spec.system_mut());
  let restasher = spec.system_mut().actor_of(Props::new({
    let probe = probe.ref_handle();
    move || Restasher { probe: probe.clone(), deliveries: 0 }
  }));

  restasher.tell("item", spec.system().dead_letters());

  expect_texts(&mut probe, &["item", "item", "item"]);
  probe.expect_no_message(TestTimeFactor::from_env().dilated(Duration::from_millis(200)));
  spec.terminate();
}

// Stashes every message and returns the stash to the mailbox in its stop hook,
// as `UnrestrictedStash.postStop` does.
struct UnstashOnStop {
  probe: ActorRef,
}

impl Actor for UnstashOnStop {
  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if message == "ping" {
      context.tell(&self.probe, "pong");
    } else {
      context.stash()?;
    };
    Ok(())
  }

  fn post_stop_with_context(&mut self, context: &mut ActorContext<'_>) -> Result<(), ActorError> {
    context.unstash_all();
    Ok(())
  }
}

#[test]
fn a_stash_returned_by_the_stop_hook_is_released_by_the_stop() {
  let mut spec = FraktorSpec::new(SPEC_SYSTEM_NAME);
  let mut probe = TestProbe::new(spec.system_mut());
  let stasher = spec.system_mut().actor_of(Props::new({
    let probe = probe.ref_handle();
    move || UnstashOnStop { probe: probe.clone() }
  }));
  let sender = spec.system().dead_letters();
  let released = Arc::new(AtomicUsize::new(0));
  stasher.tell(ReleaseCounter(released.clone()), sender.clone());
  stasher.tell("ping", sender);
  probe.expect_msg("pong");
  assert_eq!(released.load(Ordering::SeqCst), 0, "the payload is held by the stash");

  spec.system_mut().stop(&stasher);
  // The stasher stops in its own run (Pekko's `Terminate`).
  spec.system_mut().run_until_idle();

  assert_eq!(released.load(Ordering::SeqCst), 1, "the stop released the stash the hook returned");
  spec.terminate();
}

const ONE_SLOT_STASH: &str = "one-slot-stash";

type StashResults = Arc<Mutex<Vec<Result<(), StashError>>>>;

// Records what `stash` answers in `pre_start` and `calls_per_message` times in
// each delivery.
struct StashRecorder {
  results: StashResults,
  calls_per_message: usize,
}

impl Actor for StashRecorder {
  fn pre_start(&mut self, context: &mut ActorContext<'_>) -> Result<(), ActorError> {
    self.results.lock().unwrap().push(context.stash());
    Ok(())
  }

  fn receive(&mut self, context: &mut ActorContext<'_>, _message: Message) -> Result<(), ActorError> {
    for _ in 0..self.calls_per_message {
      self.results.lock().unwrap().push(context.stash());
    }
    Ok(())
  }
}

fn one_slot_system() -> ActorSystem {
  let mut settings = DispatchSettings::new();
  settings.define_dispatcher(ONE_SLOT_STASH, MailboxDefinition::bounded(3, 1));
  ActorSystem::with_setup(
    SPEC_SYSTEM_NAME,
    Arc::new(ChannelBoundary::new()),
    ActorSystemSetup::empty().with_setup(settings),
  )
}

// The system has no failure catcher, so a panic of `stash` would end the test.
fn stash_results(calls_per_message: usize, messages: &[&'static str]) -> Vec<Result<(), StashError>> {
  let mut system = one_slot_system();
  let results = StashResults::default();
  let recorder = system.actor_of(
    Props::new({
      let results = results.clone();
      move || StashRecorder { results: results.clone(), calls_per_message }
    })
    .with_dispatcher(ONE_SLOT_STASH),
  );
  for message in messages {
    recorder.tell(*message, system.dead_letters());
  }
  system.run_until_idle();
  let recorded = results.lock().unwrap().clone();
  recorded
}

#[test]
fn a_stash_outside_message_handling_answers_no_current_message() {
  assert_eq!(stash_results(0, &[]), [Err(StashError::NoCurrentMessage)]);
}

#[test]
fn a_full_stash_answers_overflow() {
  let overflow = Err(StashError::Overflow(StashOverflowError::new(1)));
  assert_eq!(stash_results(1, &["first", "second"]), [Err(StashError::NoCurrentMessage), Ok(()), overflow]);
}

// The stash is full as well at the second call. Pekko looks for the same
// message before it looks at the capacity (`Stash.scala:183-188`).
#[test]
fn a_second_stash_of_one_delivery_answers_already_stashed() {
  assert_eq!(
    stash_results(2, &["first"]),
    [Err(StashError::NoCurrentMessage), Ok(()), Err(StashError::AlreadyStashed)]
  );
}

struct UnhandledStasher;

impl Actor for UnhandledStasher {
  fn receive(&mut self, context: &mut ActorContext<'_>, _message: Message) -> Result<(), ActorError> {
    context.stash()?;
    Ok(())
  }
}

// Sends two messages to a child with room for one, and records the typed
// failure that its decider gets.
struct FailureRecorder {
  failures: Arc<Mutex<Vec<Option<StashError>>>>,
}

impl Actor for FailureRecorder {
  fn pre_start(&mut self, context: &mut ActorContext<'_>) -> Result<(), ActorError> {
    let child = context.actor_of(Props::new(|| UnhandledStasher).with_dispatcher(ONE_SLOT_STASH), "child")?;
    context.tell(&child, "first");
    context.tell(&child, "second");
    Ok(())
  }

  fn supervisor_strategy(&self) -> SupervisorStrategy {
    let failures = self.failures.clone();
    SupervisorStrategy::one_for_one(0).with_decider(move |_, cause| {
      failures.lock().unwrap().push(cause.with_ref(StashError::clone).expect("no other reader"));
      Directive::Stop
    })
  }

  fn receive(&mut self, _context: &mut ActorContext<'_>, _message: Message) -> Result<(), ActorError> {
    Ok(())
  }
}

#[test]
fn an_overflow_returned_from_receive_reaches_the_supervisor_as_a_typed_failure() {
  let mut system = one_slot_system();
  let failures = Arc::new(Mutex::new(Vec::new()));
  system.actor_of(Props::new({
    let failures = failures.clone();
    move || FailureRecorder { failures: failures.clone() }
  }));
  system.run_until_idle();

  assert_eq!(*failures.lock().unwrap(), [Some(StashError::Overflow(StashOverflowError::new(1)))]);
}
