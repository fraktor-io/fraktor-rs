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

// Property-based tests of `TestActorRef` (docs/design/issue-182-test-actor-ref.md
// section 6). P3 lives in test_actor_ref_test.rs, where it can
// inspect the private handle.
//
// These are not ported from a Pekko test file and are not counted in the
// ledger. Each property draws its inputs from a fixed-seed SplitMix64, so a
// failure repeats, and every failure message names the seed and the case. They
// check the invariants of section 4 (I1 to I11) that the ported cases cannot
// reach on their own.
//
// Where a property cannot observe a value the design names, the reason is
// written next to it:
// - P1 checks the parent and name conditions (I1, I8, I9) through the parent
//   path the created actor reports, and through what the `in_context` child
//   reports, so the check does not depend on the system's name.
// - P6 cannot read the number of queued messages: no public entry reports a
//   mailbox's length. The property checks the order instead: after the direct
//   receive, the queued messages are echoed in the order they were sent, and
//   the actor handled exactly one more message than it was queued.

// The default CallingThread dispatcher delivers `tell` synchronously on the
// caller's thread (`CallingThreadDispatcher.scala:232-246`, #259, #1972).

use core::any::Any;
use fraktor_actor_kernel::kernel::actor::setup::{ActorSystemSetup, ClockSetup};
use std::panic::{self, AssertUnwindSafe};
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::thread::ThreadId;
use std::time::{Duration, Instant};

use fraktor_actor_kernel::kernel::actor::actor_path::ActorPath;
use fraktor_actor_kernel::kernel::actor::actor_ref::ActorRef;
use fraktor_actor_kernel::kernel::actor::actor_system::ActorSystem;
use fraktor_actor_kernel::kernel::actor::dead_letter::DeadLetter;
use fraktor_actor_kernel::kernel::actor::error::ActorCreationError;
use fraktor_actor_kernel::kernel::actor::receive_timeout::NotInfluenceReceiveTimeout;
use fraktor_actor_kernel::kernel::actor::receive_timeout::ReceiveTimeout;
use fraktor_actor_kernel::kernel::actor::receive_timeout::ReceiveTimeoutSetting;
use fraktor_actor_kernel::kernel::actor::supervision::FailureCause;
use fraktor_actor_kernel::kernel::actor::supervision::{Directive, SupervisorStrategy};
use fraktor_actor_kernel::kernel::actor::test_support::ActorHandle;
use fraktor_actor_kernel::kernel::actor::Actor;
use fraktor_actor_kernel::kernel::actor::ActorContext;
use fraktor_actor_kernel::kernel::actor::Kill;
use fraktor_actor_kernel::kernel::actor::PoisonPill;
use fraktor_actor_kernel::kernel::actor::Props;
use fraktor_actor_kernel::kernel::dispatch::{DispatcherConfig, DispatcherKind, DEFAULT_DISPATCHER_ID};
use fraktor_actor_kernel::kernel::event::EventClass;
use fraktor_actor_kernel::kernel::message::Message;
use fraktor_actor_port::Clock;
use fraktor_testkit::event_filter::EventFilter;
use fraktor_testkit::fraktorspec::FraktorSpec;
use fraktor_testkit::test_actor_ref::{TestActorRef, CALLING_THREAD_DISPATCHER_ID};
use fraktor_testkit::DefaultTimeout;

use core::any;
use fraktor_actor_kernel::kernel::actor::supervision;
use fraktor_actor_kernel::kernel::actor::supervision::ActorError;
use std::collections::VecDeque;
use std::thread;
const SPEC_SYSTEM_NAME: &str = "TestActorRefPropertyTest";
const SEED: u64 = 0x0182_0000_C0FF_EE01;

// ---------------------------------------------------------------------------
// Inputs

struct SplitMix64 {
  state: u64,
}

impl SplitMix64 {
  fn new(seed: u64) -> Self {
    Self { state: seed }
  }

  fn next_u64(&mut self) -> u64 {
    self.state = self.state.wrapping_add(0x9E37_79B9_7F4A_7C15);
    let mut z = self.state;
    z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
    z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
    z ^ (z >> 31)
  }

  fn below(&mut self, bound: u64) -> u64 {
    self.next_u64() % bound
  }

  fn chance(&mut self, percent: u64) -> bool {
    self.below(100) < percent
  }

  fn pick<T: Copy>(&mut self, items: &[T]) -> T {
    items[self.below(items.len() as u64) as usize]
  }
}

// ---------------------------------------------------------------------------
// Helpers

fn user_guardian_path() -> ActorPath {
  ActorPath::from_string(&format!("fraktor://{SPEC_SYSTEM_NAME}")).expect("the root path parses").with_child("user")
}

fn resolve(system: &ActorSystem, path: &ActorPath) -> ActorRef {
  system.resolve_actor_ref(path)
}

/// Original: `assertThread()`. A message handled off the test's thread is
/// recorded, so a case can check none was.
type OtherThread = Arc<Mutex<Option<ThreadId>>>;

fn record_off_test_thread(cell: &(ThreadId, OtherThread)) {
  let (test_thread, other_thread) = cell;
  let current = thread::current().id();
  if current != *test_thread {
    *other_thread.lock().unwrap() = Some(current);
  }
}

fn assert_thread(cell: &(ThreadId, OtherThread)) {
  let (test_thread, other_thread) = cell;
  let recorded = *other_thread.lock().unwrap();
  assert!(recorded.is_none() || recorded == Some(*test_thread), "a message was handled on another thread");
}

fn new_cell() -> (ThreadId, OtherThread) {
  (thread::current().id(), Arc::new(Mutex::new(None)))
}

/// An actor that handles nothing, for the supervisors and the dispatcher cases.
struct Idle;

impl Actor for Idle {
  fn receive(&mut self, _context: &mut ActorContext<'_>, _message: Message) -> Result<(), ActorError> {
    Ok(())
  }
}

/// An actor that records, for the companion object's observation, the handle
/// it saw as itself in `pre_start` (section 1, note 9).
#[derive(Clone)]
struct SeenSelf {
  self_ref: ActorRef,
}

struct SeenActor {
  seen: Arc<Mutex<Option<SeenSelf>>>,
}

impl SeenActor {
  fn new(seen: &Arc<Mutex<Option<SeenSelf>>>) -> Self {
    Self { seen: seen.clone() }
  }
}

impl Actor for SeenActor {
  fn pre_start(&mut self, context: &mut ActorContext<'_>) -> Result<(), ActorError> {
    *self.seen.lock().unwrap() = Some(SeenSelf { self_ref: context.self_ref() });
    Ok(())
  }

  fn receive(&mut self, _context: &mut ActorContext<'_>, _message: Message) -> Result<(), ActorError> {
    Ok(())
  }

  fn underlying_snapshot(&self) -> Option<Box<dyn Any + Send + Sync>> {
    let seen = self.seen.lock().unwrap().clone();
    seen.map(|seen| Box::new(seen) as Box<dyn Any + Send + Sync>)
  }
}

// ---------------------------------------------------------------------------
// P1: creation below a supervisor, under a name (I1, I8, I9)

#[derive(Clone, Copy, Debug)]
enum ParentKind {
  Guardian,
  GuardianExplicit,
  StartedActor,
  TestActor,
}

fn random_parent(rng: &mut SplitMix64) -> ParentKind {
  rng.pick(&[
    ParentKind::Guardian,
    ParentKind::Guardian,
    ParentKind::GuardianExplicit,
    ParentKind::StartedActor,
    ParentKind::TestActor,
  ])
}

/// A name P1 draws: a reused name, a name that starts with `$`, a long name,
/// the empty name, or a fresh name.
///
/// `$` and the empty name are refused by `ActorPath::validate_path_element`;
/// the reused name is in use before the case runs. A wildcard is not drawn,
/// because `*` is one of the characters a path element may hold, so the
/// kernel accepts it and the design's "wildcard" is a legal name.
fn random_name(rng: &mut SplitMix64, reused: &str) -> String {
  match rng.below(6) {
    | 0 => reused.to_string(),
    | 1 => "$refused".to_string(),
    | 2 => "x".repeat(200),
    | 3 => format!("long{}", "y".repeat(150)),
    | 4 => String::new(),
    | _ => format!("n{}", rng.below(10_000)),
  }
}

/// Whether `name` is one the kernel accepts below the case's supervisor: the
/// empty name and a leading `$` are refused everywhere, and the reused name is
/// refused only below the guardian, where the case occupies it.
fn name_is_accepted(name: &str, reused: &str, parent: ParentKind) -> bool {
  let reused_here = matches!(parent, ParentKind::Guardian | ParentKind::GuardianExplicit) && name == reused;
  !name.is_empty() && !name.starts_with('$') && !reused_here
}

#[test]
fn p1_a_creation_lands_below_the_supervisor_under_the_name() {
  let mut rng = SplitMix64::new(SEED);
  for case in 0..40u64 {
    let parent_kind = random_parent(&mut rng);
    let reused = format!("reused{case}");
    let name = random_name(&mut rng, &reused);
    let accepted = name_is_accepted(&name, &reused, parent_kind);
    let context = format!("seed {SEED:#x} case {case} parent {parent_kind:?} name {name:?}");

    let mut spec = FraktorSpec::new(SPEC_SYSTEM_NAME);
    let guardian = resolve(spec.system(), &user_guardian_path());
    // The name is in use below the guardian before the case runs, so the reused
    // draw is refused there.
    let _occupant = spec.system_mut().actor_of_named(Props::new(|| Idle), &reused).expect("the first name is free");
    let (parent, parent_path) = match parent_kind {
      | ParentKind::Guardian | ParentKind::GuardianExplicit => (guardian.clone(), guardian.path()),
      | ParentKind::StartedActor => {
        let parent = spec.system_mut().actor_of(Props::new(|| Idle));
        // A supervisor must have started: the actor starts in the run that
        // handles its `Create`, so the system is driven before the child.
        spec.system_mut().run_until_idle();
        (parent.clone(), parent.path())
      },
      | ParentKind::TestActor => {
        let parent = spec.test_actor();
        // A supervisor must have started. The test actor starts on the run
        // that handles its first message, so a message is sent through it and
        // its reply is read before the child is made.
        parent.tell("start", parent.clone());
        spec.system_mut().run_until_idle();
        spec.expect_msg("start");
        (resolve(spec.system(), &parent.path()), parent.path())
      },
    };

    let seen = Arc::new(Mutex::new(None));
    // Omitting the supervisor and naming the `/user` guardian are the same
    // creation: both place the actor directly below the guardian.
    let created = if matches!(parent_kind, ParentKind::Guardian) {
      TestActorRef::with_name(spec.system_mut(), move || SeenActor::new(&seen), &name)
    } else {
      TestActorRef::with_supervisor_and_name(spec.system_mut(), move || SeenActor::new(&seen), &parent, &name)
    };

    match created {
      | Ok(reference) => {
        assert!(accepted, "{context}: a name the kernel should refuse was accepted");
        assert_eq!(reference.name(), name, "{context}: the actor was started under another name");
        assert_eq!(reference.actor_ref().path().parent(), parent_path, "{context}: the actor has another parent");
        assert_eq!(reference.supervisor(), parent, "{context}: the reported supervisor is not the one asked for");
        // I1: the reference of the parent path resolves to the supervisor.
        assert_eq!(resolve(spec.system(), &reference.actor_ref().path().parent()), parent, "{context}");
        let snapshot: SeenSelf = reference.underlying_snapshot();
        assert_eq!(snapshot.self_ref, reference.actor_ref(), "{context}: the actor saw another reference");
        assert_eq!(snapshot.self_ref.path().parent(), parent_path, "{context}: the actor saw another parent");
      },
      | Err(_) => {
        assert!(!accepted, "{context}: a name the kernel should accept was refused");
        // A refusal leaves the supervisor and its other children as they were.
        assert_eq!(resolve(spec.system(), &parent_path), parent, "{context}: a refusal changed the supervisor");
      },
    }
    spec.terminate();
  }
}

/// Builds a nested `TestActorRef` from the parent's `pre_start`, with the
/// supervisor and name the case draws, and answers the ask with it. This is
/// the `in_context` observation of I9.
struct NestedInContext {
  supervisor: Option<ActorRef>,
  name: Option<String>,
  nested: Option<ActorRef>,
}

impl Actor for NestedInContext {
  fn pre_start(&mut self, context: &mut ActorContext<'_>) -> Result<(), ActorError> {
    let supervisor = self.supervisor.clone();
    let name = self.name.clone();
    let nested = TestActorRef::in_context(context, Props::new(|| Idle), supervisor.as_ref(), name.as_deref())
      .expect("the nested actor starts");
    self.nested = Some(nested.actor_ref());
    Ok(())
  }

  fn receive(&mut self, context: &mut ActorContext<'_>, _message: Message) -> Result<(), ActorError> {
    let sender = context.sender();
    match self.nested.as_ref() {
      | Some(nested) => context.tell(&sender, nested.clone()),
      | None => panic!("the nested actor was not built"),
    };
    Ok(())
  }
}

#[test]
fn p1_in_context_builds_below_the_supervisor_it_is_given() {
  let mut rng = SplitMix64::new(SEED ^ 0x11);
  for case in 0..16u64 {
    let give_supervisor = rng.chance(50);
    let give_name = rng.chance(50);
    let context = format!("seed {SEED:#x} case {case} supervisor {give_supervisor} name {give_name}");

    let mut spec = FraktorSpec::new(SPEC_SYSTEM_NAME);
    let guardian = resolve(spec.system(), &user_guardian_path());
    let supervisor = if give_supervisor {
      let started = spec.system_mut().actor_of(Props::new(|| Idle));
      spec.system_mut().run_until_idle();
      Some(resolve(spec.system(), &started.path()))
    } else {
      None
    };
    let name = if give_name { Some(format!("inContext{case}")) } else { None };
    let outer = TestActorRef::from_props(
      spec.system_mut(),
      Props::new({
        let supervisor = supervisor.clone();
        let name = name.clone();
        move || NestedInContext { supervisor: supervisor.clone(), name: name.clone(), nested: None }
      }),
    );
    let reply = outer.actor_ref().ask("any").await_result(DefaultTimeout::timeout(spec.system()).duration());
    let nested = reply.downcast_ref::<ActorRef>().cloned().expect("the reply is an ActorRef");

    let expected_parent = supervisor.unwrap_or_else(|| guardian.clone());
    assert_eq!(nested.path().parent(), expected_parent.path(), "{context}: the child has another parent");
    assert_eq!(resolve(spec.system(), &nested.path().parent()), expected_parent, "{context}");
    if let Some(name) = &name {
      assert_eq!(nested.path().name(), name, "{context}: the child has another name");
    }
    assert_ne!(nested, outer.actor_ref(), "{context}: the child is the outer actor");
    spec.terminate();
  }
}

// ---------------------------------------------------------------------------
// P2: a random message sequence against an actor that publishes its state
// (I4, I5)

/// Counts the strings it has seen and adds the numbers it has seen. `"add"`
/// switches it to adding, `"count"` back to counting; `"wait"` stashes the
/// message being handled and `"go"` returns the stashed messages to the front
/// of the mailbox, after the one being handled.
struct StateActor {
  count: i64,
  sum: i64,
  counting: bool,
}

impl StateActor {
  fn new() -> Self {
    Self { count: 0, sum: 0, counting: true }
  }
}

impl Actor for StateActor {
  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if let Some(text) = message.downcast_ref::<&'static str>() {
      match *text {
        | "count" => {
          self.counting = true;
          return Ok(());
        },
        | "add" => {
          self.counting = false;
          return Ok(());
        },
        | "wait" => {
          context.stash()?;
          return Ok(());
        },
        | "go" => {
          context.unstash_all();
          return Ok(());
        },
        | _ => {
          if self.counting {
            self.count += 1;
          }
          return Ok(());
        },
      }
    }
    if let Some(value) = message.downcast_ref::<i64>() {
      self.sum += value;
    };
    Ok(())
  }

  fn underlying_snapshot(&self) -> Option<Box<dyn Any + Send + Sync>> {
    Some(Box::new((self.count, self.sum)))
  }
}

#[derive(Clone, Copy, Debug)]
enum P2Step {
  Text,
  Number(i64),
  Add,
  Count,
  Wait,
  Go,
}

/// The model of a sequence: it runs the same queue the actor's mailbox runs.
/// A `"wait"` stashes the message being handled, and a `"go"` returns the
/// stashed messages to the front of the queue, before the ones still queued.
#[derive(Default)]
struct P2Model {
  count: i64,
  sum: i64,
  counting: bool,
  stashed: Vec<P2Step>,
  queued: VecDeque<P2Step>,
}

impl P2Model {
  fn new() -> Self {
    Self { count: 0, sum: 0, counting: true, stashed: Vec::new(), queued: VecDeque::new() }
  }

  fn handle(&mut self, step: P2Step) {
    match step {
      | P2Step::Text => {
        if self.counting {
          self.count += 1;
        }
      },
      | P2Step::Number(value) => self.sum += value,
      | P2Step::Add => self.counting = false,
      | P2Step::Count => self.counting = true,
      | P2Step::Wait => self.stashed.push(step),
      | P2Step::Go => {
        for stashed in self.stashed.drain(..).rev() {
          self.queued.push_front(stashed);
        }
      },
    }
  }

  /// Sends the next step, then handles everything the queue now holds: the
  /// actor drains its mailbox the same way before the case reads the state.
  fn send(&mut self, step: P2Step) {
    self.queued.push_back(step);
    while let Some(next) = self.queued.pop_front() {
      // `go` returns the stashed steps to the front, so the queue shrinks
      // and grows again in the same order the actor sees.
      self.handle(next);
    }
  }
}

fn random_p2_step(rng: &mut SplitMix64) -> P2Step {
  match rng.below(8) {
    | 0..=2 => P2Step::Text,
    | 3 | 4 => P2Step::Number(rng.below(21) as i64 - 10),
    | 5 => {
      if rng.chance(50) {
        P2Step::Add
      } else {
        P2Step::Count
      }
    },
    | 6 => P2Step::Wait,
    | _ => P2Step::Go,
  }
}

fn tell_step(reference: &TestActorRef, step: P2Step, sender: &ActorRef) {
  match step {
    | P2Step::Text => reference.tell("text", sender.clone()),
    | P2Step::Number(value) => reference.tell(value, sender.clone()),
    | P2Step::Add => reference.tell("add", sender.clone()),
    | P2Step::Count => reference.tell("count", sender.clone()),
    | P2Step::Wait => reference.tell("wait", sender.clone()),
    | P2Step::Go => reference.tell("go", sender.clone()),
  }
}

#[test]
fn p2_the_snapshot_matches_the_sequence_run_by_a_model() {
  let mut rng = SplitMix64::new(SEED ^ 0x2);
  for case in 0..20u64 {
    let sequence: Vec<P2Step> = (0..rng.below(12)).map(|_| random_p2_step(&mut rng)).collect();
    let mut spec = FraktorSpec::new(SPEC_SYSTEM_NAME);
    let sender = spec.test_actor();
    let reference = TestActorRef::from_props(spec.system_mut(), Props::new(StateActor::new));
    let mut model = P2Model::new();
    // I5 before the sequence: the probe waits for the start, so every message
    // the case sends is handled after it and none waits behind it.
    let _: (i64, i64) = reference.underlying_snapshot();
    for (step, event) in sequence.iter().enumerate() {
      tell_step(&reference, *event, &sender);
      model.send(*event);
      let snapshot: (i64, i64) = reference.underlying_snapshot();
      let expected = (model.count, model.sum);
      assert_eq!(expected, snapshot, "seed {SEED:#x} case {case} step {step} event {event:?}");
    }
    // Sequences whose state returns to an earlier value are part of the draw;
    // the fixed test below pins one so a returned state is read again.
    spec.terminate();
  }
}

// A sequence that goes away and comes back: the reads at the two ends agree,
// and the middle read sees the change.
#[test]
fn p2_a_sequence_that_returns_to_its_start() {
  let mut spec = FraktorSpec::new(SPEC_SYSTEM_NAME);
  let sender = spec.test_actor();
  let reference = TestActorRef::from_props(spec.system_mut(), Props::new(StateActor::new));
  let start: (i64, i64) = reference.underlying_snapshot();
  reference.tell(7i64, sender.clone());
  let middle: (i64, i64) = reference.underlying_snapshot();
  reference.tell(-7i64, sender);
  let end: (i64, i64) = reference.underlying_snapshot();
  assert_eq!(start, end, "a sequence that goes away and comes back returns the starting state");
  assert_ne!(start, middle, "the middle read sees the number added");
  spec.terminate();
}

// ---------------------------------------------------------------------------
// P4: the kind of dispatcher a recipe names (I2)

#[test]
fn p4_the_dispatcher_kind_follows_the_recipe() {
  let mut rng = SplitMix64::new(SEED ^ 0x4);
  let recipes = [
    (None, DispatcherKind::CallingThread),
    (Some(DEFAULT_DISPATCHER_ID), DispatcherKind::Default),
    (Some(CALLING_THREAD_DISPATCHER_ID), DispatcherKind::CallingThread),
    (Some("pinned"), DispatcherKind::Pinned),
  ];
  for case in 0..40u64 {
    let mut spec = FraktorSpec::with_dispatchers(
      SPEC_SYSTEM_NAME,
      vec![DispatcherConfig { id: "pinned".to_string(), kind: DispatcherKind::Pinned }],
    );
    let (dispatcher, expected) = rng.pick(&recipes);
    let mut props = Props::new(|| Idle);
    if let Some(id) = dispatcher {
      props = props.with_dispatcher(id);
    }
    let reference = TestActorRef::from_props(spec.system_mut(), props);
    assert_eq!(reference.dispatcher_kind(), Some(expected), "seed {SEED:#x} case {case} dispatcher {dispatcher:?}");
    spec.terminate();
  }
}

#[test]
fn p4_an_undefined_dispatcher_is_refused() {
  let mut spec = FraktorSpec::new(SPEC_SYSTEM_NAME);
  let dispatcher = "nowhere";
  let props = Props::new(|| Idle).with_dispatcher(dispatcher);
  let error = match TestActorRef::from_props_with_name(spec.system_mut(), props, "dispatcher-check") {
    | Err(ActorCreationError::Configuration(error)) => error,
    | Err(error) => panic!("expected a configuration error for dispatcher {dispatcher}, got {error:?}"),
    | Ok(_) => panic!("creation succeeded with undefined dispatcher {dispatcher}"),
  };
  let message = error.to_string();
  assert!(message.contains(&format!("[{dispatcher}]")), "the refusal must name the dispatcher: {message}");
  spec.terminate();
}

#[test]
fn p4_the_caller_definition_overrides_the_calling_thread_dispatcher_with_the_same_id() {
  let mut spec = FraktorSpec::with_dispatchers(
    SPEC_SYSTEM_NAME,
    vec![DispatcherConfig { id: CALLING_THREAD_DISPATCHER_ID.to_string(), kind: DispatcherKind::Pinned }],
  );
  for (name, props) in
    [("implicit", Props::new(|| Idle)), ("explicit", Props::new(|| Idle).with_dispatcher(CALLING_THREAD_DISPATCHER_ID))]
  {
    let reference =
      TestActorRef::from_props_with_name(spec.system_mut(), props, name).expect("the dispatcher is defined");
    assert_eq!(reference.dispatcher_kind(), Some(DispatcherKind::Pinned), "{name} dispatcher selection");
  }
  spec.terminate();
}

// ---------------------------------------------------------------------------
// P5: a snapshot read ends promptly at a stop, with no published dead letter
// addressed to the stopped actor (I7)

struct DeadLetterSink {
  dead: Arc<Mutex<Vec<DeadLetter>>>,
}

impl Actor for DeadLetterSink {
  fn receive(&mut self, _context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if let Some(letter) = message.downcast_ref::<DeadLetter>() {
      self.dead.lock().unwrap().push(letter.clone());
    };
    Ok(())
  }
}

#[derive(Clone, Copy)]
enum P5Stop {
  PoisonPill,
  Kill,
  DuringRead,
  AfterRestart,
}

struct P5Actor {
  restarted: bool,
}

impl Actor for P5Actor {
  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    match message.downcast_ref::<&'static str>().copied() {
      | Some("stop") => context.stop(&context.self_ref()),
      | Some("boom") => panic!("expected"),
      | _ => {},
    };
    Ok(())
  }

  fn post_restart(&mut self, _context: &mut ActorContext<'_>, _reason: &FailureCause) -> Result<(), ActorError> {
    self.restarted = true;
    Ok(())
  }

  fn underlying_snapshot(&self) -> Option<Box<dyn Any + Send + Sync>> {
    Some(Box::new(self.restarted))
  }
}

struct DeadLetterControl;

fn panic_message(payload: &Box<dyn Any + Send>) -> String {
  if let Some(text) = payload.downcast_ref::<String>() {
    return text.clone();
  }
  if let Some(text) = payload.downcast_ref::<&'static str>() {
    return (*text).to_string();
  }
  String::from("<non-string panic>")
}

fn assert_snapshot_ends_at_stop(reference: &TestActorRef, spec: &FraktorSpec, case: usize) {
  let started = Instant::now();
  let error = panic::catch_unwind(AssertUnwindSafe(|| reference.underlying_snapshot::<bool>()))
    .expect_err("reading an actor that stops panics");
  assert!(
    panic_message(&error).contains("underlying actor is terminated"),
    "seed {SEED:#x} case {case}: {}",
    panic_message(&error)
  );
  let limit = DefaultTimeout::timeout(spec.system()).duration();
  assert!(started.elapsed() < limit, "seed {SEED:#x} case {case}: the read waited for the timeout");
}

#[test]
fn p5_a_read_after_the_stop_ends_at_once() {
  let mut rng = SplitMix64::new(SEED ^ 0x5);
  let stops =
    (0..10).map(|_| rng.pick(&[P5Stop::PoisonPill, P5Stop::Kill])).chain([P5Stop::DuringRead, P5Stop::AfterRestart]);
  for (case, stop) in stops.enumerate() {
    let mut spec = FraktorSpec::new(SPEC_SYSTEM_NAME);
    let sender = spec.test_actor();
    let dead = Arc::new(Mutex::new(Vec::new()));
    let sink = dead.clone();
    let subscriber = spec.system_mut().actor_of(Props::new(move || DeadLetterSink { dead: sink.clone() }));
    spec.system().event_stream().subscribe(Some(subscriber), EventClass::of::<DeadLetter>());
    let reference = TestActorRef::from_props(spec.system_mut(), Props::new(|| P5Actor { restarted: false }));
    let target = reference.actor_ref();
    match stop {
      | P5Stop::PoisonPill => reference.tell(PoisonPill, sender.clone()),
      | P5Stop::Kill => EventFilter::typed("ActorKilledException").intercept_any(spec.system_mut(), || {
        reference.tell(Kill, sender.clone());
      }),
      | P5Stop::DuringRead => {
        // On CallingThread, `"stop"` runs synchronously inside `tell` and
        // closes the mailbox before the subsequent snapshot read.
        reference.tell("stop", sender.clone());
        assert!(reference.is_terminated(), "seed {SEED:#x} case {case}: synchronous stop terminates before read");
        assert_snapshot_ends_at_stop(&reference, &spec, case);
      },
      | P5Stop::AfterRestart => {
        EventFilter::typed(any::type_name::<&str>()).with_message("expected").intercept_any(spec.system_mut(), || {
          reference.tell("boom", sender.clone());
        });
        assert!(reference.underlying_snapshot::<bool>(), "seed {SEED:#x} case {case}: the actor did not restart");
        reference.tell(PoisonPill, sender.clone());
      },
    }
    spec.system_mut().run_until_idle();
    assert!(reference.is_terminated(), "seed {SEED:#x} case {case}: the actor did not stop");
    assert_snapshot_ends_at_stop(&reference, &spec, case);
    spec.system_mut().run_until_idle();

    // Internal probes may be dropped without publication. Observe the
    // recipient of every DeadLetter that does reach the event stream.
    let letters_to_target =
      || dead.lock().unwrap().iter().filter(|letter| letter.recipient() == &target).cloned().collect::<Vec<_>>();
    assert!(
      letters_to_target().is_empty(),
      "seed {SEED:#x} case {case}: a dead letter was addressed to the stopped actor"
    );

    target.tell(DeadLetterControl, sender.clone());
    spec.system_mut().run_until_idle();
    let observed = letters_to_target();
    assert_eq!(observed.len(), 1, "seed {SEED:#x} case {case}: expected one dead letter for the control");
    assert!(
      observed[0].message().is::<DeadLetterControl>(),
      "seed {SEED:#x} case {case}: the control payload is missing"
    );
    assert_eq!(observed[0].sender(), &sender, "seed {SEED:#x} case {case}: the control has the wrong sender");
    spec.terminate();
  }
}

// ---------------------------------------------------------------------------
// P6: a direct receive leaves the mailbox in order (I11)

/// Echoes every number it handles to `echo_to`, and stops itself on "stop".
struct EchoActor {
  echo_to: ActorRef,
  cell: (ThreadId, OtherThread),
  handled: Arc<Mutex<i64>>,
}

impl Actor for EchoActor {
  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    record_off_test_thread(&self.cell);
    if message.downcast_ref::<&'static str>() == Some(&"stop") {
      let me = context.self_ref();
      context.stop(&me);
      return Ok(());
    }
    if let Some(value) = message.downcast_ref::<i64>() {
      *self.handled.lock().unwrap() += 1;
      context.tell(&self.echo_to.clone(), *value);
    };
    Ok(())
  }

  fn underlying_snapshot(&self) -> Option<Box<dyn Any + Send + Sync>> {
    Some(Box::new(*self.handled.lock().unwrap()))
  }
}

#[test]
fn p6_a_direct_receive_keeps_the_queued_order() {
  let mut rng = SplitMix64::new(SEED ^ 0x6);
  for case in 0..20u64 {
    let queued: Vec<i64> = (0..rng.below(6)).map(|_| rng.below(100) as i64).collect();
    let mut spec = FraktorSpec::new(SPEC_SYSTEM_NAME);
    let echo_to = spec.test_actor();
    let cell = new_cell();
    let handled = Arc::new(Mutex::new(0i64));
    let reference = TestActorRef::from_props(
      spec.system_mut(),
      Props::new({
        let cell = cell.clone();
        move || EchoActor { echo_to: echo_to.clone(), cell: cell.clone(), handled: handled.clone() }
      }),
    );
    let sender = spec.test_actor();
    // A snapshot read before the direct receive: its probe waits for the
    // start, so the queue is drained and the messages below are handled after
    // it.
    let handled_before: i64 = reference.underlying_snapshot();
    for value in &queued {
      reference.tell(*value, sender.clone());
    }
    // The direct receive runs the behaviour once, outside the mailbox. Its
    // value is never one a queued message echoes, so the echoes are exactly
    // the queued values.
    reference.receive(-1i64);
    let mut observed: Vec<i64> = Vec::new();
    // The direct receive echoes `-1` too, so that reply is taken out of the
    // observation; the rest must arrive in the order the queue was sent.
    let mut seen_direct = false;
    for _ in 0..(queued.len() + 1) {
      let reply = spec.expect_msg_type::<i64>();
      if reply == -1 && !seen_direct {
        seen_direct = true;
      } else {
        observed.push(reply);
      }
    }
    assert!(seen_direct, "seed {SEED:#x} case {case}: the direct receive echoed no reply");
    let sorted_sent = {
      let mut sent = queued.clone();
      sent.sort_unstable();
      sent
    };
    let mut sorted_got = observed.clone();
    sorted_got.sort_unstable();
    assert_eq!(sorted_got, sorted_sent, "seed {SEED:#x} case {case}: a queued message was lost or repeated");
    // The design's claim: the queued messages keep their order.
    assert_eq!(observed, queued, "seed {SEED:#x} case {case}: the queued messages changed order");
    let handled_after: i64 = reference.underlying_snapshot();
    // The direct receive handles one message of its own; every queued message
    // is handled once more, so the total is one more than the queue.
    assert_eq!(
      handled_after - handled_before,
      queued.len() as i64 + 1,
      "seed {SEED:#x} case {case}: the queued messages were not handled once each"
    );
    assert_thread(&cell);
    spec.terminate();
  }
}

#[test]
fn p6_a_direct_receive_that_stops_the_actor_ends_it() {
  let mut spec = FraktorSpec::new(SPEC_SYSTEM_NAME);
  let echo_to = spec.test_actor();
  let cell = new_cell();
  let handled = Arc::new(Mutex::new(0i64));
  let reference = TestActorRef::from_props(
    spec.system_mut(),
    Props::new(move || EchoActor { echo_to: echo_to.clone(), cell: cell.clone(), handled: handled.clone() }),
  );
  // The actor is started before the direct receive, so the stop below is the
  // one the direct receive itself queues and handles, not the start's.
  spec.system_mut().run_until_idle();
  assert!(!reference.is_terminated(), "the actor is running before the direct receive");
  reference.receive("stop");
  // The calling-thread kind handles the stop the receive queued before it
  // returns, so the actor is terminated at once.
  assert!(reference.is_terminated(), "a direct receive that stops the actor leaves it terminated");
  spec.terminate();
}

// ---------------------------------------------------------------------------
// I3 distinguishes ordinary reads from probes that participate in timeout
// classification. Pekko reads an initialized actor directly and only sends
// InternalGetActor when the actor is not initialized (TestActorRef.scala:124-131).

const TEN_SECONDS: ReceiveTimeoutSetting = ReceiveTimeoutSetting::Finite(Duration::from_secs(10));

#[derive(Default)]
struct SecondsClock(AtomicU64);

impl Clock for SecondsClock {
  fn monotonic(&self) -> Duration {
    Duration::from_secs(self.0.load(Ordering::Relaxed))
  }
}

struct AdvanceClock;

impl NotInfluenceReceiveTimeout for AdvanceClock {}

struct TimeoutCounter {
  clock: Arc<SecondsClock>,
  starts: Arc<AtomicUsize>,
  deliveries: Arc<AtomicUsize>,
  initial: ReceiveTimeoutSetting,
}

impl Actor for TimeoutCounter {
  fn pre_start(&mut self, context: &mut ActorContext<'_>) -> Result<(), ActorError> {
    self.starts.fetch_add(1, Ordering::Relaxed);
    context.set_receive_timeout(self.initial);
    Ok(())
  }

  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if let Some(setting) = message.downcast_ref::<ReceiveTimeoutSetting>() {
      context.set_receive_timeout(*setting);
    } else if message.is::<AdvanceClock>() {
      self.clock.0.store(5, Ordering::Relaxed);
    } else if message.downcast_ref::<&'static str>() == Some(&"boom") {
      panic!("expected");
    } else if message.is::<ReceiveTimeout>() {
      self.deliveries.fetch_add(1, Ordering::Relaxed);
      context.set_receive_timeout(ReceiveTimeoutSetting::Undefined);
    };
    Ok(())
  }

  fn underlying_snapshot(&self) -> Option<Box<dyn Any + Send + Sync>> {
    Some(Box::new(73u32))
  }
}

struct ReadDeadlines {
  spec: FraktorSpec,
  clock: Arc<SecondsClock>,
  constructions: Arc<AtomicUsize>,
  starts: Arc<AtomicUsize>,
  deliveries: Arc<AtomicUsize>,
}

struct RestartingParent;

impl Actor for RestartingParent {
  fn receive(&mut self, _context: &mut ActorContext<'_>, _message: Message) -> Result<(), ActorError> {
    Ok(())
  }

  fn supervisor_strategy(&self) -> SupervisorStrategy {
    SupervisorStrategy::one_for_one(10).with_decider(|_, _| Directive::Restart)
  }
}

impl ReadDeadlines {
  fn new() -> Self {
    let clock = Arc::new(SecondsClock::default());
    let spec =
      FraktorSpec::with_setup(SPEC_SYSTEM_NAME, ActorSystemSetup::empty().with_setup(ClockSetup::new(clock.clone())));
    Self { spec, clock, constructions: Arc::default(), starts: Arc::default(), deliveries: Arc::default() }
  }

  fn props(&self, initial: ReceiveTimeoutSetting) -> Props {
    self.props_failing_on(initial, None)
  }

  fn props_failing_on(&self, initial: ReceiveTimeoutSetting, failing_attempt: Option<usize>) -> Props {
    let (clock, constructions, starts, deliveries) =
      (self.clock.clone(), self.constructions.clone(), self.starts.clone(), self.deliveries.clone());
    Props::new(move || {
      let attempt = constructions.fetch_add(1, Ordering::Relaxed) + 1;
      assert!(failing_attempt != Some(attempt), "expected");
      TimeoutCounter { clock: clock.clone(), starts: starts.clone(), deliveries: deliveries.clone(), initial }
    })
  }

  fn restarting_parent(&mut self) -> ActorRef {
    let parent = self.spec.system_mut().actor_of(Props::new(|| RestartingParent));
    self.spec.system_mut().run_until_idle();
    parent
  }

  fn expected_failures() -> EventFilter {
    EventFilter::typed(any::type_name::<&str>()).with_message("expected")
  }

  fn started(&mut self, initial: ReceiveTimeoutSetting) -> TestActorRef {
    let props = self.props(initial);
    TestActorRef::from_props(self.spec.system_mut(), props)
  }

  fn advance_to(&self, second: u64) {
    self.clock.0.store(second, Ordering::Relaxed);
  }

  fn assert_deliveries(&mut self, expected: [usize; 4]) {
    let observed = [9, 10, 14, 15].map(|second| {
      self.advance_to(second);
      self.spec.system_mut().run_until_idle();
      self.deliveries.load(Ordering::Relaxed)
    });
    assert_eq!(observed, expected, "cumulative ReceiveTimeout deliveries at [9, 10, 14, 15] seconds");
    self.advance_to(25);
    self.spec.system_mut().run_until_idle();
    assert_eq!(self.deliveries.load(Ordering::Relaxed), 1, "the first timeout was delivered exactly once");
    self.spec.terminate();
  }

  fn queue_start_and_clock_advance(&mut self) -> TestActorRef {
    let parent = self.restarting_parent();
    self.spec.system().register_not_influence_receive_timeout::<AdvanceClock>();
    let props = self.props_failing_on(TEN_SECONDS, Some(1));
    let reference = TestActorRef::from_props_with_supervisor(self.spec.system().downgrade(), props, &parent);
    reference.tell(AdvanceClock, self.spec.system().dead_letters());
    assert_eq!(self.starts.load(Ordering::Relaxed), 0);
    assert_eq!(self.clock.monotonic(), Duration::ZERO);
    reference
  }
}

#[test]
fn i3_started_receive_timeout_read_keeps_the_deadline() {
  let mut world = ReadDeadlines::new();
  let reference = world.started(TEN_SECONDS);
  world.advance_to(5);
  assert_eq!(reference.receive_timeout(), TEN_SECONDS);
  world.assert_deliveries([0, 1, 1, 1]);
}

#[test]
fn i3_started_underlying_snapshot_read_keeps_the_deadline() {
  let mut world = ReadDeadlines::new();
  let reference = world.started(TEN_SECONDS);
  world.advance_to(5);
  assert_eq!(reference.underlying_snapshot::<u32>(), 73);
  world.assert_deliveries([0, 1, 1, 1]);
}

#[test]
fn i3_explicit_probe_rearms_the_deadline() {
  let mut world = ReadDeadlines::new();
  let handle = ActorHandle::new();
  let target = world
    .spec
    .system()
    .downgrade()
    .try_spawn_test_actor(
      None,
      world.props(ReceiveTimeoutSetting::Undefined).with_dispatcher(CALLING_THREAD_DISPATCHER_ID),
      None,
      handle.clone(),
    )
    .unwrap();
  world.spec.system_mut().run_until_idle();
  assert!(handle.has_started());

  let first = handle.send_probe(&target);
  world.spec.system_mut().run_until_idle();
  assert_eq!(handle.processed_sequence(), first);
  assert_eq!(handle.receive_timeout(), ReceiveTimeoutSetting::Undefined);

  target.tell(TEN_SECONDS, world.spec.system().dead_letters());
  world.spec.system_mut().run_until_idle();
  world.advance_to(5);
  let second = handle.send_probe(&target);
  world.spec.system_mut().run_until_idle();
  assert_eq!(second, first + 1);
  assert_eq!(handle.processed_sequence(), second);
  assert_eq!(handle.receive_timeout(), TEN_SECONDS);
  assert_eq!(handle.read_snapshot::<u32>(), Some(73));
  world.assert_deliveries([0, 0, 0, 1]);
}

#[test]
fn i3_clock_advance_without_read_keeps_the_deadline() {
  let mut world = ReadDeadlines::new();
  let _reference = world.queue_start_and_clock_advance();
  ReadDeadlines::expected_failures().intercept_any(world.spec.system_mut(), || {});
  assert_eq!(world.clock.monotonic(), Duration::from_secs(5));
  world.assert_deliveries([0, 1, 1, 1]);
}

#[test]
fn i3_unstarted_receive_timeout_read_rearms_the_deadline() {
  let mut world = ReadDeadlines::new();
  let reference = world.queue_start_and_clock_advance();
  let setting =
    ReadDeadlines::expected_failures().intercept_any(world.spec.system_mut(), || reference.receive_timeout());
  assert_eq!(setting, TEN_SECONDS);
  assert_eq!(world.starts.load(Ordering::Relaxed), 1);
  assert_eq!(world.clock.monotonic(), Duration::from_secs(5));
  world.assert_deliveries([0, 0, 0, 1]);
}

#[test]
fn i3_unstarted_underlying_snapshot_read_rearms_the_deadline() {
  let mut world = ReadDeadlines::new();
  let reference = world.queue_start_and_clock_advance();
  let snapshot = ReadDeadlines::expected_failures()
    .intercept_any(world.spec.system_mut(), || reference.underlying_snapshot::<u32>());
  assert_eq!(snapshot, 73);
  assert_eq!(world.starts.load(Ordering::Relaxed), 1);
  assert_eq!(world.clock.monotonic(), Duration::from_secs(5));
  world.assert_deliveries([0, 0, 0, 1]);
}

// A failed restart recipe keeps the actor field set (ActorCell.scala:645-652,
// 737-740 and FaultHandling.scala:286-301). Pekko's underlyingActor therefore
// reads directly, including after the next restart succeeds.
#[test]
fn i3_started_read_after_a_failed_restart_keeps_the_deadline() {
  let mut world = ReadDeadlines::new();
  let parent = world.restarting_parent();
  let timeout = ReceiveTimeoutSetting::Finite(Duration::from_secs(8));
  let props = world.props_failing_on(timeout, Some(2));
  let reference = TestActorRef::from_props_with_supervisor(world.spec.system_mut(), props, &parent);
  let sender = world.spec.system().dead_letters();
  world.advance_to(2);
  ReadDeadlines::expected_failures().intercept_any(world.spec.system_mut(), || reference.tell("boom", sender));
  assert_eq!(world.constructions.load(Ordering::Relaxed), 3);
  assert_eq!(world.starts.load(Ordering::Relaxed), 2);
  assert!(!reference.is_terminated());
  // The replacement starts at 2 seconds, so its timeout is due at 10.
  world.advance_to(7);
  assert_eq!(reference.receive_timeout(), timeout);
  world.assert_deliveries([0, 1, 1, 1]);
}

// After the first start fails, the actor field is null (ActorCell.scala:661-665).
// Pekko queues InternalGetActor, which runs after the retried Create.
#[test]
fn i3_read_queued_after_a_failed_start_rearms_the_deadline() {
  let mut world = ReadDeadlines::new();
  let parent = world.restarting_parent();
  world.spec.system().register_not_influence_receive_timeout::<AdvanceClock>();
  let props = world.props_failing_on(TEN_SECONDS, Some(1));
  let reference = TestActorRef::from_props_with_supervisor(world.spec.system().downgrade(), props, &parent);
  let sender = world.spec.system().dead_letters();
  reference.tell(AdvanceClock, sender);
  assert_eq!(world.constructions.load(Ordering::Relaxed), 1);
  assert_eq!(world.starts.load(Ordering::Relaxed), 0);
  let setting =
    ReadDeadlines::expected_failures().intercept_any(world.spec.system_mut(), || reference.receive_timeout());
  assert_eq!(setting, TEN_SECONDS);
  assert_eq!(world.constructions.load(Ordering::Relaxed), 2);
  assert_eq!(world.starts.load(Ordering::Relaxed), 1);
  assert_eq!(world.clock.monotonic(), Duration::from_secs(5));
  world.assert_deliveries([0, 0, 0, 1]);
}

#[test]
fn i3_started_read_preserves_one_already_queued_timeout() {
  let mut world = ReadDeadlines::new();
  let reference = world.started(ReceiveTimeoutSetting::Undefined);
  reference.tell(TEN_SECONDS, world.spec.system().dead_letters());
  // Advance past the deadline; reading `receive_timeout` must not cancel or
  // swallow the already-due `ReceiveTimeout`.
  world.advance_to(10);
  assert_eq!(reference.receive_timeout(), TEN_SECONDS);
  world.spec.system_mut().run_until_idle();
  assert_eq!(world.deliveries.load(Ordering::Relaxed), 1);
  world.spec.terminate();
}

// ---------------------------------------------------------------------------
// I12 (item 1737, a label outside the design doc) reads an actor whose parent
// has not decided on its failure yet. Pekko's underlyingActor returns the
// retained instance directly: a failure suspends the mailbox and sends Failed
// to the parent but keeps the actor field
// (FaultHandling.scala:215-233, ActorCell.scala:737-740), so the read needs no
// turn of the parent (TestActorRef.scala:124-131). The parent is a started
// actor, because the guardian decides inline (#488) and leaves no window.

#[derive(Clone, Debug, PartialEq)]
struct Instance {
  generation: usize,
  failures: usize,
}

struct Fail;

struct FailingChild {
  instance: Instance,
  raised: Arc<AtomicUsize>,
}

impl Actor for FailingChild {
  fn receive(&mut self, _context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if message.is::<Fail>() {
      self.instance.failures += 1;
      self.raised.fetch_add(1, Ordering::Relaxed);
      panic!("held decision");
    };
    Ok(())
  }

  fn underlying_snapshot(&self) -> Option<Box<dyn Any + Send + Sync>> {
    Some(Box::new(self.instance.clone()))
  }
}

struct DecidingParent {
  decisions: Arc<AtomicUsize>,
  directive: Directive,
}

impl Actor for DecidingParent {
  fn receive(&mut self, _context: &mut ActorContext<'_>, _message: Message) -> Result<(), ActorError> {
    Ok(())
  }

  fn supervisor_strategy(&self) -> SupervisorStrategy {
    counting_strategy(&self.decisions, self.directive)
  }
}

/// Answers `directive` to every failure and counts the decisions.
fn counting_strategy(decisions: &Arc<AtomicUsize>, directive: Directive) -> SupervisorStrategy {
  let decisions = decisions.clone();
  SupervisorStrategy::one_for_one(10)
    .with_decider(move |_, _| {
      decisions.fetch_add(1, Ordering::Relaxed);
      directive
    })
    .with_logging_enabled(false)
}

/// Starts a [`FailingChild`] as an ordinary actor, with no test handle,
/// and publishes its reference.
struct PlainChildParent {
  decisions: Arc<AtomicUsize>,
  raised: Arc<AtomicUsize>,
  child: Arc<Mutex<Option<ActorRef>>>,
}

impl Actor for PlainChildParent {
  fn pre_start(&mut self, context: &mut ActorContext<'_>) -> Result<(), ActorError> {
    let raised = self.raised.clone();
    let props =
      Props::new(move || FailingChild { instance: Instance { generation: 1, failures: 0 }, raised: raised.clone() });
    let child = context.actor_of(props, "plain").expect("the plain child starts");
    *self.child.lock().unwrap() = Some(child);
    Ok(())
  }

  fn receive(&mut self, _context: &mut ActorContext<'_>, _message: Message) -> Result<(), ActorError> {
    Ok(())
  }

  fn supervisor_strategy(&self) -> SupervisorStrategy {
    counting_strategy(&self.decisions, Directive::Restart)
  }
}

struct HeldDecision {
  spec: FraktorSpec,
  decisions: Arc<AtomicUsize>,
  child: TestActorRef,
}

impl HeldDecision {
  /// Fails the child once and stops before its parent runs, so the
  /// parent's `Failed` is queued and the decider has not been called.
  fn new(directive: Directive) -> Self {
    let mut spec = FraktorSpec::new(SPEC_SYSTEM_NAME);
    let decisions = Arc::new(AtomicUsize::new(0));
    let parent_decisions = decisions.clone();
    let parent =
      spec.system_mut().actor_of(Props::new(move || DecidingParent { decisions: parent_decisions.clone(), directive }));
    spec.system_mut().run_until_idle();
    let (generations, raised) = (Arc::new(AtomicUsize::new(0)), Arc::new(AtomicUsize::new(0)));
    let child_raised = raised.clone();
    let props = Props::new(move || FailingChild {
      instance: Instance { generation: generations.fetch_add(1, Ordering::Relaxed) + 1, failures: 0 },
      raised: child_raised.clone(),
    });
    let child = TestActorRef::from_props_with_supervisor(spec.system_mut(), props, &parent);
    assert_eq!(child.underlying_snapshot::<Instance>(), Instance { generation: 1, failures: 0 });
    spec.system_mut().run_until_idle();
    child.tell(Fail, spec.system().dead_letters());
    assert_eq!(raised.load(Ordering::Relaxed), 1, "fixed input: the child has failed");
    assert_eq!(decisions.load(Ordering::Relaxed), 0, "fixed input: the parent's decision is still pending");
    assert!(!child.is_terminated(), "fixed input: the failed child is suspended, not stopped");
    Self { spec, decisions, child }
  }

  fn decisions(&self) -> usize {
    self.decisions.load(Ordering::Relaxed)
  }
}

#[test]
fn i12_snapshot_read_while_the_parent_decision_is_held_returns_the_failed_instance() {
  let mut world = HeldDecision::new(Directive::Restart);
  let read = panic::catch_unwind(AssertUnwindSafe(|| world.child.underlying_snapshot::<Instance>()))
    .map_err(|error| panic_message(&error));
  let decisions_after_read = world.decisions();
  assert_eq!(
    (read, decisions_after_read),
    (Ok(Instance { generation: 1, failures: 1 }), 0),
    "Pekko returns the failed instance and leaves the parent's decision pending"
  );
  world.spec.system_mut().run_until_idle();
  assert_eq!(world.decisions(), 1);
  world.spec.terminate();
}

#[test]
fn i12_receive_timeout_read_while_the_parent_decision_is_held_leaves_it_pending() {
  let mut world = HeldDecision::new(Directive::Restart);
  let read =
    panic::catch_unwind(AssertUnwindSafe(|| world.child.receive_timeout())).map_err(|error| panic_message(&error));
  let decisions_after_read = world.decisions();
  assert_eq!(
    (read, decisions_after_read),
    (Ok(ReceiveTimeoutSetting::Undefined), 0),
    "Pekko reads context.receiveTimeout off the failed instance without a parent turn"
  );
  world.spec.terminate();
}

#[test]
fn i12_direct_read_of_an_actor_without_a_test_handle_reads_nothing() {
  let mut spec = FraktorSpec::new(SPEC_SYSTEM_NAME);
  let (decisions, raised) = (Arc::new(AtomicUsize::new(0)), Arc::new(AtomicUsize::new(0)));
  let slot = Arc::new(Mutex::new(None));
  let (parent_decisions, parent_raised, parent_slot) = (decisions.clone(), raised.clone(), slot.clone());
  spec.system_mut().actor_of(Props::new(move || PlainChildParent {
    decisions: parent_decisions.clone(),
    raised: parent_raised.clone(),
    child: parent_slot.clone(),
  }));
  spec.system_mut().run_until_idle();
  let child = slot.lock().unwrap().clone().expect("fixed input: the parent published its child");
  child.tell(Fail, spec.system().dead_letters());
  assert!(spec.system_mut().run_one(), "the child handles its failing message");
  assert_eq!(raised.load(Ordering::Relaxed), 1, "fixed input: the child has failed");
  assert_eq!(decisions.load(Ordering::Relaxed), 0, "fixed input: the parent's decision is still pending");

  let read = spec.system().downgrade().read_failed_directly(&child);
  assert_eq!(
    (read, decisions.load(Ordering::Relaxed)),
    (false, 0),
    "a reference without a test handle has nowhere to write the read"
  );

  spec.system_mut().run_until_idle();
  child.tell(Fail, spec.system().dead_letters());
  spec.system_mut().run_until_idle();
  assert_eq!(
    (decisions.load(Ordering::Relaxed), raised.load(Ordering::Relaxed)),
    (2, 2),
    "the cell went back to its mailbox: the restarted child runs and fails again"
  );
  spec.terminate();
}

#[test]
fn i12_read_after_a_restart_decision_returns_the_new_instance() {
  let mut world = HeldDecision::new(Directive::Restart);
  world.spec.system_mut().run_until_idle();
  assert_eq!(world.decisions(), 1);
  assert_eq!(world.child.underlying_snapshot::<Instance>(), Instance { generation: 2, failures: 0 });
  world.spec.terminate();
}

#[test]
fn i12_read_after_a_stop_decision_reports_the_terminated_actor() {
  let mut world = HeldDecision::new(Directive::Stop);
  world.spec.system_mut().run_until_idle();
  assert_eq!(world.decisions(), 1);
  assert!(world.child.is_terminated());
  let error = panic::catch_unwind(AssertUnwindSafe(|| world.child.underlying_snapshot::<Instance>()))
    .expect_err("reading a stopped actor panics");
  assert!(panic_message(&error).contains("underlying actor is terminated"), "{}", panic_message(&error));
  world.spec.terminate();
}

#[test]
fn i12_read_after_a_resume_decision_follows_the_mailbox_again() {
  let mut world = HeldDecision::new(Directive::Resume);
  world.spec.system_mut().run_until_idle();
  assert_eq!(world.decisions(), 1);
  world.child.tell(Fail, world.spec.system().dead_letters());
  let read = panic::catch_unwind(AssertUnwindSafe(|| world.child.underlying_snapshot::<Instance>()))
    .map_err(|error| panic_message(&error));
  assert_eq!(read, Ok(Instance { generation: 1, failures: 2 }), "the read waits behind the queued failing message");
  world.spec.terminate();
}

// A stop or a restart that must wait for children keeps the instance. Pekko's
// underlyingActor throws only when the mailbox is closed and otherwise
// returns the actor field as it stands (TestActorRef.scala:124-133,
// dungeon/Dispatch.scala:71). The field is cleared only by a failed creation
// and at the end of finishTerminate, not by clearActorFields
// (ActorCell.scala:661-666, 737-745; dungeon/FaultHandling.scala:247-276),
// and finishRecreate replaces it only once the children are gone
// (dungeon/FaultHandling.scala:92-117, 278-286). The three states are:
// - held decision: the failed instance, without a turn of the parent (above);
// - instance retained while a stop or a restart waits for children: that
//   instance, without a turn of the grandchild;
// - instance discarded: the new one after the restart, and "underlying actor
//   is terminated" after the stop.

/// Records its own stop: the grandchild a stop or a restart waits for.
struct Grandchild {
  stopped: Arc<AtomicBool>,
}

impl Actor for Grandchild {
  fn receive(&mut self, _context: &mut ActorContext<'_>, _message: Message) -> Result<(), ActorError> {
    Ok(())
  }

  fn post_stop(&mut self) -> Result<(), ActorError> {
    self.stopped.store(true, Ordering::Relaxed);
    Ok(())
  }
}

/// A [`FailingChild`] that starts one grandchild and counts its
/// `pre_restart` runs.
struct ParentingChild {
  failing: FailingChild,
  pre_restarts: Arc<AtomicUsize>,
  grandchild_stopped: Arc<AtomicBool>,
}

impl Actor for ParentingChild {
  fn pre_start(&mut self, context: &mut ActorContext<'_>) -> Result<(), ActorError> {
    let stopped = self.grandchild_stopped.clone();
    let grandchild = Props::new(move || Grandchild { stopped: stopped.clone() });
    context.actor_of(grandchild, "grandchild").expect("the grandchild starts");
    Ok(())
  }

  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    self.failing.receive(context, message)?;
    Ok(())
  }

  fn pre_restart(
    &mut self,
    context: &mut ActorContext<'_>,
    reason: &supervision::FailureCause,
    message: Option<&Message>,
  ) -> Result<(), ActorError> {
    self.pre_restarts.fetch_add(1, Ordering::Relaxed);
    self.failing.pre_restart(context, reason, message)?;
    Ok(())
  }

  fn underlying_snapshot(&self) -> Option<Box<dyn Any + Send + Sync>> {
    self.failing.underlying_snapshot()
  }
}

struct WaitingForGrandchild {
  spec: FraktorSpec,
  decisions: Arc<AtomicUsize>,
  pre_restarts: Arc<AtomicUsize>,
  grandchild_stopped: Arc<AtomicBool>,
  step_boundary: ActorRef,
  child: TestActorRef,
}

impl WaitingForGrandchild {
  /// Starts a child with one grandchild under a parent that restarts it.
  fn new() -> Self {
    let mut spec = FraktorSpec::new(SPEC_SYSTEM_NAME);
    let decisions = Arc::new(AtomicUsize::new(0));
    let parent_decisions = decisions.clone();
    let directive = Directive::Restart;
    let parent =
      spec.system_mut().actor_of(Props::new(move || DecidingParent { decisions: parent_decisions.clone(), directive }));
    let step_boundary = spec.system_mut().actor_of(Props::new(|| Idle));
    spec.system_mut().run_until_idle();
    let (generations, raised) = (Arc::new(AtomicUsize::new(0)), Arc::new(AtomicUsize::new(0)));
    let (pre_restarts, grandchild_stopped) = (Arc::new(AtomicUsize::new(0)), Arc::new(AtomicBool::new(false)));
    let (child_pre_restarts, child_grandchild_stopped) = (pre_restarts.clone(), grandchild_stopped.clone());
    let props = Props::new(move || ParentingChild {
      failing: FailingChild {
        instance: Instance { generation: generations.fetch_add(1, Ordering::Relaxed) + 1, failures: 0 },
        raised: raised.clone(),
      },
      pre_restarts: child_pre_restarts.clone(),
      grandchild_stopped: child_grandchild_stopped.clone(),
    });
    let child = TestActorRef::from_props_with_supervisor(spec.system_mut(), props, &parent);
    spec.system_mut().run_until_idle();
    Self { spec, decisions, pre_restarts, grandchild_stopped, step_boundary, child }
  }

  /// Runs the system turns queued so far and stops at the idle actor's
  /// message: `run_one` skips system-only turns, so without this message
  /// it would also run the grandchild's stop.
  fn step(&mut self) {
    self.step_boundary.tell((), self.spec.system().dead_letters());
    assert!(self.spec.system_mut().run_one(), "the idle actor takes the step message");
  }

  fn grandchild_stopped(&self) -> bool {
    self.grandchild_stopped.load(Ordering::Relaxed)
  }
}

// A child suspended because its parent failed keeps its instance too: the
// parent's handleInvokeFailure suspends its children and leaves their actor
// field alone (dungeon/FaultHandling.scala:124-128, 215-235), so Pekko's
// underlyingActor returns the child at once while the grandparent has not
// decided (TestActorRef.scala:124-133). The port reads such a child through a
// probe, because no failure is recorded on the child itself; the probe drives
// the grandparent's restart, whose pre_restart stops the child.
#[test]
fn i12_read_of_a_child_suspended_by_its_failed_parent_returns_the_instance() {
  let mut spec = FraktorSpec::new(SPEC_SYSTEM_NAME);
  let (decisions, raised) = (Arc::new(AtomicUsize::new(0)), Arc::new(AtomicUsize::new(0)));
  let slot = Arc::new(Mutex::new(None));
  let (grandparent_decisions, parent_raised, parent_slot) = (decisions.clone(), raised.clone(), slot.clone());
  spec.system_mut().actor_of(Props::new(move || PlainChildParent {
    decisions: grandparent_decisions.clone(),
    raised: parent_raised.clone(),
    child: parent_slot.clone(),
  }));
  spec.system_mut().run_until_idle();
  let parent = slot.lock().unwrap().clone().expect("fixed input: the grandparent published the parent");
  let child_raised = Arc::new(AtomicUsize::new(0));
  let props = Props::new(move || FailingChild {
    instance: Instance { generation: 7, failures: 0 },
    raised: child_raised.clone(),
  });
  let child = TestActorRef::from_props_with_supervisor(spec.system_mut(), props, &parent);
  spec.system_mut().run_until_idle();
  parent.tell(Fail, spec.system().dead_letters());
  assert!(spec.system_mut().run_one(), "the parent handles its failing message");
  assert_eq!(raised.load(Ordering::Relaxed), 1, "fixed input: the parent has failed");
  assert_eq!(decisions.load(Ordering::Relaxed), 0, "fixed input: the grandparent's decision is still pending");
  assert!(!child.is_terminated(), "fixed input: the child is suspended, not stopped");

  let read = panic::catch_unwind(AssertUnwindSafe(|| child.underlying_snapshot::<Instance>()))
    .map_err(|error| panic_message(&error));
  assert_eq!(
    (read, decisions.load(Ordering::Relaxed)),
    (Ok(Instance { generation: 7, failures: 0 }), 0),
    "Pekko returns the suspended child's instance without a turn of the grandparent"
  );
  spec.terminate();
}

/// Fails on [`Fail`] and starts one idle child, whose reference it
/// publishes.
struct FailingWithChild {
  raised: Arc<AtomicUsize>,
  middle: Arc<Mutex<Option<ActorRef>>>,
}

impl Actor for FailingWithChild {
  fn pre_start(&mut self, context: &mut ActorContext<'_>) -> Result<(), ActorError> {
    let middle = context.actor_of(Props::new(|| Idle), "middle").expect("the middle actor starts");
    *self.middle.lock().unwrap() = Some(middle);
    Ok(())
  }

  fn receive(&mut self, _context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if message.is::<Fail>() {
      self.raised.fetch_add(1, Ordering::Relaxed);
      panic!("held decision");
    };
    Ok(())
  }
}

/// Starts a [`FailingWithChild`], publishes it, and restarts it on failure,
/// counting the decisions.
struct GrandparentOfMiddle {
  decisions: Arc<AtomicUsize>,
  raised: Arc<AtomicUsize>,
  failing: Arc<Mutex<Option<ActorRef>>>,
  middle: Arc<Mutex<Option<ActorRef>>>,
}

impl Actor for GrandparentOfMiddle {
  fn pre_start(&mut self, context: &mut ActorContext<'_>) -> Result<(), ActorError> {
    let (raised, middle) = (self.raised.clone(), self.middle.clone());
    let props = Props::new(move || FailingWithChild { raised: raised.clone(), middle: middle.clone() });
    let failing = context.actor_of(props, "failing").expect("the failing actor starts");
    *self.failing.lock().unwrap() = Some(failing);
    Ok(())
  }

  fn receive(&mut self, _context: &mut ActorContext<'_>, _message: Message) -> Result<(), ActorError> {
    Ok(())
  }

  fn supervisor_strategy(&self) -> SupervisorStrategy {
    counting_strategy(&self.decisions, Directive::Restart)
  }
}

// A failure suspends the whole subtree below the failed actor: its child
// takes Suspend and suspends its own children in turn, and no instance is
// cleared (dungeon/FaultHandling.scala:124-128, 215-235). Pekko's
// underlyingActor therefore returns a grandchild of the failed actor at once
// (TestActorRef.scala:124-133), although no failure is recorded on its parent.
#[test]
fn i12_read_of_a_grandchild_suspended_through_its_parent_returns_the_instance() {
  let mut spec = FraktorSpec::new(SPEC_SYSTEM_NAME);
  let (decisions, raised) = (Arc::new(AtomicUsize::new(0)), Arc::new(AtomicUsize::new(0)));
  let (failing_slot, middle_slot) = (Arc::new(Mutex::new(None)), Arc::new(Mutex::new(None)));
  let (grandparent_decisions, grandparent_raised) = (decisions.clone(), raised.clone());
  let (grandparent_failing, grandparent_middle) = (failing_slot.clone(), middle_slot.clone());
  spec.system_mut().actor_of(Props::new(move || GrandparentOfMiddle {
    decisions: grandparent_decisions.clone(),
    raised: grandparent_raised.clone(),
    failing: grandparent_failing.clone(),
    middle: grandparent_middle.clone(),
  }));
  spec.system_mut().run_until_idle();
  let failing = failing_slot.lock().unwrap().clone().expect("fixed input: the failing actor is published");
  let middle = middle_slot.lock().unwrap().clone().expect("fixed input: the middle actor is published");
  let child_raised = Arc::new(AtomicUsize::new(0));
  let props = Props::new(move || FailingChild {
    instance: Instance { generation: 9, failures: 0 },
    raised: child_raised.clone(),
  });
  let child = TestActorRef::from_props_with_supervisor(spec.system_mut(), props, &middle);
  spec.system_mut().run_until_idle();
  failing.tell(Fail, spec.system().dead_letters());
  assert!(spec.system_mut().run_one(), "the failing actor handles its failing message");
  assert_eq!(raised.load(Ordering::Relaxed), 1, "fixed input: the grandparent of the child has failed");
  assert_eq!(decisions.load(Ordering::Relaxed), 0, "fixed input: the decision on that failure is still pending");
  assert!(!child.is_terminated(), "fixed input: the child is suspended, not stopped");

  let read = panic::catch_unwind(AssertUnwindSafe(|| child.underlying_snapshot::<Instance>()))
    .map_err(|error| panic_message(&error));
  assert_eq!(
    (read, decisions.load(Ordering::Relaxed)),
    (Ok(Instance { generation: 9, failures: 0 }), 0),
    "Pekko returns the suspended grandchild's instance without a turn of the deciding actor"
  );
  spec.terminate();
}

/// A [`FailingChild`] whose first `post_restart` fails, which leaves the
/// new instance in place and marks the actor as failed fatally.
struct PostRestartFailsOnce {
  failing: FailingChild,
  post_restarts: Arc<AtomicUsize>,
}

impl Actor for PostRestartFailsOnce {
  fn pre_start(&mut self, context: &mut ActorContext<'_>) -> Result<(), ActorError> {
    // A plain hand-driven grandchild defers `finishRecreate` until its own
    // termination turn, so the failing `post_restart` runs outside the
    // parent's system-message drain and leaves the parent's second decision
    // pending for observation.
    let _ = context.actor_of(Props::new(|| Idle), "grandchild").expect("the grandchild starts");
    Ok(())
  }

  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    self.failing.receive(context, message)?;
    Ok(())
  }

  fn post_restart(&mut self, _context: &mut ActorContext<'_>, _reason: &FailureCause) -> Result<(), ActorError> {
    assert!(self.post_restarts.fetch_add(1, Ordering::Relaxed) != 0, "post_restart fails once");
    Ok(())
  }

  fn underlying_snapshot(&self) -> Option<Box<dyn Any + Send + Sync>> {
    self.failing.underlying_snapshot()
  }
}

// When postRestart fails, finishRecreate has already installed the fresh
// instance; it marks the actor FailedFatally, keeps the instance and reports
// the failure (dungeon/FaultHandling.scala:278-301, ActorCell.scala:641-659).
// Pekko's underlyingActor returns that fresh instance at once while the
// parent's second decision is pending (TestActorRef.scala:124-133).
#[test]
fn i12_read_after_a_failed_post_restart_returns_the_fresh_instance() {
  let mut spec = FraktorSpec::new(SPEC_SYSTEM_NAME);
  let decisions = Arc::new(AtomicUsize::new(0));
  let parent_decisions = decisions.clone();
  let directive = Directive::Restart;
  let parent =
    spec.system_mut().actor_of(Props::new(move || DecidingParent { decisions: parent_decisions.clone(), directive }));
  let step_boundary = spec.system_mut().actor_of(Props::new(|| Idle));
  spec.system_mut().run_until_idle();
  let (generations, raised) = (Arc::new(AtomicUsize::new(0)), Arc::new(AtomicUsize::new(0)));
  let post_restarts = Arc::new(AtomicUsize::new(0));
  let child_post_restarts = post_restarts.clone();
  let props = Props::new(move || PostRestartFailsOnce {
    failing: FailingChild {
      instance: Instance { generation: generations.fetch_add(1, Ordering::Relaxed) + 1, failures: 0 },
      raised: raised.clone(),
    },
    post_restarts: child_post_restarts.clone(),
  });
  let child = TestActorRef::from_props_with_supervisor(spec.system_mut(), props, &parent);
  spec.system_mut().run_until_idle();
  let sender = spec.system().dead_letters();
  child.tell(Fail, sender.clone());
  // First step runs the parent's Restart decision, which synchronously runs
  // `pre_restart` on the CallingThread child and asks the plain grandchild to
  // stop. Second step stops the grandchild, whose termination notice runs
  // `finishRecreate` and the failing `post_restart` synchronously, queuing the
  // second `Failed` on the parent without running it yet.
  step_boundary.tell((), sender.clone());
  assert!(spec.system_mut().run_one(), "the idle actor takes the first step message");
  assert_eq!(decisions.load(Ordering::Relaxed), 1, "fixed input: the parent has decided on a restart");
  step_boundary.tell((), sender);
  assert!(spec.system_mut().run_one(), "the idle actor takes the second step message");
  assert_eq!(post_restarts.load(Ordering::Relaxed), 1, "fixed input: post_restart of the fresh instance has failed");
  assert_eq!(decisions.load(Ordering::Relaxed), 1, "fixed input: the second decision is still pending");
  assert!(!child.is_terminated(), "fixed input: the child is suspended, not stopped");

  let read = panic::catch_unwind(AssertUnwindSafe(|| child.underlying_snapshot::<Instance>()))
    .map_err(|error| panic_message(&error));
  assert_eq!(
    (read, decisions.load(Ordering::Relaxed)),
    (Ok(Instance { generation: 2, failures: 0 }), 1),
    "Pekko returns the fresh instance it keeps after the failed post_restart, without a turn of the parent"
  );
  spec.terminate();
}

#[test]
fn i12_read_while_a_restart_waits_for_children_returns_the_retained_instance() {
  let mut world = WaitingForGrandchild::new();
  world.child.tell(Fail, world.spec.system().dead_letters());
  world.step();
  assert_eq!(world.decisions.load(Ordering::Relaxed), 1, "fixed input: the parent has decided on a restart");
  assert_eq!(world.pre_restarts.load(Ordering::Relaxed), 1, "fixed input: pre_restart has run on the old instance");
  assert!(!world.grandchild_stopped(), "fixed input: the restart waits for the grandchild");

  let read = panic::catch_unwind(AssertUnwindSafe(|| world.child.underlying_snapshot::<Instance>()))
    .map_err(|error| panic_message(&error));
  assert_eq!(
    (read, world.grandchild_stopped()),
    (Ok(Instance { generation: 1, failures: 1 }), false),
    "Pekko returns the old instance it keeps until finishRecreate, without a turn of the grandchild"
  );

  world.spec.system_mut().run_until_idle();
  assert!(world.grandchild_stopped(), "fixed input: the grandchild has stopped and the restart has finished");
  assert_eq!(
    world.child.underlying_snapshot::<Instance>(),
    Instance { generation: 2, failures: 0 },
    "once the old instance is replaced, the read finds the new one"
  );
  world.spec.terminate();
}

#[test]
fn i12_read_while_a_stop_waits_for_children_returns_the_retained_instance() {
  let mut world = WaitingForGrandchild::new();
  let child = world.child.actor_ref();
  world.spec.system_mut().stop(&child);
  assert!(!world.grandchild_stopped(), "fixed input: the stop waits for the grandchild");
  assert!(!world.child.is_terminated(), "fixed input: the child has not finished its stop");

  let read = panic::catch_unwind(AssertUnwindSafe(|| world.child.underlying_snapshot::<Instance>()))
    .map_err(|error| panic_message(&error));
  assert_eq!(
    (read, world.grandchild_stopped(), world.child.is_terminated()),
    (Ok(Instance { generation: 1, failures: 0 }), false, false),
    "Pekko returns the instance it keeps until finishTerminate, without a turn of the grandchild"
  );

  world.spec.system_mut().run_until_idle();
  assert!(world.child.is_terminated(), "fixed input: the stop has finished and discarded the instance");
  let read = panic::catch_unwind(AssertUnwindSafe(|| world.child.underlying_snapshot::<Instance>()))
    .map_err(|error| panic_message(&error));
  assert!(
    read.as_ref().is_err_and(|message| message.contains("underlying actor is terminated")),
    "a closed mailbox reports the terminated actor: {read:?}"
  );
  assert_eq!(world.pre_restarts.load(Ordering::Relaxed), 0);
  world.spec.terminate();
}
