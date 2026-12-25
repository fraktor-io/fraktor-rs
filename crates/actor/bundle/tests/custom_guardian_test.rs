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

// Tests for `ActorSystem::with_guardian` (#734), the port of the
// `guardianProps` of Pekko v2.0.0's `ActorSystemImpl`
// (`ActorSystem.scala:827-834`). The guardian is the cell of `/user`
// (`ActorRefProvider.scala:565-591`), its children are the top-level actors,
// a top-level actor from outside is refused (`ActorSystem.scala:944-968`), and
// the system ends once the guardian has stopped: `/system` watches `/user`
// (`ActorRefProvider.scala:346-357`, `:620-627`), and the root guardian stops
// a failed `/user` (`ActorRefProvider.scala:525-529`).

use std::num::NonZeroUsize;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use fraktor_actor::adaptor::{std_dispatcher_prerequisites, ChannelBoundary};
use fraktor_actor_adaptor_std::thread_pool::ThreadPoolExecutorFactory;
use fraktor_actor_kernel::kernel::actor::actor_ref::ActorRef;
use fraktor_actor_kernel::kernel::actor::actor_system::ActorSystem;
use fraktor_actor_kernel::kernel::actor::dead_letter::SuppressedDeadLetter;
use fraktor_actor_kernel::kernel::actor::dispatch_settings::DispatchSettings;
use fraktor_actor_kernel::kernel::actor::error::ActorCreationError;
use fraktor_actor_kernel::kernel::actor::error::UnsupportedOperationException;
use fraktor_actor_kernel::kernel::actor::extension::{Extension, ExtensionError, ExtensionId, ExtensionPreparation};
use fraktor_actor_kernel::kernel::actor::setup::ActorSystemSetup;
use fraktor_actor_kernel::kernel::actor::test_support::ActorHandle;
use fraktor_actor_kernel::kernel::actor::Actor;
use fraktor_actor_kernel::kernel::actor::ActorContext;
use fraktor_actor_kernel::kernel::actor::Kill;
use fraktor_actor_kernel::kernel::actor::PoisonPill;
use fraktor_actor_kernel::kernel::actor::Props;
use fraktor_actor_kernel::kernel::actor::Terminated;
use fraktor_actor_kernel::kernel::dispatch::{Dispatchers, Throughput, DEFAULT_DISPATCHER_ID, INTERNAL_DISPATCHER_ID};
use fraktor_actor_kernel::kernel::event::EventClass;
use fraktor_actor_kernel::kernel::message::Message;
use fraktor_actor_kernel::kernel::routing::router_config::FromConfig;
use fraktor_testkit::test_kit_extension::TestTimeFactor;

use fraktor_actor_kernel::kernel::actor::supervision::ActorError;
use std::panic;
use std::thread;
#[derive(Clone, Default)]
struct Log(Arc<Mutex<Vec<String>>>);

impl Log {
  fn push(&self, entry: impl Into<String>) {
    self.0.lock().expect("log lock").push(entry.into());
  }

  fn entries(&self) -> Vec<String> {
    self.0.lock().expect("log lock").clone()
  }
}

struct Leaf {
  name: &'static str,
  log: Log,
}

impl Actor for Leaf {
  fn pre_start(&mut self, _context: &mut ActorContext<'_>) -> Result<(), ActorError> {
    self.log.push(format!("{}:pre_start", self.name));
    Ok(())
  }

  fn post_stop(&mut self) -> Result<(), ActorError> {
    self.log.push(format!("{}:post_stop", self.name));
    Ok(())
  }

  fn receive(&mut self, _context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if let Some(text) = message.downcast_ref::<&'static str>() {
      self.log.push(format!("{}:{text}", self.name));
    };
    Ok(())
  }
}

/// A guardian that starts a child named `child`, and on `"stop"` stops
/// itself, on `"fail"` fails, and on any other text records it.
struct Guardian {
  log: Log,
}

impl Actor for Guardian {
  fn pre_start(&mut self, context: &mut ActorContext<'_>) -> Result<(), ActorError> {
    self.log.push("guardian:pre_start");
    let log = self.log.clone();
    context.actor_of(Props::new(move || Leaf { name: "child", log: log.clone() }), "child").expect("a free child name");
    Ok(())
  }

  fn post_stop(&mut self) -> Result<(), ActorError> {
    self.log.push("guardian:post_stop");
    Ok(())
  }

  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    match message.downcast_ref::<&'static str>() {
      | Some(&"stop") => {
        let me = context.self_ref();
        context.stop(&me);
      },
      | Some(&"fail") => panic!("the guardian fails"),
      | Some(text) => self.log.push(format!("guardian:{text}")),
      | None => {},
    };
    Ok(())
  }
}

fn guarded_system(name: &str, log: &Log) -> ActorSystem {
  let log = log.clone();
  let mut system = ActorSystem::with_guardian(
    name,
    Arc::new(ChannelBoundary::new()),
    ActorSystemSetup::empty(),
    Props::new(move || Guardian { log: log.clone() }),
  );
  system.run_until_idle();
  system
}

fn post_stops(log: &Log) -> Vec<String> {
  log.entries().into_iter().filter(|entry| entry.ends_with(":post_stop")).collect()
}

#[test]
fn the_guardian_is_the_user_cell_and_its_children_are_top_level() {
  let log = Log::default();
  let mut system = guarded_system("customGuardianStart", &log);

  let guardian = system.guardian();
  let root = system.dead_letters().path().parent();
  assert_eq!(guardian.path(), root.with_child("user"));
  assert_eq!(system.resolve_actor_ref(&root.with_child("user")), guardian);
  assert_eq!(log.entries(), vec!["guardian:pre_start", "child:pre_start"]);

  guardian.tell("hello", system.dead_letters());
  let child = system.resolve_actor_ref(&root.with_child("user").with_child("child"));
  child.tell("hi", system.dead_letters());
  system.run_until_idle();

  assert_eq!(log.entries(), vec!["guardian:pre_start", "child:pre_start", "guardian:hello", "child:hi"]);
  assert!(!system.is_terminated());
  system.terminate();
}

#[test]
fn every_outside_top_level_creation_is_refused_before_the_name_check() {
  let log = Log::default();
  let mut system = guarded_system("customGuardianRefusal", &log);

  let unnamed = system.try_actor_of(Props::empty(), None).expect_err("refused");
  assert_eq!(
    unnamed.to_string(),
    "cannot create top-level actor from the outside on ActorSystem with custom user guardian"
  );
  let named = system.actor_of_named(Props::empty(), "child").expect_err("refused before the taken name");
  assert!(matches!(named, ActorCreationError::UnsupportedOperation(_)), "{named:?}");
  assert_eq!(
    named.to_string(),
    "cannot create top-level actor [child] from the outside on ActorSystem with custom user guardian"
  );
  let null = system.actor_of_named(Props::empty(), None).expect_err("refused before the null name");
  assert!(null.is::<UnsupportedOperationException>(), "{null:?}");
  assert_eq!(
    null.to_string(),
    "cannot create top-level actor [null] from the outside on ActorSystem with custom user guardian"
  );
  system.terminate();
}

#[test]
fn the_system_ends_once_the_guardian_stops_itself() {
  let log = Log::default();
  let mut system = guarded_system("customGuardianSelfStop", &log);
  let service_log = log.clone();
  system
    .system_actor_of(Props::new(move || Leaf { name: "service", log: service_log.clone() }), "service")
    .expect("a free name below /system");
  system.run_until_idle();
  let end = system.when_terminated();

  system.guardian().tell("stop", system.dead_letters());
  system.run_until_idle();

  assert!(system.is_terminated());
  assert_eq!(post_stops(&log), vec!["child:post_stop", "guardian:post_stop", "service:post_stop"]);
  assert!(end.is_completed(), "the root guardian did not fail");
}

#[test]
fn the_system_ends_once_the_guardian_takes_a_poison_pill() {
  let log = Log::default();
  let mut system = guarded_system("customGuardianPoisonPill", &log);

  system.guardian().tell(PoisonPill, system.dead_letters());
  system.run_until_idle();

  assert!(system.is_terminated());
  assert_eq!(post_stops(&log), vec!["child:post_stop", "guardian:post_stop"]);
}

#[test]
fn the_root_guardian_stops_a_failed_guardian_and_the_system_ends() {
  let log = Log::default();
  let mut system = guarded_system("customGuardianFailure", &log);
  let end = system.when_terminated();

  system.guardian().tell("fail", system.dead_letters());
  system.run_until_idle();

  assert!(system.is_terminated());
  assert_eq!(post_stops(&log), vec!["child:post_stop", "guardian:post_stop"]);
  assert_eq!(log.entries().iter().filter(|entry| *entry == "guardian:pre_start").count(), 1, "not restarted");
  assert!(end.is_completed(), "the root guardian stops /user without failing itself");
}

#[test]
fn terminate_stops_the_guardian_after_its_children_and_before_system_actors() {
  let log = Log::default();
  let mut system = guarded_system("customGuardianTerminate", &log);
  let service_log = log.clone();
  system
    .system_actor_of(Props::new(move || Leaf { name: "service", log: service_log.clone() }), "service")
    .expect("a free name below /system");
  system.run_until_idle();

  system.terminate();
  system.run_until_idle();

  assert!(system.is_terminated());
  assert_eq!(post_stops(&log), vec!["child:post_stop", "guardian:post_stop", "service:post_stop"]);
}

/// A guardian that tells the actor it is given its last words, asks for the end of the
/// system and stops, all in one message.
struct LastWords;

impl Actor for LastWords {
  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    let me = context.self_ref();
    message.downcast_ref::<ActorRef>().expect("the listener").tell("last words", me.clone());
    drop(context.system().terminate());
    context.stop(&me);
    Ok(())
  }
}

// `/system` gets the end of `/user` as a message (`dungeon/DeathWatch.scala:100-116`)
// and stops its children in the turn in which it takes that message
// (`ActorRefProvider.scala:346-377`). One thread for all of them runs the listener before.
#[test]
fn an_actor_of_system_hears_the_last_words_of_the_guardian() {
  let one = Arc::new(ThreadPoolExecutorFactory::new(NonZeroUsize::MIN));
  let dispatchers = Dispatchers::with_defaults().with_executor(DEFAULT_DISPATCHER_ID, one, Throughput::new(5));
  let mut internal_is_default = DispatchSettings::new();
  internal_is_default.alias_dispatcher(INTERNAL_DISPATCHER_ID, DEFAULT_DISPATCHER_ID);
  let one_thread = ActorSystemSetup::empty()
    .with_setup(std_dispatcher_prerequisites())
    .with_setup(dispatchers)
    .with_setup(internal_is_default);
  for (how, setup) in [("by hand", ActorSystemSetup::empty()), ("on one thread", one_thread)] {
    let log = Log::default();
    let listens = log.clone();
    let boundary = Arc::new(ChannelBoundary::new());
    let mut system = ActorSystem::with_guardian("customGuardianLastWords", boundary, setup, Props::new(|| LastWords));
    let listener = Props::new(move || Leaf { name: "listener", log: listens.clone() });
    let listener = system.system_actor_of(listener, "listener").expect("a free name below /system");
    system.run_until_idle();

    system.guardian().tell(listener, system.dead_letters());
    system.run_until_idle();

    let end = system.when_terminated().try_await_result(TestTimeFactor::from_env().dilated(Duration::from_secs(10)));
    assert!(end.is_ok(), "the system ends {how}");
    assert_eq!(log.entries(), ["listener:pre_start", "listener:last words", "listener:post_stop"], "{how}");
  }
}

/// What ends a system.
type End = fn(&mut ActorSystem);

fn root_guardian(system: &ActorSystem) -> ActorRef {
  system.resolve_actor_ref(&system.dead_letters().path().parent())
}

// `/` watches `/system` and stops with it (`ActorRefProvider.scala:327`, `:625`). It asks its
// own children to stop (`dungeon/FaultHandling.scala:188`), so it asks the guardian, and the
// guardian asks its child. Nobody asked the guardian, and the system never ended (#2686).
// After a failure of `/` everybody stops too, but nothing completes the termination
// (`ActorRefProvider.scala:462-468`, `:483-490`).
#[test]
fn the_guardian_stops_with_the_other_guardians() {
  let ends: [(&str, End); 6] = [
    ("stop of /system", |system| system.stop(&system.system_guardian())),
    ("PoisonPill to /system", |system| system.system_guardian().tell(PoisonPill, system.dead_letters())),
    ("Kill to /system", |system| system.system_guardian().tell(Kill, system.dead_letters())),
    ("stop of /", |system| system.stop(&root_guardian(system))),
    ("PoisonPill to /", |system| root_guardian(system).tell(PoisonPill, system.dead_letters())),
    ("Kill to /", |system| root_guardian(system).tell(Kill, system.dead_letters())),
  ];
  for (way, end) in ends {
    for has_service in [false, true] {
      let log = Log::default();
      let mut system = guarded_system("customGuardianEnd", &log);
      if has_service {
        let log = log.clone();
        let service = Props::new(move || Leaf { name: "service", log: log.clone() });
        system.system_actor_of(service, "service").expect("a free name below /system");
        system.run_until_idle();
      }
      let outcome = system.when_terminated();

      end(&mut system);
      system.run_until_idle();

      let when = format!("{way}, an actor below /system: {has_service}");
      let completes = way != "Kill to /";
      assert_eq!(system.is_terminated(), completes, "{when}");
      let (service, branch): (Vec<_>, Vec<_>) =
        post_stops(&log).into_iter().partition(|entry| entry.starts_with("service"));
      assert_eq!(branch, ["child:post_stop", "guardian:post_stop"], "{when}");
      assert_eq!(service.len(), usize::from(has_service), "{when}");
      assert_eq!(outcome.is_completed(), completes, "{when}");
    }
  }
}

/// A guardian that stops the actor it is told, and starts two children after that.
struct LateParent(Log);

impl Actor for LateParent {
  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    context.stop(message.downcast_ref::<ActorRef>().expect("the actor to stop"));
    let [named, unnamed] = ["named", "unnamed"].map(|name| {
      let log = self.0.clone();
      Props::new(move || Leaf { name, log: log.clone() })
    });
    context.actor_of(named, "named").expect("a free child name");
    context.actor_of_anonymous(unnamed);
    Ok(())
  }
}

// The guardian refuses a child only once it has handled its `Terminate`
// (`dungeon/Children.scala:313-314`), and it does that after its `receive`.
#[test]
fn the_guardian_starts_children_in_the_receive_that_ends_the_system() {
  let log = Log::default();
  let guardian_log = log.clone();
  let props = Props::new(move || LateParent(guardian_log.clone()));
  let setup = ActorSystemSetup::empty();
  let mut system = ActorSystem::with_guardian("customGuardianLate", Arc::new(ChannelBoundary::new()), setup, props);

  system.guardian().tell(system.system_guardian(), system.dead_letters());
  system.run_until_idle();

  assert!(system.is_terminated());
  let mut entries = log.entries();
  entries.sort();
  assert_eq!(entries, ["named:post_stop", "named:pre_start", "unnamed:post_stop", "unnamed:pre_start"]);
}

// `/` asks only the children that it has left (`dungeon/FaultHandling.scala:188`).
#[test]
fn a_guardian_that_has_stopped_is_not_asked_to_stop() {
  let log = Log::default();
  let mut system = guarded_system("customGuardianLetters", &log);
  let letters = Log::default();
  let recorded = letters.clone();
  let guardian_path = system.guardian().path();
  let listener = system.function_ref("letters", move |_: Option<&ActorRef>, message: Message| {
    if let Some(letter) = message.downcast_ref::<SuppressedDeadLetter>() {
      if letter.sender().path() == guardian_path {
        recorded.push(letter.recipient().path().to_string());
      }
    }
  });
  system.event_stream().subscribe(Some(listener), EventClass::of::<SuppressedDeadLetter>());

  system.guardian().tell("stop", system.dead_letters());
  system.run_until_idle();

  assert!(system.is_terminated());
  assert_eq!(letters.entries(), Vec::<String>::new());
}

// `TestActorRef` takes `system.guardian` as its supervisor when none is given
// (`TestActorRef.scala:176`), so on a system with a guardian of its own the
// test actor is an ordinary child of that guardian, not a refused top-level
// actor.
#[test]
fn a_test_actor_without_a_supervisor_is_a_child_of_the_provided_guardian() {
  let log = Log::default();
  let mut system = guarded_system("customGuardianTestActor", &log);
  let handle = ActorHandle::new();
  let probe_log = log.clone();
  let probe = system
    .downgrade()
    .try_spawn_test_actor(
      None,
      Props::new(move || Leaf { name: "probe", log: probe_log.clone() }),
      Some("probe"),
      handle.clone(),
    )
    .expect("a test actor is created below the provided guardian");
  system.run_until_idle();

  assert_eq!(probe.path(), system.guardian().path().with_child("probe"));
  assert!(handle.has_started());

  system.terminate();
  system.run_until_idle();
  let stops = post_stops(&log);
  let guardian_at = stops.iter().position(|entry| entry == "guardian:post_stop").expect("the guardian stopped");
  let probe_at = stops.iter().position(|entry| entry == "probe:post_stop").expect("the test actor stopped");
  assert!(probe_at < guardian_at, "the guardian stops after its test actor child: {stops:?}");
}

/// A guardian that keeps sending itself a tick, from `pre_start` on.
struct Ticking {
  ticks: Arc<Mutex<usize>>,
}

impl Actor for Ticking {
  fn pre_start(&mut self, context: &mut ActorContext<'_>) -> Result<(), ActorError> {
    context.self_ref().tell("tick", context.self_ref());
    Ok(())
  }

  fn receive(&mut self, context: &mut ActorContext<'_>, _message: Message) -> Result<(), ActorError> {
    *self.ticks.lock().expect("ticks lock") += 1;
    context.self_ref().tell("tick", context.self_ref());
    Ok(())
  }
}

// Pekko starts the guardian on its dispatcher, apart from building the system,
// so a guardian that always has work left does not keep `with_guardian` from
// returning.
#[test]
fn with_guardian_returns_for_a_guardian_that_always_has_work() {
  let ticks = Arc::new(Mutex::new(0));
  let props = Props::new({
    let ticks = ticks.clone();
    move || Ticking { ticks: ticks.clone() }
  });
  let mut system = ActorSystem::with_guardian(
    "customGuardianTicking",
    Arc::new(ChannelBoundary::new()),
    ActorSystemSetup::empty(),
    props,
  );
  assert_eq!(*ticks.lock().expect("ticks lock"), 0, "the guardian has not run while the system was built");

  for _ in 0..4 {
    system.run_one();
  }
  assert!(*ticks.lock().expect("ticks lock") > 0, "the guardian runs once the system is driven");

  system.terminate();
  system.run_until_idle();
  assert!(system.is_terminated());
}

// The guardian is a cell, so its watchers hear of its end once, from the cell,
// and not again when the system ends the `/user` branch.
#[test]
fn a_watcher_of_the_provided_guardian_is_told_once() {
  let log = Log::default();
  let mut system = guarded_system("customGuardianWatcher", &log);
  let told = Arc::new(Mutex::new(0));
  let watcher = system.function_ref("guardianWatcher", {
    let told = told.clone();
    move |_: Option<&ActorRef>, message: Message| {
      if message.downcast_ref::<Terminated>().is_some() {
        *told.lock().expect("told lock") += 1;
      }
    }
  });
  let guardian = system.guardian();
  system.watch(&watcher, &guardian);
  system.run_until_idle();

  system.terminate();
  system.run_until_idle();

  assert!(system.is_terminated());
  assert_eq!(*told.lock().expect("told lock"), 1);
}

// The guardian has not run its `Create` right after `with_guardian` returns,
// but it is started with the system, as Pekko's `LocalActorRef` is, so a test
// actor can be attached to it at once; only an unstarted top-level actor
// refuses one (`TestActorRef.scala:37-41`, for a `RepointableActorRef`).
#[test]
fn a_test_actor_attaches_to_the_provided_guardian_before_the_system_is_driven() {
  let log = Log::default();
  let guardian_log = log.clone();
  let mut system = ActorSystem::with_guardian(
    "customGuardianEarlyTestActor",
    Arc::new(ChannelBoundary::new()),
    ActorSystemSetup::empty(),
    Props::new(move || Guardian { log: guardian_log.clone() }),
  );
  let handle = ActorHandle::new();
  let probe_log = log.clone();
  let probe = system
    .downgrade()
    .try_spawn_test_actor(
      None,
      Props::new(move || Leaf { name: "probe", log: probe_log.clone() }),
      Some("probe"),
      handle.clone(),
    )
    .expect("a test actor attaches to the guardian before it has run");
  system.run_until_idle();

  assert_eq!(probe.path(), system.guardian().path().with_child("probe"));
  assert!(handle.has_started());
  assert!(log.entries().contains(&String::from("guardian:pre_start")));
  system.terminate();
}

struct Idle;

impl Actor for Idle {
  fn receive(&mut self, _context: &mut ActorContext<'_>, _message: Message) -> Result<(), ActorError> {
    Ok(())
  }
}

fn guardian_on_mailbox(mailbox: &str) -> thread::Result<ActorSystem> {
  let props = Props::new(|| Idle).with_mailbox(mailbox);
  panic::catch_unwind(panic::AssertUnwindSafe(move || {
    ActorSystem::with_guardian("GuardianMailbox", Arc::new(ChannelBoundary::new()), ActorSystemSetup::empty(), props)
  }))
}

// `LocalActorRefProvider.guardian` looks the guardian's mailbox up with
// `mailboxes.lookup(props.mailbox)` (`ActorRefProvider.scala:578-585`), which
// throws `ConfigurationException("Mailbox Type [...] not configured")` for a
// mailbox that is not configured (`Mailboxes.scala:228`), so the system is not
// created. A `bounded-capacity:` name without a positive capacity also fails
// the creation in Pekko (the queue refuses a capacity of 0); the port reports
// it as a mailbox that is not configured, as it does for any actor (#1679).
#[test]
fn a_guardian_on_a_mailbox_that_is_not_configured_is_refused() {
  for mailbox in ["no-such-mailbox", "bounded-capacity:0"] {
    let payload = guardian_on_mailbox(mailbox).err().unwrap_or_else(|| panic!("[{mailbox}] was accepted"));
    let message = payload.downcast_ref::<String>().cloned().unwrap_or_default();
    assert_eq!(message, format!("Mailbox Type [{mailbox}] not configured"));
  }
}

#[test]
fn a_guardian_on_a_configured_mailbox_is_created() {
  for mailbox in ["bounded-capacity:5", "pekko.actor.mailbox.bounded-queue-based"] {
    let system = guardian_on_mailbox(mailbox).unwrap_or_else(|_| panic!("[{mailbox}] was refused"));
    let _terminated = system.terminate();
  }
}

// The guardian is built directly, never as a router
// (`ActorRefProvider.scala:565-591`), so props that name a router from the
// configuration still make a guardian.
#[test]
fn a_guardian_on_router_props_is_created() {
  let props = Props::new(|| Idle).with_from_config(FromConfig::default());
  let system = ActorSystem::with_guardian(
    "GuardianRouterProps",
    Arc::new(ChannelBoundary::new()),
    ActorSystemSetup::empty(),
    props,
  );
  let _terminated = system.terminate();
}

/// A start that fails ends the system (`ActorSystem.scala:1107-1111`), and with
/// it the guardian it was given. Pekko starts that one before the loggers and
/// the extensions (`ActorRefProvider.scala:620-627`), so it runs and stops like
/// any other actor.
#[test]
fn a_start_that_fails_ends_the_system_and_its_guardian() {
  let log = Log::default();
  let guardian = log.clone();
  let mut end = None;
  let started = ActorSystem::try_with_guardian_init(
    "FailedStart",
    Arc::new(ChannelBoundary::new()),
    ActorSystemSetup::empty(),
    Props::new(move || Guardian { log: guardian.clone() }),
    |system| {
      end = Some(system.when_terminated());
      Err(ExtensionError::new("RuntimeException", "the extension fails"))
    },
  );

  assert!(started.is_err());
  let end = end.expect("the start reached the extensions");
  assert!(end.is_completed(), "the system has ended");
  assert_eq!(log.entries(), ["guardian:pre_start", "child:pre_start", "child:post_stop", "guardian:post_stop"]);
}

struct PreparationExt;

impl Extension for PreparationExt {}

struct PreparationExtId;

impl ExtensionId for PreparationExtId {
  type Ext = PreparationExt;

  fn create_extension(&self, _system: &mut ActorSystem) -> Result<PreparationExt, ExtensionError> {
    Ok(PreparationExt)
  }
}

struct RecordingGuardian {
  log: Log,
}

impl Actor for RecordingGuardian {
  fn pre_start(&mut self, _context: &mut ActorContext<'_>) -> Result<(), ActorError> {
    self.log.push("guardian:pre_start");
    Ok(())
  }

  fn receive(&mut self, _context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if let Some(word) = message.downcast_ref::<&'static str>() {
      self.log.push(*word);
    }
    Ok(())
  }
}

#[test]
fn a_caller_driven_guardian_stays_deferred_when_messaged_during_preparation() {
  let log = Log::default();
  let guardian_log = log.clone();
  let setup = ActorSystemSetup::empty().with_setup(ExtensionPreparation::new::<PreparationExtId>(|system| {
    let guardian = system.resolve_actor_ref(&system.dead_letters().path().parent().with_child("user"));
    guardian.tell("early", guardian.no_sender());
    Ok(())
  }));
  let mut system = ActorSystem::with_guardian(
    "CallerDrivenDeferredGuardian",
    Arc::new(ChannelBoundary::new()),
    setup,
    Props::new(move || RecordingGuardian { log: guardian_log.clone() }),
  );

  assert!(
    log.entries().is_empty(),
    "caller-driven guardian must not run during construction even when messaged in preparation"
  );

  system.run_until_idle();
  assert_eq!(log.entries(), ["guardian:pre_start", "early"]);
  drop(system.terminate());
}
