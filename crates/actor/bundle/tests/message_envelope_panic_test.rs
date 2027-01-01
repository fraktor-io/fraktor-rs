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

//! What a panic of an envelope costs while the kernel asks it for a type.
//!
//! Pekko asks with a type test, which cannot throw, so no test of it is
//! ported. The places of the question are Pekko's: the receive timeout is
//! looked at outside the `try` of `ActorCell.invoke` (`ActorCell.scala:568-585`),
//! so an exception there is no failure of the actor. It leaves `Mailbox.run`,
//! whose `finally` schedules the mailbox again (`Mailbox.scala:262-272`), and
//! the system logs it (`ActorSystem.scala:875-880,992-994`). Only an actor with
//! a receive timeout looks (`ReceiveTimeout.scala:88-93`). An actor that stops
//! hands what is left to the dead letters, which ask whether it is suppressed
//! (`Mailbox.scala:354-368`, `ActorRef.scala:705-714`); the stop goes on after
//! an exception there (`FaultHandling.scala:248-273`).

use core::{any::TypeId, time::Duration};
use std::{
  any::Any,
  env,
  panic::{catch_unwind, panic_any, AssertUnwindSafe},
  process::Command,
  sync::{
    atomic::{AtomicUsize, Ordering},
    Arc, Mutex,
  },
  thread,
};

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_kernel::kernel::{
  actor::{
    actor_ref::ActorRef,
    actor_system::{
      configuration::{FatalErrorSettings, LoggingSettings},
      ActorSystem,
    },
    dead_letter::DeadLetter,
    dispatch_settings::{DispatchSettings, MailboxDefinition, MailboxKind},
    logging::{EventSink, LogEvent, LogLevel},
    receive_timeout::ReceiveTimeoutSetting,
    setup::ActorSystemSetup,
    supervision::{ActorError, FailureCause},
    Actor, ActorContext, PoisonPill, Props, Terminated,
  },
  event::EventClass,
  message::{Message, MessageEnvelope},
};

const DISPATCHER: &str = "control-dispatcher";

type Record = Arc<Mutex<Vec<String>>>;

fn note(record: &Record, text: &str) {
  record.lock().expect("no panic holds the record").push(text.to_owned());
}

fn noted(record: &Record) -> Vec<String> {
  record.lock().expect("no panic holds the record").clone()
}

/// Panics when it is asked for the type of its message.
struct Nameless;

impl MessageEnvelope for Nameless {
  type Message = String;

  fn message_type_id(&self) -> TypeId {
    panic!("no message type")
  }
}

/// Names its message, and panics when the receive timeout is looked at.
struct Timeless;

impl MessageEnvelope for Timeless {
  type Message = String;

  fn message_type_id(&self) -> TypeId {
    TypeId::of::<String>()
  }

  fn receive_timeout_type_id(&self) -> TypeId {
    panic!("no receive timeout type")
  }
}

/// Panics both when the receive timeout is looked at and when it is dropped.
struct TimelessDropPanic;

impl MessageEnvelope for TimelessDropPanic {
  type Message = String;

  fn message_type_id(&self) -> TypeId {
    TypeId::of::<String>()
  }

  fn receive_timeout_type_id(&self) -> TypeId {
    panic!("no receive timeout type")
  }
}

impl Drop for TimelessDropPanic {
  fn drop(&mut self) {
    panic!("drop of lost envelope panics")
  }
}

/// Counts its drop, and panics in it.
struct LoudDrop(Arc<AtomicUsize>);

impl Drop for LoudDrop {
  fn drop(&mut self) {
    self.0.fetch_add(1, Ordering::SeqCst);
    panic!("expected panic of a drop");
  }
}

/// Panics with a value whose drop panics when the receive timeout is looked at, and keeps another
/// value for its own drop.
struct LoudTimeless {
  failure: Arc<AtomicUsize>,
  _kept: Option<LoudDrop>,
}

impl MessageEnvelope for LoudTimeless {
  type Message = String;

  fn message_type_id(&self) -> TypeId {
    TypeId::of::<String>()
  }

  fn receive_timeout_type_id(&self) -> TypeId {
    panic_any(LoudDrop(Arc::clone(&self.failure)))
  }
}

/// Records its starts and what it handles, and stashes an envelope.
struct Recorder {
  record: Record,
  timeout: ReceiveTimeoutSetting,
}

impl Actor for Recorder {
  fn pre_start(&mut self, context: &mut ActorContext<'_>) -> Result<(), ActorError> {
    note(&self.record, "started");
    if self.timeout != ReceiveTimeoutSetting::Undefined {
      context.set_receive_timeout(self.timeout);
    }
    Ok(())
  }

  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if message.is::<Nameless>() {
      note(&self.record, "stashed");
      context.stash()?;
    } else {
      note(&self.record, message.downcast_ref::<&'static str>().copied().unwrap_or("envelope"));
    }
    Ok(())
  }
}

/// Watches `watched` and records what it handles.
struct Watcher {
  watched: ActorRef,
  recorder: Record,
}

impl Actor for Watcher {
  fn pre_start(&mut self, context: &mut ActorContext<'_>) -> Result<(), ActorError> {
    context.watch(&self.watched)?;
    Ok(())
  }

  fn receive(&mut self, _context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    match message.downcast_ref::<Terminated>() {
      | Some(terminated) => note(&self.recorder, &format!("{} stopped", terminated.target().path().name())),
      | None => note(&self.recorder, message.downcast_ref::<&'static str>().copied().unwrap_or("envelope")),
    }
    Ok(())
  }
}

#[derive(Default)]
struct Errors {
  errors: Record,
  debugs: Record,
}

impl EventSink for Errors {
  fn publish(&self, event: &dyn LogEvent) {
    if event.level() == LogLevel::Error {
      let text = event.message().unwrap_or("no text");
      let cause = event.cause_message().unwrap_or("no cause");
      note(&self.errors, &format!("{}: {text}: {cause}", event.log_source()));
    } else if event.level() == LogLevel::Debug {
      let text = event.message().unwrap_or("no text");
      note(&self.debugs, &format!("{}: {text}", event.log_source()));
    }
  }

  fn as_any(&self) -> &(dyn Any + Send + Sync) {
    self
  }
}

/// Sends an envelope between two messages to an actor with `timeout`, and
/// returns what the actor did and the errors that were logged.
fn receive_between(timeout: ReceiveTimeoutSetting) -> (Vec<String>, Vec<String>) {
  receive_between_at(LogLevel::Error, timeout)
}

/// Does that in a system whose log has `level`.
fn receive_between_at(level: LogLevel, timeout: ReceiveTimeoutSetting) -> (Vec<String>, Vec<String>) {
  receive_around(level, timeout, Message::from_envelope(Timeless))
}

/// Does that with `envelope` between the two messages.
fn receive_around(level: LogLevel, timeout: ReceiveTimeoutSetting, envelope: Message) -> (Vec<String>, Vec<String>) {
  // A panic that ends the system shows in this process instead of ending it.
  let setup = ActorSystemSetup::empty()
    .with_setup(FatalErrorSettings::new(false))
    .with_setup(LoggingSettings::defaults().with_log_level(level));
  let mut system = ActorSystem::with_setup("EnvelopePanicTest", Arc::new(ChannelBoundary::new()), setup);
  let errors = Arc::new(Errors::default());
  system.set_event_sink(Arc::clone(&errors) as Arc<dyn EventSink>);
  let record = Record::default();
  let recorder = Arc::clone(&record);
  let actor = system.actor_of(Props::new(move || Recorder { record: Arc::clone(&recorder), timeout }));
  actor.tell("before", actor.no_sender());
  actor.tell(envelope, actor.no_sender());
  actor.tell("after", actor.no_sender());
  system.run_until_idle();
  assert!(!system.is_terminated(), "the system goes on");
  (noted(&record), noted(&errors.errors))
}

/// The error the system logs for a panic with `text` on this thread.
fn uncaught(text: &str) -> String {
  let thread_name = thread::current().name().unwrap_or_default().to_owned();
  format!(
    "org.apache.pekko.actor.ActorSystemImpl(EnvelopePanicTest): Uncaught error from thread [{thread_name}]: {text}"
  )
}

#[test]
fn an_envelope_that_panics_for_the_receive_timeout_is_lost_and_its_actor_goes_on() {
  let (record, errors) = receive_between(ReceiveTimeoutSetting::Finite(Duration::from_secs(3600)));
  assert_eq!(record, ["started", "before", "after"]);
  assert_eq!(errors, [uncaught("no receive timeout type")]);
}

/// The uncaught exception handler calls `log.error` of the system, which asks for the level
/// (`ActorSystem.scala:875-880`, `event/Logging.scala:2036`).
#[test]
fn an_uncaught_error_is_not_logged_at_the_level_off() {
  let timeout = ReceiveTimeoutSetting::Finite(Duration::from_secs(3600));
  let (record, errors) = receive_between_at(LogLevel::Off, timeout);
  assert_eq!(record, ["started", "before", "after"]);
  assert_eq!(errors, Vec::<String>::new());
}

const IN_CHILD: &str = "FRAKTOR_MESSAGE_ENVELOPE_PANIC_CHILD";

/// Runs `body` in a child process of this binary, which must come to its end by itself: two panics
/// at once end the process.
fn in_a_child_process(name: &str, body: impl FnOnce()) {
  if env::var_os(IN_CHILD).is_some() {
    return body();
  }
  let (_, module) = module_path!().split_once("::").expect("a module of the test binary");
  let path = format!("{module}::{name}");
  let output = Command::new(env::current_exe().expect("the path of this test binary"))
    .args(["--exact", &path, "--nocapture"])
    .env(IN_CHILD, "1")
    .output()
    .expect("the test binary runs again");
  let (stdout, stderr) = (String::from_utf8_lossy(&output.stdout), String::from_utf8_lossy(&output.stderr));
  assert!(output.status.success(), "{name} ended with {}:\n{stdout}\n{stderr}", output.status);
  assert!(stdout.contains("1 passed"), "the child ran no test:\n{stdout}\n{stderr}");
}

/// Sends an envelope that panics with a loud value, and keeps another one when `keeps` says so.
/// Each value goes once, its panic stays inside, and the actor goes on, whether the log of the
/// system takes the failure or its level hides it.
fn assert_loud_values_stay_inside(level: LogLevel, keeps: bool) {
  let (failure, kept) = (Arc::new(AtomicUsize::new(0)), Arc::new(AtomicUsize::new(0)));
  let envelope = LoudTimeless { failure: Arc::clone(&failure), _kept: keeps.then(|| LoudDrop(Arc::clone(&kept))) };
  let timeout = ReceiveTimeoutSetting::Finite(Duration::from_secs(3600));
  let (record, errors) = receive_around(level, timeout, Message::from_envelope(envelope));
  assert_eq!(record, ["started", "before", "after"], "{level:?}");
  assert_eq!(errors.len(), usize::from(level == LogLevel::Error), "{level:?}: {errors:?}");
  let dropped = (failure.load(Ordering::SeqCst), kept.load(Ordering::SeqCst));
  assert_eq!(dropped, (1, usize::from(keeps)), "{level:?}");
}

#[test]
fn a_failure_that_the_level_off_hides_stays_inside_as_it_is_dropped() {
  for level in [LogLevel::Error, LogLevel::Off] {
    assert_loud_values_stay_inside(level, false);
  }
}

#[test]
fn a_lost_envelope_and_its_hidden_failure_may_both_panic_as_they_are_dropped() {
  in_a_child_process("a_lost_envelope_and_its_hidden_failure_may_both_panic_as_they_are_dropped", || {
    for level in [LogLevel::Error, LogLevel::Off] {
      assert_loud_values_stay_inside(level, true);
    }
  });
}

#[test]
fn a_lost_envelope_whose_drop_also_panics_does_not_end_the_system() {
  let setup = ActorSystemSetup::empty().with_setup(FatalErrorSettings::new(false));
  let mut system = ActorSystem::with_setup("EnvelopePanicTest", Arc::new(ChannelBoundary::new()), setup);
  let errors = Arc::new(Errors::default());
  system.set_event_sink(Arc::clone(&errors) as Arc<dyn EventSink>);
  let record = Record::default();
  let recorder = Arc::clone(&record);
  let timeout = ReceiveTimeoutSetting::Finite(Duration::from_secs(3600));
  let actor = system.actor_of(Props::new(move || Recorder { record: Arc::clone(&recorder), timeout }));
  actor.tell("before", actor.no_sender());
  actor.tell(Message::from_envelope(TimelessDropPanic), actor.no_sender());
  actor.tell("after", actor.no_sender());
  let unwound = catch_unwind(AssertUnwindSafe(|| system.run_until_idle())).is_err();
  assert!(!unwound, "the drop panic of the lost envelope left the run of the system");
  assert!(!system.is_terminated(), "the system goes on");
  assert_eq!(noted(&record), ["started", "before", "after"]);
  assert_eq!(noted(&errors.errors), [uncaught("no receive timeout type")]);
}

#[test]
fn an_actor_without_a_receive_timeout_does_not_ask_an_envelope_for_it() {
  let (record, errors) = receive_between(ReceiveTimeoutSetting::Undefined);
  assert_eq!(record, ["started", "before", "envelope", "after"]);
  assert_eq!(errors, Vec::<String>::new());
}

#[test]
fn a_control_aware_mailbox_takes_messages_after_an_envelope_panicked_in_it() {
  for kind in [MailboxKind::UnboundedControlAware, MailboxKind::BoundedControlAware] {
    let name = format!("{kind:?}");
    let mut settings = DispatchSettings::new();
    settings.define_dispatcher(DISPATCHER, MailboxDefinition::default()).set_dispatcher_mailbox_kind(DISPATCHER, kind);
    let setup = ActorSystemSetup::empty().with_setup(settings);
    let mut system = ActorSystem::with_setup("EnvelopePanicTest", Arc::new(ChannelBoundary::new()), setup);
    let record = Record::default();
    let recorder = Arc::clone(&record);
    let props =
      Props::new(move || Recorder { record: Arc::clone(&recorder), timeout: ReceiveTimeoutSetting::Undefined });
    let actor = system.actor_of(props.with_dispatcher(DISPATCHER));
    system.run_until_idle();
    actor.tell("before", actor.no_sender());
    actor.tell(Message::from_envelope(Nameless), actor.no_sender());
    actor.tell("after", actor.no_sender());
    system.run_until_idle();
    assert_eq!(noted(&record), ["started", "before", "after"], "{name}");
  }
}

/// Records the dead letters that carry a text.
struct Letters(Record);

impl Actor for Letters {
  fn receive(&mut self, _context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    let letter = message.downcast_ref::<DeadLetter>().expect("a dead letter");
    note(&self.0, letter.message().downcast_ref::<&'static str>().copied().unwrap_or("envelope"));
    Ok(())
  }
}

// The kernel asks an envelope for its type first when a stopping actor leaves
// it to the dead letters.
#[test]
fn an_envelope_that_panics_in_the_backlog_of_a_stopping_actor_does_not_end_the_system() {
  for (name, stashed) in [("mailbox", false), ("stash", true)] {
    let setup = ActorSystemSetup::empty().with_setup(FatalErrorSettings::new(false));
    let mut system = ActorSystem::with_setup("EnvelopePanicTest", Arc::new(ChannelBoundary::new()), setup);
    let errors = Arc::new(Errors::default());
    system.set_event_sink(Arc::clone(&errors) as Arc<dyn EventSink>);
    let (record, letters) = (Record::default(), Record::default());
    let listener = {
      let letters = Arc::clone(&letters);
      system.actor_of(Props::new(move || Letters(Arc::clone(&letters))))
    };
    assert!(system.event_stream().subscribe(Some(listener), EventClass::of::<DeadLetter>()));
    let recorder = |timeout| {
      let record = Arc::clone(&record);
      Props::new(move || Recorder { record: Arc::clone(&record), timeout })
    };
    let stopping = system.actor_of_named(recorder(ReceiveTimeoutSetting::Undefined), "stopping").expect("a free name");
    let watcher = system.actor_of(Props::new({
      let (record, watched) = (Arc::clone(&record), stopping.clone());
      move || Watcher { watched: watched.clone(), recorder: record.clone() }
    }));
    system.run_until_idle();

    if stashed {
      stopping.tell(Message::from_envelope(Nameless), stopping.no_sender());
      stopping.tell(PoisonPill, stopping.no_sender());
    } else {
      stopping.tell(PoisonPill, stopping.no_sender());
      stopping.tell(Message::from_envelope(Nameless), stopping.no_sender());
    }
    stopping.tell("left", stopping.no_sender());
    watcher.tell("after", watcher.no_sender());
    let unwound = catch_unwind(AssertUnwindSafe(|| system.run_until_idle())).is_err();

    assert!(!unwound, "{name}: the panic left the run of the system");
    assert!(!system.is_terminated(), "{name}: the system goes on");
    let mut record = noted(&record);
    record.retain(|text| text != "started" && text != "stashed");
    record.sort();
    assert_eq!(record, ["after", "stopping stopped"], "{name}");
    assert_eq!(
      noted(&letters),
      Vec::<String>::new(),
      "{name}: panic ends cleanUp loop so messages behind it do not reach dead letters"
    );
    assert_eq!(noted(&errors.errors), Vec::<String>::new(), "{name}: no Uncaught error is logged");
    let debugs = noted(&errors.debugs);
    assert!(
      debugs.iter().any(|entry| entry.contains(
        "dropping Failed(&str: no message type) from unknown child Actor[fraktor://EnvelopePanicTest/user/stopping#"
      )),
      "{name}: parent must drop Failed from unknown child at debug level, got: {debugs:?}"
    );
  }
}

// `Mailbox.scala:262-293`: an exception ends the run of the mailbox, which is
// scheduled again behind the others.
#[test]
fn the_run_of_a_mailbox_ends_at_an_envelope_that_panics() {
  let order = |message: fn() -> Message| {
    let mut system = ActorSystem::new("EnvelopePanicTest", Arc::new(ChannelBoundary::new()));
    let record = Record::default();
    let spawn = |system: &mut ActorSystem| {
      let record = Arc::clone(&record);
      let timeout = ReceiveTimeoutSetting::Finite(Duration::from_secs(3600));
      system.actor_of(Props::new(move || Recorder { record: Arc::clone(&record), timeout }))
    };
    let (first, second) = (spawn(&mut system), spawn(&mut system));
    system.run_until_idle();
    first.tell(message(), first.no_sender());
    first.tell("first", first.no_sender());
    second.tell("second", second.no_sender());
    system.run_until_idle();
    noted(&record).split_off(2)
  };
  assert_eq!(order(|| Message::new("handled")), ["handled", "first", "second"], "one run takes both messages");
  assert_eq!(order(|| Message::from_envelope(Timeless)), ["second", "first"]);
}

// #2619: Pekko's `UnrestrictedStash.preRestart` runs `unstashAll()` inside
// `faultRecreate`'s `try` (`actor/Stash.scala:88-91`,
// `actor/dungeon/FaultHandling.scala:102-111`). A panicking envelope that
// overflows to dead letters while a restart returns the stash is logged as an
// Error for the actor and the restart continues without ending the system.
#[test]
fn an_envelope_that_panics_while_restart_returns_stash_restarts_without_ending_system() {
  struct StashRestartActor {
    record: Record,
  }

  impl Actor for StashRestartActor {
    fn pre_start(&mut self, _context: &mut ActorContext<'_>) -> Result<(), ActorError> {
      note(&self.record, "pre_start");
      Ok(())
    }

    fn post_restart(&mut self, _context: &mut ActorContext<'_>, _reason: &FailureCause) -> Result<(), ActorError> {
      note(&self.record, "post_restart");
      Ok(())
    }

    fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
      if message.is::<Nameless>() {
        note(&self.record, "stashed");
        context.stash()?;
      } else if message.downcast_ref::<&'static str>() == Some(&"fail") {
        // Fill the 1-slot bounded mailbox so returning the stash overflows
        // `Nameless` to dead letters during `fault_recreate`.
        context.self_ref().tell("fill", context.self_ref().no_sender());
        panic!("boom");
      } else {
        note(&self.record, message.downcast_ref::<&'static str>().copied().unwrap_or("envelope"));
      }
      Ok(())
    }
  }

  let mut settings = DispatchSettings::new();
  settings.define_dispatcher("bounded-1", MailboxDefinition::bounded(1, 10));
  let setup = ActorSystemSetup::empty().with_setup(FatalErrorSettings::new(false)).with_setup(settings);
  let mut system = ActorSystem::with_setup("EnvelopePanicTest", Arc::new(ChannelBoundary::new()), setup);
  let errors = Arc::new(Errors::default());
  system.set_event_sink(Arc::clone(&errors) as Arc<dyn EventSink>);
  let record = Record::default();
  let actor = system
    .actor_of_named(
      Props::new({
        let record = Arc::clone(&record);
        move || StashRestartActor { record: Arc::clone(&record) }
      })
      .with_dispatcher("bounded-1"),
      "restarting",
    )
    .expect("free name");
  system.run_until_idle();

  actor.tell(Message::from_envelope(Nameless), actor.no_sender());
  system.run_until_idle();
  actor.tell("fail", actor.no_sender());
  let unwound = catch_unwind(AssertUnwindSafe(|| system.run_until_idle())).is_err();

  assert!(!unwound, "unstash panic during restart must not unwind out of system run");
  assert!(!system.is_terminated(), "actor system must stay alive after restart unstash panic");
  actor.tell("after", actor.no_sender());
  system.run_until_idle();

  assert_eq!(noted(&record), ["pre_start", "stashed", "post_restart", "fill", "after"]);
  let logged = noted(&errors.errors);
  assert!(
    logged.iter().any(|entry| entry.contains("fraktor://EnvelopePanicTest/user/restarting")
      && entry.contains("no message type")
      && entry.contains("exception in preRestart")),
    "expected PreRestartException Error event for actor, got: {logged:?}"
  );
  assert!(
    !logged.iter().any(|entry| entry.contains("Uncaught error from thread")),
    "must not log Uncaught error from thread: {logged:?}"
  );
}
