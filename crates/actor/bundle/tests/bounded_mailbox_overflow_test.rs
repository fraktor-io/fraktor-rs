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

// Regression tests for #246: bounded mailbox overflow on tell routes to
// DeadLetters immediately (pushTimeOut = 0, matching Pekko v2.0.0
// `bounded-capacity:N` in `dispatch/Mailboxes.scala:221-225` and
// `dispatch/Mailbox.scala:581-595`).
//
// Each test lets the guardian start the top-level actor first: until then
// Pekko's `UnstartedCell` keeps what is sent without bound
// (RepointableActorRef.scala L265-289), and the bounded queue exists only
// from the guardian's turn on.

use std::sync::{Arc, Mutex};

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_adaptor_std::UnwindCatcher;
use fraktor_actor_kernel::kernel::actor::actor_ref::ActorRef;
use fraktor_actor_kernel::kernel::actor::actor_system::ActorSystem;
use fraktor_actor_kernel::kernel::actor::dispatch_settings::{DispatchSettings, MailboxDefinition, PushTimeout};
use fraktor_actor_kernel::kernel::actor::setup::ActorSystemSetup;
use fraktor_actor_kernel::kernel::actor::supervision::SupervisorStrategy;
use fraktor_actor_kernel::kernel::actor::{
  dead_letter::{DeadLetter, DeadLetterSuppression, SuppressedDeadLetter},
  Actor, ActorContext, Props,
};
use fraktor_actor_kernel::kernel::event::EventClass;
use fraktor_actor_kernel::kernel::message::Message;

use fraktor_actor_kernel::kernel::actor::supervision::ActorError;
#[derive(Clone, Debug, PartialEq, Eq)]
struct Seen {
  kind: &'static str,
  payload: Option<&'static str>,
  sender: ActorRef,
  recipient: ActorRef,
}

fn snapshot<T: Clone>(log: &Mutex<Vec<T>>) -> Vec<T> {
  log.lock().unwrap_or_else(|poisoned| poisoned.into_inner()).clone()
}

struct Quiet(&'static str);

impl DeadLetterSuppression for Quiet {}

struct RecordingActor {
  received: Arc<Mutex<Vec<&'static str>>>,
}

impl Actor for RecordingActor {
  fn receive(&mut self, _context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if let Some(text) = message.downcast_ref::<&'static str>() {
      self.received.lock().unwrap().push(*text);
    };
    Ok(())
  }
}

fn system_with_settings(settings: DispatchSettings) -> ActorSystem {
  let setup = ActorSystemSetup::empty().with_setup(settings);
  ActorSystem::with_setup_and_failure_catcher(
    "BoundedMailboxOverflowTest",
    Arc::new(ChannelBoundary::new()),
    setup,
    Arc::new(UnwindCatcher),
  )
}

fn subscribe_dead_letters(system: &mut ActorSystem) -> Arc<Mutex<Vec<Seen>>> {
  let log: Arc<Mutex<Vec<Seen>>> = Arc::new(Mutex::new(Vec::new()));
  let sink = Arc::clone(&log);
  let collector = system.function_ref("dead-letter-collector", move |_: Option<&ActorRef>, message: Message| {
    let seen = if let Some(letter) = message.downcast_ref::<DeadLetter>() {
      let inner = letter.message().downcast_ref::<DeadLetter>();
      let kind = if inner.is_some() { "DeadLetterOfDeadLetter" } else { "DeadLetter" };
      let refused = inner.map_or(letter.message(), DeadLetter::message);
      let payload =
        refused.downcast_ref::<&'static str>().copied().or_else(|| refused.downcast_ref::<Quiet>().map(|q| q.0));
      Seen { kind, payload, sender: letter.sender().clone(), recipient: letter.recipient().clone() }
    } else if let Some(letter) = message.downcast_ref::<SuppressedDeadLetter>() {
      let payload = letter
        .message()
        .downcast_ref::<&'static str>()
        .copied()
        .or_else(|| letter.message().downcast_ref::<Quiet>().map(|q| q.0));
      Seen {
        kind: "SuppressedDeadLetter",
        payload,
        sender: letter.sender().clone(),
        recipient: letter.recipient().clone(),
      }
    } else {
      return;
    };
    sink.lock().unwrap_or_else(|poisoned| poisoned.into_inner()).push(seen);
  });
  system.event_stream().subscribe(Some(collector.clone()), EventClass::of::<DeadLetter>());
  system.event_stream().subscribe(Some(collector), EventClass::of::<SuppressedDeadLetter>());
  log
}

fn recording_props(received: &Arc<Mutex<Vec<&'static str>>>) -> Props {
  let sink = Arc::clone(received);
  Props::new(move || RecordingActor { received: Arc::clone(&sink) })
}

// R1: bounded mailbox configured via dispatcher routes overflow tells to
// DeadLetters immediately before tell returns, in send order.
#[test]
fn bounded_mailbox_via_dispatcher_routes_overflow_tell_to_dead_letters() {
  let mut settings = DispatchSettings::new();
  settings.define_dispatcher("bounded-d", MailboxDefinition::bounded(2, 0).with_push_timeout(PushTimeout::ZERO));
  let mut system = system_with_settings(settings);
  let dead_letters = subscribe_dead_letters(&mut system);
  let received = Arc::new(Mutex::new(Vec::new()));
  let target = system.actor_of(recording_props(&received).with_dispatcher("bounded-d"));
  system.run_until_idle();
  let sender = system.function_ref("sender", |_: Option<&ActorRef>, _: Message| {});

  target.tell("m1", sender.clone());
  target.tell("m2", sender.clone());
  assert!(snapshot(&dead_letters).is_empty(), "messages within capacity are accepted");

  let expected = |payload: &'static str| Seen {
    kind: "DeadLetter",
    payload: Some(payload),
    sender: sender.clone(),
    recipient: target.clone(),
  };

  target.tell("m3", sender.clone());
  assert_eq!(snapshot(&dead_letters), [expected("m3")], "3rd tell overflows immediately");

  target.tell("m4", sender.clone());
  assert_eq!(snapshot(&dead_letters), [expected("m3"), expected("m4")], "4th tell overflows in send order");

  system.run_until_idle();
  assert_eq!(snapshot(&received), ["m1", "m2"]);
  assert_eq!(snapshot(&dead_letters), [expected("m3"), expected("m4")]);
}

// R2: bounded mailbox configured via Props::with_mailbox and via 2-hop
// dispatcher alias both route overflow tells to DeadLetters.
#[test]
fn bounded_mailbox_via_mailbox_and_dispatcher_alias_routes_overflow() {
  let mut settings = DispatchSettings::new();
  settings.define_dispatcher("bounded-d", MailboxDefinition::bounded(2, 0).with_push_timeout(PushTimeout::ZERO));
  settings.define_mailbox("bounded-m", MailboxDefinition::bounded(2, 0).with_push_timeout(PushTimeout::ZERO));
  settings.alias_dispatcher("alias-1", "bounded-d");
  settings.alias_dispatcher("alias-2", "alias-1");
  let mut system = system_with_settings(settings);
  let dead_letters = subscribe_dead_letters(&mut system);
  let sender = system.function_ref("sender", |_: Option<&ActorRef>, _: Message| {});

  let received_m = Arc::new(Mutex::new(Vec::new()));
  let via_mailbox = system.actor_of(recording_props(&received_m).with_mailbox("bounded-m"));
  system.run_until_idle();
  via_mailbox.tell("a1", sender.clone());
  via_mailbox.tell("a2", sender.clone());
  via_mailbox.tell("a3", sender.clone());

  let received_a = Arc::new(Mutex::new(Vec::new()));
  let via_alias = system.actor_of(recording_props(&received_a).with_dispatcher("alias-2"));
  system.run_until_idle();
  via_alias.tell("b1", sender.clone());
  via_alias.tell("b2", sender.clone());
  via_alias.tell("b3", sender.clone());

  assert_eq!(
    snapshot(&dead_letters),
    [
      Seen { kind: "DeadLetter", payload: Some("a3"), sender: sender.clone(), recipient: via_mailbox },
      Seen { kind: "DeadLetter", payload: Some("b3"), sender, recipient: via_alias },
    ]
  );

  system.run_until_idle();
  assert_eq!(snapshot(&received_m), ["a1", "a2"]);
  assert_eq!(snapshot(&received_a), ["b1", "b2"]);
}

// R3: after an overflow, draining the mailbox restores capacity for later tells.
#[test]
fn bounded_mailbox_recovers_capacity_after_draining() {
  let mut settings = DispatchSettings::new();
  settings.define_dispatcher("bounded-d", MailboxDefinition::bounded(2, 0).with_push_timeout(PushTimeout::ZERO));
  let mut system = system_with_settings(settings);
  let dead_letters = subscribe_dead_letters(&mut system);
  let received = Arc::new(Mutex::new(Vec::new()));
  let target = system.actor_of(recording_props(&received).with_dispatcher("bounded-d"));
  system.run_until_idle();
  let sender = system.function_ref("sender", |_: Option<&ActorRef>, _: Message| {});

  target.tell("m1", sender.clone());
  target.tell("m2", sender.clone());
  target.tell("m3", sender.clone());
  assert_eq!(snapshot(&dead_letters).len(), 1);

  system.run_until_idle();
  assert_eq!(snapshot(&received), ["m1", "m2"]);

  target.tell("m4", sender.clone());
  target.tell("m5", sender.clone());
  target.tell("m6", sender.clone());
  system.run_until_idle();

  assert_eq!(snapshot(&received), ["m1", "m2", "m4", "m5"]);
  assert_eq!(
    snapshot(&dead_letters),
    [
      Seen { kind: "DeadLetter", payload: Some("m3"), sender: sender.clone(), recipient: target.clone() },
      Seen { kind: "DeadLetter", payload: Some("m6"), sender, recipient: target },
    ]
  );
}

// R4: an explicit unbounded mailbox overrides a bounded dispatcher without
// falling back to the dispatcher's mailbox capacity.
#[test]
fn unbounded_mailbox_override_on_bounded_dispatcher_does_not_overflow() {
  let mut settings = DispatchSettings::new();
  settings.define_dispatcher("bounded-d", MailboxDefinition::bounded(2, 0).with_push_timeout(PushTimeout::ZERO));
  settings.define_mailbox("unbounded-m", MailboxDefinition::new(None, None));
  let mut system = system_with_settings(settings);
  let dead_letters = subscribe_dead_letters(&mut system);
  let received = Arc::new(Mutex::new(Vec::new()));
  let target = system.actor_of(recording_props(&received).with_dispatcher("bounded-d").with_mailbox("unbounded-m"));
  let sender = system.function_ref("sender", |_: Option<&ActorRef>, _: Message| {});

  for text in ["m1", "m2", "m3", "m4", "m5"] {
    target.tell(text, sender.clone());
  }
  assert!(snapshot(&dead_letters).is_empty());

  system.run_until_idle();
  assert_eq!(snapshot(&received), ["m1", "m2", "m3", "m4", "m5"]);
  assert!(snapshot(&dead_letters).is_empty());
}

// R5: overflow preserves sender (real actor or dead_letters), converts
// DeadLetterSuppression payloads to SuppressedDeadLetter with recipient =
// dead_letters, and publishes a refused DeadLetter as the message of another
// one: no bounded queue looks at what it refuses (`dispatch/Mailbox.scala:436-450`),
// and the dead letters publish it (`ActorRef.scala:705-714`).
#[test]
fn full_bounded_mailbox_preserves_sender_and_handles_dead_letter_suppression() {
  let mut settings = DispatchSettings::new();
  settings.define_dispatcher("bounded-1", MailboxDefinition::bounded(1, 0).with_push_timeout(PushTimeout::ZERO));
  let mut system = system_with_settings(settings);
  system.register_dead_letter_suppression::<Quiet>();
  let dead_letters_log = subscribe_dead_letters(&mut system);
  let received = Arc::new(Mutex::new(Vec::new()));
  let target = system.actor_of(recording_props(&received).with_dispatcher("bounded-1"));
  system.run_until_idle();
  let sender = system.function_ref("sender", |_: Option<&ActorRef>, _: Message| {});
  let dead_letters_ref = system.dead_letters();

  target.tell("fill", sender.clone());
  assert!(snapshot(&dead_letters_log).is_empty());

  target.tell("from-actor", sender.clone());
  target.tell("from-dead-letters", dead_letters_ref.clone());
  target.tell(Quiet("quiet"), sender.clone());
  target.tell(DeadLetter::new("nested", sender.clone(), target.clone()), sender.clone());

  assert_eq!(
    snapshot(&dead_letters_log),
    [
      Seen { kind: "DeadLetter", payload: Some("from-actor"), sender: sender.clone(), recipient: target.clone() },
      Seen {
        kind: "DeadLetter",
        payload: Some("from-dead-letters"),
        sender: dead_letters_ref.clone(),
        recipient: target.clone(),
      },
      Seen {
        kind: "SuppressedDeadLetter",
        payload: Some("quiet"),
        sender: sender.clone(),
        recipient: dead_letters_ref,
      },
      Seen { kind: "DeadLetterOfDeadLetter", payload: Some("nested"), sender, recipient: target },
    ]
  );

  system.run_until_idle();
  assert_eq!(snapshot(&received), ["fill"]);
}

// R6: a full bounded mailbox still accepts stop (system message) and drains
// the queued user messages to DeadLetters in FIFO order during clean-up.
#[test]
fn full_bounded_mailbox_still_accepts_stop_system_message_and_cleans_up() {
  let mut settings = DispatchSettings::new();
  settings.define_dispatcher("bounded-d", MailboxDefinition::bounded(2, 0).with_push_timeout(PushTimeout::ZERO));
  let mut system = system_with_settings(settings);
  let dead_letters = subscribe_dead_letters(&mut system);
  let received = Arc::new(Mutex::new(Vec::new()));
  // `system.stop` on a top-level actor goes through `/user`'s `StopChild`
  // (`ActorSystem.scala:970-979`), so the queued messages would run before the
  // stop. Spawn the target under a top-level parent so the stop is the direct
  // `Terminate` of an inner actor (`:977`), which is the mailbox rule here.
  let parent = system.actor_of(Props::empty());
  let target = system
    .downgrade()
    .try_spawn_child(
      &parent,
      recording_props(&received).with_dispatcher("bounded-d"),
      Some("bounded-d"),
      SupervisorStrategy::default_strategy(),
    )
    .expect("the bounded target is spawned under the parent");
  system.run_until_idle();
  let sender = system.function_ref("sender", |_: Option<&ActorRef>, _: Message| {});

  target.tell("m1", sender.clone());
  target.tell("m2", sender.clone());
  target.tell("m3", sender.clone());

  system.stop(&target);
  system.run_until_idle();

  assert!(system.is_actor_terminated(&target), "stop system message must be accepted even when mailbox is full");
  assert!(snapshot(&received).is_empty());
  assert_eq!(
    snapshot(&dead_letters),
    [
      Seen { kind: "DeadLetter", payload: Some("m3"), sender: sender.clone(), recipient: target.clone() },
      Seen { kind: "DeadLetter", payload: Some("m1"), sender: sender.clone(), recipient: target.clone() },
      Seen { kind: "DeadLetter", payload: Some("m2"), sender, recipient: target.clone() },
    ]
  );
}

// R7: a mailbox that is still open turns a DeadLetter away like any other
// message, wherever it is full: at the send, when the guardian moves what the
// actor was sent before its start (`RepointableActorRef.scala:242-246`), and
// when a stash comes back (`dispatch/Mailbox.scala:642-650`).
#[test]
fn a_dead_letter_that_an_open_mailbox_has_no_room_for_is_published() {
  let mut settings = DispatchSettings::new();
  settings.define_dispatcher("bounded-2", MailboxDefinition::bounded(2, 2).with_push_timeout(PushTimeout::ZERO));
  let mut system = system_with_settings(settings);
  let dead_letters = subscribe_dead_letters(&mut system);
  let target = system.actor_of(Props::new(|| ReturningStash).with_dispatcher("bounded-2"));
  let sender = system.function_ref("sender", |_: Option<&ActorRef>, _: Message| {});
  let refused = |payload| Seen {
    kind: "DeadLetterOfDeadLetter",
    payload: Some(payload),
    sender: sender.clone(),
    recipient: target.clone(),
  };
  let tell = |payload| target.tell(DeadLetter::new(payload, sender.clone(), target.clone()), sender.clone());

  ["stashed", "stashed too", "moved"].into_iter().for_each(tell);
  assert_eq!(snapshot(&dead_letters), [], "nothing is refused before the start");
  system.run_until_idle();
  assert_eq!(snapshot(&dead_letters), [refused("moved")], "the mailbox takes two");

  target.tell("unstash", sender.clone());
  tell("queued");
  tell("sent");
  assert_eq!(snapshot(&dead_letters), [refused("moved"), refused("sent")]);
  system.run_until_idle();
  assert_eq!(snapshot(&dead_letters), [refused("moved"), refused("sent"), refused("stashed")]);
}

/// Stashes every dead letter, and takes them back when it is told to.
struct ReturningStash;

impl Actor for ReturningStash {
  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if message.is::<DeadLetter>() {
      context.stash()?;
    } else {
      context.unstash_all();
    }
    Ok(())
  }
}

// R8: the mailbox of a stopped actor drops a DeadLetter, whether it was there
// when the actor stopped (`dispatch/Mailbox.scala:422-428`) or comes later
// (`dispatch/Mailboxes.scala:69-72`), also when it was full.
#[test]
fn a_dead_letter_for_a_stopped_actor_is_dropped() {
  let mut settings = DispatchSettings::new();
  settings.define_dispatcher("bounded-2", MailboxDefinition::bounded(2, 0).with_push_timeout(PushTimeout::ZERO));
  let mut system = system_with_settings(settings);
  let dead_letters = subscribe_dead_letters(&mut system);
  let target = system.actor_of(Props::new(|| StopsAtOnce).with_dispatcher("bounded-2"));
  system.run_until_idle();
  let sender = system.function_ref("sender", |_: Option<&ActorRef>, _: Message| {});
  let tell = |payload| target.tell(DeadLetter::new(payload, sender.clone(), target.clone()), sender.clone());

  target.tell("stop", sender.clone());
  tell("left behind");
  system.run_until_idle();
  assert!(system.is_actor_terminated(&target));
  tell("late");
  target.tell("any other", sender.clone());
  system.run_until_idle();

  let other = Seen { kind: "DeadLetter", payload: Some("any other"), sender, recipient: target };
  assert_eq!(snapshot(&dead_letters), [other]);
}

struct StopsAtOnce;

impl Actor for StopsAtOnce {
  fn receive(&mut self, context: &mut ActorContext<'_>, _: Message) -> Result<(), ActorError> {
    let own = context.self_ref();
    context.stop(&own);
    Ok(())
  }
}

mod death_watch_retention {
  use super::*;
  use fraktor_actor_kernel::kernel::actor::{PoisonPill, Terminated};

  enum Command {
    Watch,
    Filler,
    Rewatch { target: ActorRef, unwatch_first: bool },
  }

  struct Target;

  impl Actor for Target {
    fn receive(&mut self, _: &mut ActorContext<'_>, _: Message) -> Result<(), ActorError> {
      Ok(())
    }
  }

  struct Watcher {
    target: ActorRef,
    seen: Arc<Mutex<Vec<&'static str>>>,
  }

  impl Actor for Watcher {
    fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
      match message.downcast_ref::<Command>() {
        | Some(Command::Watch) => {
          context.watch_with(&self.target, "OLD")?;
        },
        | Some(Command::Filler) => self.seen.lock().unwrap().push("FILLER"),
        | Some(Command::Rewatch { target, unwatch_first }) => {
          if *unwatch_first {
            context.unwatch(&self.target);
          }
          context.watch_with(target, "NEW")?;
          self.seen.lock().unwrap().push("REWATCHED");
        },
        | None => {
          let notice = message.downcast_ref::<&'static str>().copied().expect("custom notice");
          self.seen.lock().unwrap().push(notice);
        },
      };
      Ok(())
    }
  }

  fn observe(unwatch_first: bool, reuse_name: bool, expected: &'static str) {
    let mut settings = DispatchSettings::new();
    settings.define_dispatcher("bounded-one", MailboxDefinition::bounded(1, 0).with_push_timeout(PushTimeout::ZERO));
    let mut system = system_with_settings(settings);
    let target = system.actor_of_named(Props::new(|| Target), "target").unwrap();
    let watched = target.clone();
    let seen = Arc::new(Mutex::new(Vec::new()));
    let watcher_log = Arc::clone(&seen);
    let watcher = system.actor_of(
      Props::new(move || Watcher { target: watched.clone(), seen: Arc::clone(&watcher_log) })
        .with_dispatcher("bounded-one"),
    );

    let rejected = Arc::new(Mutex::new(0));
    let rejection_log = Arc::clone(&rejected);
    let watched = target.clone();
    let subscriber = system.function_ref("rejections", move |_: Option<&ActorRef>, message: Message| {
      if message
        .downcast_ref::<SuppressedDeadLetter>()
        .and_then(|letter| letter.message().downcast_ref::<Terminated>())
        .is_some_and(|notice| notice.target() == &watched)
      {
        *rejection_log.lock().unwrap() += 1;
      }
    });
    system.event_stream().subscribe(Some(subscriber), EventClass::of::<SuppressedDeadLetter>());

    system.run_until_idle();
    watcher.tell(Command::Watch, watcher.clone());
    system.run_until_idle();

    // Queue the watchee's stop ahead of the watcher's run.
    target.tell(PoisonPill, system.dead_letters());
    watcher.tell(Command::Filler, watcher.clone());
    system.run_until_idle();
    assert_eq!(*rejected.lock().unwrap(), 1, "initial Terminated must be refused");
    assert_eq!(*seen.lock().unwrap(), ["FILLER"]);

    let next = if reuse_name {
      let next = system.actor_of_named(Props::new(|| Target), "target").unwrap();
      assert_ne!(next, target);
      assert_eq!(next.path().elements(), target.path().elements());
      next
    } else {
      target
    };
    watcher.tell(Command::Rewatch { target: next.clone(), unwatch_first }, watcher.clone());
    system.run_until_idle();
    if reuse_name {
      assert_eq!(*seen.lock().unwrap(), ["FILLER", "REWATCHED"]);
      system.stop(&next);
    }
    system.run_until_idle();
    assert_eq!(snapshot(&seen), ["FILLER", "REWATCHED", expected]);
  }

  #[test]
  fn rewatch_same_stopped_reference() {
    observe(false, false, "OLD");
  }

  #[test]
  fn unwatch_before_rewatch_same_stopped_reference() {
    observe(true, false, "NEW");
  }

  #[test]
  fn watch_new_incarnation_with_the_same_name() {
    observe(false, true, "NEW");
  }
}
