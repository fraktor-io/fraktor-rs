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

//! What a watcher and a watched actor do when a remote node is gone.

use std::{
  sync::{atomic::AtomicUsize as Count, Barrier},
  thread,
};

use super::pooled_ticket_test::executor_with;
use super::remote_watch_test::{decoded, recording_watcher, spawn_recorder, watch_from_outside, Order};
use super::*;
use crate::kernel::actor::{actor_ref::ActorRefKind, death_watch::AddressTerminated};
use crate::kernel::tests::SectionLocks;

pub(super) const ON_NODE: &str = "pekko://peer@10.0.0.2:2552/user/worker#77";
const ALSO_ON_NODE: &str = "pekko://peer@10.0.0.2:2552/user/other#1";
const ELSEWHERE: &str = "pekko://peer@10.0.0.3:2552/user/worker#77";

/// The target and the flags of a `Terminated`.
type Notice = (ActorRef, bool, bool);

fn node() -> Address {
  decoded(ON_NODE).path().root().address().clone()
}

/// The remote node at the address of [`ON_NODE`] is declared dead.
fn node_ends(executor: &Executor) {
  executor.publish_address_terminated(node());
  executor.run_until_idle();
}

fn watch(executor: &Executor, watcher: &ActorRef, target: &ActorRef) {
  executor.watch(watcher, target);
  executor.run_until_idle();
}

fn is_subscribed(executor: &Executor, actor: &ActorRef) -> bool {
  executor.address_terminated_topic.is_subscribed(actor)
}

#[test]
fn an_actor_gets_one_terminated_for_a_remote_actor_on_a_dead_node() {
  let executor = death_watch_executor();
  let (watcher, notices) = spawn_recorder(&executor);
  watch(&executor, &watcher, &decoded(ON_NODE));

  node_ends(&executor);
  assert_eq!(*notices.lock().unwrap(), [(decoded(ON_NODE), false, true)]);
  assert!(!is_subscribed(&executor, &watcher));

  node_ends(&executor);
  assert_eq!(notices.lock().unwrap().len(), 1, "the watch has ended");
}

#[test]
fn watch_with_delivers_its_own_message_for_a_dead_node() {
  struct Heard(Arc<Mutex<Vec<&'static str>>>);
  impl Actor for Heard {
    fn receive(&mut self, _: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
      self.0.lock().unwrap().push(message.downcast_ref::<&'static str>().expect("no Terminated arrives"));
      Ok(())
    }
  }
  let executor = death_watch_executor();
  let heard = Arc::<Mutex<Vec<_>>>::default();
  let inbox = heard.clone();
  let watcher = executor.try_spawn_user(Props::new(move || Heard(inbox.clone())), None).unwrap();
  executor.run_until_idle();
  executor.in_context_of(&watcher, |context| drop(context.watch_with(&decoded(ON_NODE), "gone").unwrap()));

  node_ends(&executor);

  assert_eq!(*heard.lock().unwrap(), ["gone"]);
}

#[test]
fn only_watches_on_the_dead_node_end() {
  let executor = death_watch_executor();
  let (watcher, notices) = spawn_recorder(&executor);
  for path in [ON_NODE, ALSO_ON_NODE, ELSEWHERE] {
    watch(&executor, &watcher, &decoded(path));
  }

  node_ends(&executor);

  let mut ended: Vec<_> = notices.lock().unwrap().iter().map(|(target, ..)| target.path().to_string()).collect();
  ended.sort_unstable();
  assert_eq!(ended, [decoded(ALSO_ON_NODE).path().to_string(), decoded(ON_NODE).path().to_string()]);
  assert!(executor.is_watching(&watcher, &decoded(ELSEWHERE)));
  assert!(is_subscribed(&executor, &watcher), "the other node is still watched");

  watcher.send_death_watch_notification(&decoded(ELSEWHERE), true, false);
  executor.run_until_idle();
  assert_eq!(notices.lock().unwrap().last(), Some(&(decoded(ELSEWHERE), true, false)));
}

/// Remote deployment does not exist yet (#455), so the test puts the remote child in itself.
#[test]
fn the_name_of_a_child_on_a_dead_node_becomes_free() {
  let executor = death_watch_executor();
  let (parent, notices) = spawn_recorder(&executor);
  let child = decoded(ON_NODE);
  let record = ChildRecord { child: child.clone(), history: RestartHistory::new(), spawn_strategy: None };
  let hub = parent.children_hub().expect("an actor has children");
  hub.insert_direct(record, &SupervisorStrategy::default_strategy());
  watch(&executor, &parent, &child);
  let spawn = |context: &mut ActorContext<'_>| context.actor_of(Props::empty(), "worker").is_ok();
  executor.in_context_of(&parent, |context| assert!(!spawn(context), "the child has its name"));

  node_ends(&executor);

  assert_eq!(*notices.lock().unwrap(), [(child, true, true)]);
  executor.in_context_of(&parent, |context| assert!(spawn(context), "the name is free"));
}

#[test]
fn a_watched_actor_forgets_its_watchers_on_a_dead_node() {
  let executor = death_watch_executor();
  let watchee = executor.try_spawn_user(Props::empty(), None).unwrap();
  let order = Order::default();
  for (path, kind, name) in [
    (ON_NODE, ActorRefKind::Remote, "dead"),
    (ELSEWHERE, ActorRefKind::Remote, "elsewhere"),
    ("pekko://DeathWatch/user/local", ActorRefKind::Child, "local"),
  ] {
    watch_from_outside(&executor, &watchee, &recording_watcher(&executor, path, kind, name, &order));
  }
  executor.run_until_idle();
  assert!(is_subscribed(&executor, &watchee));

  node_ends(&executor);
  assert!(order.lock().unwrap().is_empty(), "a dead node is told nothing");
  executor.stop(&watchee);
  executor.run_until_idle();

  assert_eq!(*order.lock().unwrap(), ["elsewhere", "local"]);
}

#[test]
fn unwatch_before_the_message_is_handled_leaves_no_terminated() {
  let executor = death_watch_executor();
  let (watcher, notices) = spawn_recorder(&executor);
  let target = decoded(ON_NODE);
  watch(&executor, &watcher, &target);

  executor.publish_address_terminated(node());
  executor.unwatch(&watcher, &target);
  executor.run_until_idle();
  assert!(notices.lock().unwrap().is_empty(), "the Unwatch is handled first");

  // The other order: the watch is a queued notice already when it is taken back.
  watch(&executor, &watcher, &target);
  let mailbox = executor.mailbox_of(&watcher).unwrap();
  mailbox.with_cell_mut(|cell| {
    let message = Message::new(AddressTerminated::new(node()));
    executor.cell_address_terminated(cell, &message);
  });
  executor.unwatch_directly(&watcher, &target);
  executor.run_until_idle();
  assert!(notices.lock().unwrap().is_empty(), "the notice is taken back");
}

#[test]
fn a_dead_node_and_the_end_of_the_actor_give_one_terminated() {
  for actor_first in [true, false] {
    let executor = death_watch_executor();
    let (watcher, notices) = spawn_recorder(&executor);
    let target = decoded(ON_NODE);
    watch(&executor, &watcher, &target);

    if actor_first {
      watcher.send_death_watch_notification(&target, true, false);
      executor.publish_address_terminated(node());
    } else {
      executor.publish_address_terminated(node());
      watcher.send_death_watch_notification(&target, true, false);
    }
    executor.run_until_idle();

    assert_eq!(notices.lock().unwrap().len(), 1, "actor first: {actor_first}");
  }
}

#[test]
fn an_actor_is_subscribed_while_it_has_a_remote_reference() {
  let executor = death_watch_executor();
  let (actor, _) = spawn_recorder(&executor);
  let local = executor.try_spawn_user(Props::empty(), None).unwrap();
  let remote_watcher = recording_watcher(&executor, ELSEWHERE, ActorRefKind::Remote, "remote", &Order::default());
  let subscribed = |expected: bool, after: &str| {
    executor.run_until_idle();
    assert_eq!(is_subscribed(&executor, &actor), expected, "after {after}");
  };

  executor.watch(&actor, &local);
  subscribed(false, "a local watch");
  executor.watch(&actor, &decoded(ON_NODE));
  subscribed(true, "the first remote watch");
  executor.watch(&actor, &decoded(ALSO_ON_NODE));
  executor.unwatch(&actor, &decoded(ON_NODE));
  subscribed(true, "one of two remote watches ends");
  watch_from_outside(&executor, &actor, &remote_watcher);
  executor.unwatch(&actor, &decoded(ALSO_ON_NODE));
  subscribed(true, "a remote watcher stays");
  let unwatch = SystemMessage::Unwatch { watchee: actor.clone(), watcher: remote_watcher.clone() };
  executor.send_system_message(&actor, unwatch);
  subscribed(false, "the last remote reference has gone");

  executor.watch(&actor, &decoded(ON_NODE));
  watch_from_outside(&executor, &actor, &remote_watcher);
  subscribed(true, "both tables have one");
  executor.stop(&actor);
  subscribed(false, "the stop");
}

#[test]
fn a_subscription_lasts_through_a_failure_and_a_restart() {
  struct Fails(Arc<Mutex<Vec<Notice>>>);
  impl Actor for Fails {
    fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
      if let Some(notice) = message.downcast_ref::<Terminated>() {
        let entry = (notice.target().clone(), notice.existence_confirmed(), notice.address_terminated());
        self.0.lock().unwrap().push(entry);
        return Ok(());
      }
      if message == "watch" {
        context.watch(&decoded(ON_NODE))?;
        return Ok(());
      }
      Err(ActorError::message("fails"))
    }
  }
  let executor = death_watch_executor();
  let notices = Arc::<Mutex<Vec<Notice>>>::default();
  let (inbox, starts) = (notices.clone(), Arc::new(Count::new(0)));
  let started = starts.clone();
  let recipe = Props::new(move || {
    started.fetch_add(1, Ordering::SeqCst);
    Fails(inbox.clone())
  });
  let actor = executor.try_spawn_user(recipe, None).unwrap();
  for message in ["watch", "fail"] {
    actor.tell(message, actor.no_sender());
    executor.run_until_idle();
    assert!(is_subscribed(&executor, &actor), "after {message}");
  }
  assert_eq!(starts.load(Ordering::SeqCst), 2, "the failure restarted the actor");

  node_ends(&executor);
  assert_eq!(*notices.lock().unwrap(), [(decoded(ON_NODE), false, true)]);
  assert!(!is_subscribed(&executor, &actor));
}

/// The flags are those of `ActorRef.scala:879-880`. The reference goes on watching until it
/// unwatches (`:1032-1037`).
#[test]
fn a_function_reference_gets_a_terminated_for_a_dead_node() {
  let executor = death_watch_executor();
  let (parent, _) = spawn_recorder(&executor);
  let (notices, handler) = recording_function();
  let function = executor.add_function_ref(&parent, handler);
  let reference = function.as_actor_ref();
  executor.function_ref_watch(&function, &decoded(ON_NODE));
  executor.function_ref_watch(&function, &decoded(ELSEWHERE));

  node_ends(&executor);
  assert_eq!(*notices.lock().unwrap(), [(decoded(ON_NODE), true, false)]);

  executor.function_ref_unwatch(&function, &decoded(ON_NODE));
  assert!(is_subscribed(&executor, &reference));
  node_ends(&executor);
  assert_eq!(notices.lock().unwrap().len(), 1, "it watches nothing on the node any more");
  executor.function_ref_unwatch(&function, &decoded(ELSEWHERE));
  assert!(!is_subscribed(&executor, &reference));
}

/// A function reference below `/system` stands for an actor, and `ActorSystem::watch` for the
/// watch of an actor, so the flags are those of `DeathWatch.scala:230-233`. A function reference
/// of an actor refuses this kind of watch (`ActorRef.scala:979-984`).
#[test]
fn a_function_reference_of_the_system_gets_a_terminated_for_a_dead_node() {
  let executor = death_watch_executor();
  let (notices, handler) = recording_function();
  let watcher = executor.function_ref("probe", handler);
  watch(&executor, &watcher, &decoded(ON_NODE));
  watch(&executor, &watcher, &decoded(ELSEWHERE));

  node_ends(&executor);
  assert_eq!(*notices.lock().unwrap(), [(decoded(ON_NODE), false, true)]);
  assert!(is_subscribed(&executor, &watcher), "the other node is still watched");
  node_ends(&executor);
  assert_eq!(notices.lock().unwrap().len(), 1, "the watch has ended");

  executor.unwatch(&watcher, &decoded(ELSEWHERE));
  executor.run_until_idle();
  assert!(!is_subscribed(&executor, &watcher));

  let (parent, _) = spawn_recorder(&executor);
  let below_actor = executor.add_function_ref(&parent, |_, _| {}).as_actor_ref();
  watch(&executor, &below_actor, &decoded(ON_NODE));
  assert!(!is_subscribed(&executor, &below_actor));
}

#[test]
fn a_function_reference_forgets_its_watchers_on_a_dead_node() {
  let executor = death_watch_executor();
  let (parent, _) = spawn_recorder(&executor);
  let function = executor.add_function_ref(&parent, |_, message| {
    assert!(message.is::<&str>(), "the function sees no AddressTerminated");
  });
  let reference = function.as_actor_ref();
  let order = Order::default();
  let watcher = |path, name| recording_watcher(&executor, path, ActorRefKind::Remote, name, &order);
  watch_from_outside(&executor, &reference, &watcher(ON_NODE, "dead"));
  watch_from_outside(&executor, &reference, &watcher(ELSEWHERE, "elsewhere"));

  node_ends(&executor);
  assert!(is_subscribed(&executor, &reference));
  assert!(executor.stop_function_ref(&reference));

  assert_eq!(*order.lock().unwrap(), ["elsewhere"]);
  assert!(!is_subscribed(&executor, &reference));
}

#[test]
fn a_stopped_function_reference_is_not_subscribed_again() {
  let executor = death_watch_executor();
  let (parent, _) = spawn_recorder(&executor);
  let function = executor.add_function_ref(&parent, |_, _| {});
  let reference = function.as_actor_ref();
  executor.function_ref_watch(&function, &decoded(ON_NODE));
  assert!(is_subscribed(&executor, &reference));
  executor.stop_function_ref(&reference);
  assert!(!is_subscribed(&executor, &reference));

  executor.function_ref_watch(&function, &decoded(ON_NODE));
  assert!(!is_subscribed(&executor, &reference));
}

/// The handler changes the topic while the topic publishes. A lock around the sends would hang.
#[test]
fn a_function_may_unwatch_while_the_topic_publishes() {
  let executor = Arc::new(death_watch_executor());
  let (parent, _) = spawn_recorder(&executor);
  let own = Arc::new(spin::Once::<FunctionRef>::new());
  let (weak, watcher) = (Arc::downgrade(&executor), Arc::downgrade(&own));
  let function = executor.add_function_ref(&parent, move |_, message| {
    let target = message.downcast_ref::<Terminated>().expect("only Terminated is sent").target().clone();
    let (executor, own) = (weak.upgrade().unwrap(), watcher.upgrade().unwrap());
    executor.function_ref_unwatch(own.get().unwrap(), &target);
  });
  let reference = function.as_actor_ref();
  executor.function_ref_watch(&function, &decoded(ON_NODE));
  own.call_once(|| function);

  node_ends(&executor);

  assert!(!is_subscribed(&executor, &reference));
}

#[test]
fn a_local_watch_never_touches_the_topic() {
  let locks = Arc::new(SectionLocks::default());
  let boundary = Arc::new(ChannelBoundary::new());
  let executor = executor_with("LocalWatch", &boundary, Dispatchers::with_defaults(), locks.clone());
  let topic = locks.taken_by(|| assert_eq!(executor.address_terminated_topic.subscriber_count(), 0));
  let before = topic.count();
  let (watcher, notices) = spawn_recorder(&executor);
  let target = executor.try_spawn_user(Props::empty(), None).unwrap();

  watch(&executor, &watcher, &target);
  executor.unwatch(&watcher, &target);
  watch(&executor, &watcher, &target);
  executor.stop(&target);
  executor.run_until_idle();
  assert_eq!(notices.lock().unwrap().len(), 1);
  executor.stop(&watcher);
  executor.run_until_idle();
  assert_eq!(topic.count(), before);
}

#[test]
fn the_topic_keeps_neither_a_stopped_actor_nor_its_system() {
  let executor = Arc::new(death_watch_executor());
  let (watcher, _) = spawn_recorder(&executor);
  watch(&executor, &watcher, &decoded(ON_NODE));
  let actor = watcher.downgrade();
  executor.stop(&watcher);
  executor.run_until_idle();
  drop(watcher);
  assert!(actor.upgrade().is_none(), "nothing keeps the actor");
  assert_eq!(executor.address_terminated_topic.subscriber_count(), 0);

  let (running, _) = spawn_recorder(&executor);
  watch(&executor, &running, &decoded(ON_NODE));
  let (running, system) = ({ running }.downgrade(), Arc::downgrade(&executor));
  drop(executor);
  assert!(system.upgrade().is_none(), "nothing keeps the system");
  assert!(running.upgrade().is_none(), "the system leaves no actor behind");
}

/// One reference stays subscribed while it, and others, change their watches on other threads.
#[test]
fn a_subscriber_loses_no_message_while_others_come_and_go() {
  const ROUNDS: usize = 200;
  let executor = Arc::new(death_watch_executor());
  let (parent, _) = spawn_recorder(&executor);
  let heard = Arc::new(Count::new(0));
  let counter = heard.clone();
  let stays = executor.add_function_ref(&parent, move |_, _| {
    counter.fetch_add(1, Ordering::SeqCst);
  });
  let reference = stays.as_actor_ref();
  executor.function_ref_watch(&stays, &decoded(ON_NODE));
  let start = Barrier::new(3);

  thread::scope(|scope| {
    scope.spawn(|| {
      start.wait();
      for _ in 0..ROUNDS {
        executor.publish_address_terminated(node());
      }
    });
    scope.spawn(|| {
      start.wait();
      for _ in 0..ROUNDS {
        executor.function_ref_watch(&stays, &decoded(ELSEWHERE));
        executor.function_ref_unwatch(&stays, &decoded(ELSEWHERE));
      }
    });
    scope.spawn(|| {
      start.wait();
      for _ in 0..ROUNDS {
        let comes = executor.add_function_ref(&parent, |_, _| {});
        executor.function_ref_watch(&comes, &decoded(ON_NODE));
        executor.stop_function_ref(&comes.as_actor_ref());
      }
    });
  });

  assert_eq!(heard.load(Ordering::SeqCst), ROUNDS);
  assert!(is_subscribed(&executor, &reference));
  assert_eq!(executor.address_terminated_topic.subscriber_count(), 1);
}

/// Pekko's message mixes in `DeadLetterSuppression` (`Actor.scala:143-146`).
#[test]
fn an_undeliverable_message_is_a_suppressed_dead_letter() {
  let executor = death_watch_executor();
  assert!(executor.dead_letters_shared.is_suppressed(&Message::new(AddressTerminated::new(node()))));
}

type Handler = Box<dyn Fn(Option<&ActorRef>, Message) + Send + Sync>;

/// Returns a function that writes down each `Terminated`, and what it wrote.
fn recording_function() -> (Arc<Mutex<Vec<Notice>>>, Handler) {
  let notices = Arc::<Mutex<Vec<Notice>>>::default();
  let inbox = notices.clone();
  let handler = move |_: Option<&ActorRef>, message: Message| {
    let notice = message.downcast_ref::<Terminated>().expect("only Terminated is sent");
    let entry = (notice.target().clone(), notice.existence_confirmed(), notice.address_terminated());
    inbox.lock().unwrap().push(entry);
  };
  (notices, Box::new(handler))
}
