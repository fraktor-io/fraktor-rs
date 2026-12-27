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

// Ported from Pekko (Apache Pekko, actor-tests):
//   actor-tests/src/test/scala/org/apache/pekko/actor/DeathWatchSpec.scala
//   (Pekko v2.0.0)
// The case map is docs/goals/issue-1269-selection-death-watch-specs.md. All
// eleven cases are ported.
//
// The original's `supervisor ? props` and `terminal ? "foo"` are `ask`s, which
// the spec's wait driver completes. The original's `Supervisor` and `Watcher`
// are started per case, because each case owns its own system.

use core::time::Duration;

use fraktor_actor_kernel::kernel::actor::actor_ref::ActorRef;
use fraktor_actor_kernel::kernel::actor::supervision::{
  DeathPactException, Directive, FailureKind, RestartLimit, RestartWindow, SupervisorStrategy,
};
use fraktor_actor_kernel::kernel::actor::{
  Actor, ActorContext, ActorIdentity, Identify, Kill, PoisonPill, Props, Terminated,
};
use fraktor_actor_kernel::kernel::message::Message;
use fraktor_testkit::event_filter::EventFilter;
use fraktor_testkit::fraktorspec::FraktorSpec;
use fraktor_testkit::test_actors::echo_actor_props;
use fraktor_testkit::test_kit::TestProbe;

use fraktor_actor_kernel::kernel::actor::supervision::ActorError;
use fraktor_actor_kernel::kernel::actor::supervision::FailureCause;
const SPEC_SYSTEM_NAME: &str = "LocalDeathWatchSpec";

fn seconds(value: u64) -> Duration {
  Duration::from_secs(value)
}

// ---------------------------------------------------------------------------
// The actors and messages of the original's `object DeathWatchSpec`.
// ---------------------------------------------------------------------------

// Original: `final case class WrappedTerminated(t: Terminated)`. Forwarding a
// `Terminated` to the non-watching test actor is not possible, so it is
// wrapped.
#[derive(Clone, Debug)]
struct WrappedTerminated(Terminated);

#[derive(Clone, Debug)]
struct W(ActorRef);

#[derive(Clone, Debug)]
struct U(ActorRef);

// Original: `final case class FF(fail: Failed)`. The port's supervisor sees the
// failed child and the kind of the cause.
#[derive(Clone, Debug)]
struct FF {
  kind: FailureKind,
  dead_peer: Option<ActorRef>,
}

// Original: `class Supervisor(override val supervisorStrategy: SupervisorStrategy)`
// of actor-tests: `case x: Props => sender() ! context.actorOf(x)`.
struct Supervisor {
  strategy: SupervisorStrategy,
  created: usize,
}

impl Actor for Supervisor {
  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    let Some(props) = message.downcast_ref::<Props>() else {
      return Ok(());
    };
    let name = format!("child-{}", self.created);
    self.created += 1;
    let child = context.actor_of(props.clone(), &name).expect("the child name is free");
    let sender = context.sender();
    context.tell(&sender, child);
    Ok(())
  }

  fn supervisor_strategy(&self) -> SupervisorStrategy {
    self.strategy.clone()
  }

  fn pre_restart(
    &mut self,
    _context: &mut ActorContext<'_>,
    _reason: &FailureCause,
    _message: Option<&Message>,
  ) -> Result<(), ActorError> {
    Ok(())
  }
}

fn supervisor_props(strategy: SupervisorStrategy) -> Props {
  Props::new(move || Supervisor { strategy: strategy.clone(), created: 0 })
}

// Original: `class Watcher(target: ActorRef, testActor: ActorRef)`.
struct Watcher {
  target: ActorRef,
  test_actor: ActorRef,
}

impl Actor for Watcher {
  fn pre_start(&mut self, context: &mut ActorContext<'_>) -> Result<(), ActorError> {
    context.watch(&self.target)?;
    Ok(())
  }

  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if let Some(terminated) = message.downcast_ref::<Terminated>() {
      self.test_actor.forward(Message::new(WrappedTerminated(terminated.clone())), context);
      return Ok(());
    }
    self.test_actor.forward(message, context);
    Ok(())
  }
}

fn watcher_props(target: ActorRef, test_actor: ActorRef) -> Props {
  Props::new(move || Watcher { target: target.clone(), test_actor: test_actor.clone() })
}

// Original: `class EmptyWatcher(target: ActorRef)`, with `Actor.emptyBehavior`.
struct EmptyWatcher {
  target: ActorRef,
}

impl Actor for EmptyWatcher {
  fn pre_start(&mut self, context: &mut ActorContext<'_>) -> Result<(), ActorError> {
    context.watch(&self.target)?;
    Ok(())
  }

  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    context.unhandled(message);
    Ok(())
  }
}

// Original: `class NKOTBWatcher(testActor: ActorRef)`.
struct NkotbWatcher {
  test_actor: ActorRef,
}

struct Kid;

impl Actor for Kid {
  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if message.downcast_ref::<&'static str>() == Some(&"NKOTB") {
      let me = context.self_ref();
      context.stop(&me);
    };
    Ok(())
  }
}

impl Actor for NkotbWatcher {
  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if message.downcast_ref::<&'static str>() != Some(&"NKOTB") {
      context.unhandled(message);
      return Ok(());
    }
    let kid = context.actor_of(Props::new(|| Kid), "kid").expect("the name kid is free");
    let current_kid = context.watch(&kid)?;
    current_kid.forward(Message::new("NKOTB"), context);
    let test_actor = self.test_actor.clone();
    context.change_behavior(move |context, message| {
      match message.downcast_ref::<Terminated>() {
        | Some(terminated) if terminated.target() == &current_kid => {
          context.tell(&test_actor, "GREEN");
          context.pop_behavior();
        },
        | _ => context.unhandled(message),
      };
      Ok(())
    });
    Ok(())
  }
}

// Original: `class WUWatcher`. The original's `Latches` keeps the watcher busy
// on a dispatcher thread; see "discard Terminated when unwatched between sysmsg
// and processing" for how the port holds it back.
struct WuWatcher {
  probe: ActorRef,
}

#[derive(Clone, Debug, PartialEq, Eq)]
struct WatchingAtUnwatch(bool);

impl Actor for WuWatcher {
  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if let Some(W(target)) = message.downcast_ref::<W>() {
      context.watch(target)?;
      return Ok(());
    }
    if let Some(U(target)) = message.downcast_ref::<U>() {
      // The report shows that the notice was processed before the unwatch, the
      // order the original's latches build.
      let watching = context.is_watching(target);
      context.tell(&self.probe, WatchingAtUnwatch(watching));
      context.unwatch(target);
      return Ok(());
    }
    context.unhandled(message);
    Ok(())
  }
}

// Original: `object WatchWithVerifier`.
#[derive(Clone, Debug)]
struct WatchThis(ActorRef);

#[derive(Clone, Debug, PartialEq, Eq)]
struct Watching;

#[derive(Clone, Debug, PartialEq, Eq)]
struct CustomWatchMsg(ActorRef);

#[derive(Clone, Debug)]
struct StartStashing(usize);

#[derive(Clone, Debug, PartialEq, Eq)]
struct StashingStarted;

// Original: `class WatchWithVerifier(probe: ActorRef) extends Actor with Stash`.
struct WatchWithVerifier {
  probe: ActorRef,
  stashing: bool,
  stash_n_messages: usize,
}

impl WatchWithVerifier {
  fn props(probe: ActorRef) -> Props {
    Props::new(move || WatchWithVerifier { probe: probe.clone(), stashing: false, stash_n_messages: 0 })
  }
}

impl Actor for WatchWithVerifier {
  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if let Some(StartStashing(messages_to_stash)) = message.downcast_ref::<StartStashing>() {
      self.stashing = true;
      self.stash_n_messages = *messages_to_stash;
      let sender = context.sender();
      context.tell(&sender, StashingStarted);
      return Ok(());
    }
    if let Some(WatchThis(target)) = message.downcast_ref::<WatchThis>() {
      context.watch_with(target, CustomWatchMsg(target.clone()))?;
      let sender = context.sender();
      context.tell(&sender, Watching);
      return Ok(());
    }
    if self.stashing {
      context.stash();
      self.stash_n_messages -= 1;
      if self.stash_n_messages == 0 {
        self.stashing = false;
        context.unstash_all();
      }
      return Ok(());
    }
    if let Some(custom) = message.downcast_ref::<CustomWatchMsg>() {
      context.tell(&self.probe, custom.clone());
      return Ok(());
    }
    context.unhandled(message);
    Ok(())
  }
}

// ---------------------------------------------------------------------------
// The helpers of the original's `trait DeathWatchSpec`.
// ---------------------------------------------------------------------------

fn ask_for_ref(spec: &FraktorSpec, target: &ActorRef, props: Props, max: Duration) -> ActorRef {
  let max = spec.test_kit_settings().dilated(max);
  let reply = target.ask(props).await_result(max);
  reply.downcast_ref::<ActorRef>().cloned().expect("the supervisor answers with the child")
}

// Original: `lazy val supervisor = system.actorOf(Props(classOf[Supervisor],
// SupervisorStrategy.defaultStrategy), "watchers")`.
fn watchers(spec: &mut FraktorSpec) -> ActorRef {
  spec
    .system_mut()
    .actor_of_named(supervisor_props(SupervisorStrategy::default_strategy()), "watchers")
    .expect("the name watchers is free")
}

// Original: `def startWatching(target: ActorRef)`.
fn start_watching(spec: &FraktorSpec, supervisor: &ActorRef, target: &ActorRef) -> ActorRef {
  ask_for_ref(spec, supervisor, watcher_props(target.clone(), spec.test_actor()), seconds(3))
}

// Original: `def expectTerminationOf(actorRef: ActorRef)`.
// Returns the sender of the notice: a `Watcher` forwards it with the
// terminated actor as the sender, and an actor that tells it names itself.
fn expect_termination_of(spec: &mut FraktorSpec, actor: &ActorRef) -> ActorRef {
  let max = spec.test_kit_settings().dilated(seconds(5));
  let received = spec.test_kit_mut().receive_n(1, max);
  let wrapped = received[0]
    .downcast_ref::<WrappedTerminated>()
    .unwrap_or_else(|| panic!("{actor}: Stopped or Already terminated when linking"));
  assert_eq!(wrapped.0.target(), actor, "{actor}: Stopped or Already terminated when linking");
  received[0].sender().clone()
}

// --- "The Death Watch must" ---

// "notify with one Terminated message when an Actor is stopped"
#[test]
fn notify_with_one_terminated_message_when_an_actor_is_stopped() {
  let mut spec = FraktorSpec::new(SPEC_SYSTEM_NAME);
  let supervisor = watchers(&mut spec);
  let terminal = spec.system_mut().actor_of(Props::empty());
  start_watching(&spec, &supervisor, &terminal).tell("hallo", spec.test_actor());
  spec.expect_msg(&"hallo");

  terminal.tell(PoisonPill, spec.test_actor());

  expect_termination_of(&mut spec, &terminal);
  spec.terminate();
}

// "notify with one Terminated message when an Actor is already dead"
#[test]
fn notify_with_one_terminated_message_when_an_actor_is_already_dead() {
  let mut spec = FraktorSpec::new(SPEC_SYSTEM_NAME);
  let supervisor = watchers(&mut spec);
  let terminal = spec.system_mut().actor_of(Props::empty());

  terminal.tell(PoisonPill, spec.test_actor());

  start_watching(&spec, &supervisor, &terminal);
  expect_termination_of(&mut spec, &terminal);
  spec.terminate();
}

// "notify with all monitors with one Terminated message when an Actor is stopped"
#[test]
fn notify_with_all_monitors_with_one_terminated_message_when_an_actor_is_stopped() {
  let mut spec = FraktorSpec::new(SPEC_SYSTEM_NAME);
  let supervisor = watchers(&mut spec);
  let terminal = spec.system_mut().actor_of(Props::empty());
  let monitor1 = start_watching(&spec, &supervisor, &terminal);
  let monitor2 = start_watching(&spec, &supervisor, &terminal);
  let monitor3 = start_watching(&spec, &supervisor, &terminal);

  terminal.tell(PoisonPill, spec.test_actor());

  expect_termination_of(&mut spec, &terminal);
  // The original checks only the two notices. The port also checks that they
  // come from the watching `monitor1` and `monitor3`, not from `monitor2`.
  assert_ne!(expect_termination_of(&mut spec, &terminal), monitor2);
  assert_ne!(expect_termination_of(&mut spec, &terminal), monitor2);
  let no_message = spec.test_kit_settings().expect_no_message_default_timeout();
  spec.test_kit_mut().expect_no_message(no_message);

  spec.system_mut().stop(&monitor1);
  spec.system_mut().stop(&monitor2);
  spec.system_mut().stop(&monitor3);
  spec.terminate();
}

struct WatchUnwatchMonitor {
  terminal: ActorRef,
  test_actor: ActorRef,
}

impl Actor for WatchUnwatchMonitor {
  fn pre_start(&mut self, context: &mut ActorContext<'_>) -> Result<(), ActorError> {
    context.watch(&self.terminal)?;
    context.unwatch(&self.terminal);
    Ok(())
  }

  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if message.downcast_ref::<&'static str>() == Some(&"ping") {
      let sender = context.sender();
      context.tell(&sender, "pong");
      return Ok(());
    }
    if let Some(terminated) = message.downcast_ref::<Terminated>() {
      context.tell(&self.test_actor, WrappedTerminated(terminated.clone()));
    };
    Ok(())
  }
}

// "notify with _current_ monitors with one Terminated message when an Actor is stopped"
#[test]
fn notify_with_current_monitors_with_one_terminated_message_when_an_actor_is_stopped() {
  let mut spec = FraktorSpec::new(SPEC_SYSTEM_NAME);
  let supervisor = watchers(&mut spec);
  let terminal = spec.system_mut().actor_of(Props::empty());
  let monitor1 = start_watching(&spec, &supervisor, &terminal);
  let monitor3 = start_watching(&spec, &supervisor, &terminal);
  let test_actor = spec.test_actor();
  let monitor2 = spec.system_mut().actor_of(Props::new({
    let terminal = terminal.clone();
    move || WatchUnwatchMonitor { terminal: terminal.clone(), test_actor: test_actor.clone() }
  }));

  monitor2.tell("ping", spec.test_actor());

  spec.expect_msg(&"pong");

  terminal.tell(PoisonPill, spec.test_actor());

  // The original checks only the two notices. The port also checks that they
  // come from the watching `monitor1` and `monitor3`, not from `monitor2`.
  assert_ne!(expect_termination_of(&mut spec, &terminal), monitor2);
  assert_ne!(expect_termination_of(&mut spec, &terminal), monitor2);
  let no_message = spec.test_kit_settings().expect_no_message_default_timeout();
  spec.test_kit_mut().expect_no_message(no_message);

  spec.system_mut().stop(&monitor1);
  spec.system_mut().stop(&monitor2);
  spec.system_mut().stop(&monitor3);
  spec.terminate();
}

// "notify with a Terminated message once when an Actor is stopped but not when restarted"
#[test]
fn notify_with_a_terminated_message_once_when_an_actor_is_stopped_but_not_when_restarted() {
  let mut spec = FraktorSpec::new(SPEC_SYSTEM_NAME);
  let watchers = watchers(&mut spec);
  let timeout = spec.test_kit_settings().default_timeout().duration();
  spec.filter_events(&[EventFilter::typed("ActorKilledException")], |spec| {
    // Original: `OneForOneStrategy(maxNrOfRetries = 2)(List(classOf[Exception]))`,
    // whose decider restarts every `Exception`.
    let strategy = SupervisorStrategy::one_for_one(2).with_decider(|_, _| Directive::Restart);
    let supervisor = spec.system_mut().actor_of(supervisor_props(strategy));
    let terminal = ask_for_ref(spec, &supervisor, echo_actor_props(), timeout);

    start_watching(spec, &watchers, &terminal);

    terminal.tell(Kill, spec.test_actor());
    terminal.tell(Kill, spec.test_actor());
    let reply = terminal.ask("foo").await_result(timeout);
    assert_eq!(reply.downcast_ref::<&'static str>(), Some(&"foo"));
    terminal.tell(Kill, spec.test_actor());

    expect_termination_of(spec, &terminal);
    assert!(spec.system().is_actor_terminated(&terminal));

    spec.system_mut().stop(&supervisor);
  });
  spec.terminate();
}

// "fail a monitor which does not handle Terminated()"
#[test]
fn fail_a_monitor_which_does_not_handle_terminated() {
  let mut spec = FraktorSpec::new(SPEC_SYSTEM_NAME);
  let watchers = watchers(&mut spec);
  let timeout = spec.test_kit_settings().default_timeout().duration();
  let filters = [EventFilter::typed("ActorKilledException"), EventFilter::typed("DeathPactException")];
  spec.filter_events(&filters, |spec| {
    // Original: a `OneForOneStrategy` with the default decider whose
    // `handleFailure` tells `FF(Failed(child, cause, 0))` to the test actor with
    // the child as the sender before deciding.
    let test_actor = spec.test_actor();
    let strategy = SupervisorStrategy::one_for_one_with_window(RestartLimit::unlimited(), RestartWindow::Unbounded)
      .with_decider(move |child, cause| {
        let dead_peer = cause.with_ref::<DeathPactException, _>(|error| error.dead().clone()).ok().flatten();
        test_actor.tell(FF { kind: cause.kind(), dead_peer }, child.clone());
        SupervisorStrategy::default_decider(child, cause)
      });
    let supervisor = spec.system_mut().actor_of(supervisor_props(strategy));

    let failed = ask_for_ref(spec, &supervisor, Props::empty(), timeout);
    let brother = ask_for_ref(
      spec,
      &supervisor,
      Props::new({
        let failed = failed.clone();
        move || EmptyWatcher { target: failed.clone() }
      }),
      timeout,
    );

    start_watching(spec, &watchers, &brother);

    failed.tell(Kill, spec.test_actor());
    let max = spec.test_kit_settings().dilated(seconds(3));
    let received = spec.test_kit_mut().receive_n(3, max);
    let result: Vec<u32> = received
      .iter()
      .map(|received| {
        if let Some(ff) = received.downcast_ref::<FF>() {
          if ff.kind == FailureKind::Killed && received.sender() == &failed {
            return 1;
          }
          if ff.kind == FailureKind::DeathPact
            && ff.dead_peer.as_ref() == Some(&failed)
            && received.sender() == &brother
          {
            return 2;
          }
        }
        if let Some(WrappedTerminated(terminated)) = received.downcast_ref::<WrappedTerminated>() {
          if terminated.target() == &brother {
            return 3;
          }
        }
        0
      })
      .collect();
    assert!(!spec.system().is_actor_terminated(&spec.test_actor()));
    assert_eq!(result, vec![1, 2, 3]);
  });
  spec.terminate();
}

// "be able to watch a child with the same name after the old died"
#[test]
fn be_able_to_watch_a_child_with_the_same_name_after_the_old_died() {
  let mut spec = FraktorSpec::new(SPEC_SYSTEM_NAME);
  let test_actor = spec.test_actor();
  let parent = spec.system_mut().actor_of(Props::new(move || NkotbWatcher { test_actor: test_actor.clone() }));

  parent.tell("NKOTB", spec.test_actor());
  spec.expect_msg(&"GREEN");
  parent.tell("NKOTB", spec.test_actor());
  spec.expect_msg(&"GREEN");
  spec.terminate();
}

fn started(spec: &mut FraktorSpec, props: Props) -> ActorRef {
  let actor = spec.system_mut().actor_of(props);
  actor.tell("hallo", spec.test_actor());
  spec.expect_msg(&"hallo");
  actor
}

// "only notify when watching"
#[test]
fn only_notify_when_watching() {
  let mut spec = FraktorSpec::new(SPEC_SYSTEM_NAME);
  let subject = spec.system_mut().actor_of(Props::empty());

  spec.test_actor().send_death_watch_notification(&subject, true, false);

  // the receiver is not watching subject and will not receive a Terminated msg
  let no_message = spec.test_kit_settings().expect_no_message_default_timeout();
  spec.test_kit_mut().expect_no_message(no_message);
  spec.terminate();
}

// Not in the original. The control of "only notify when watching": the same
// notification reaches an actor that watches the subject as `Terminated`, so
// the case above passes because nobody watches, not because nothing arrives.
#[test]
fn notify_a_watching_actor_of_a_sent_death_watch_notification() {
  let mut spec = FraktorSpec::new(SPEC_SYSTEM_NAME);
  let subject = spec.system_mut().actor_of(Props::empty());
  let props = watcher_props(subject.clone(), spec.test_actor());
  let receiver = started(&mut spec, props);

  receiver.send_death_watch_notification(&subject, true, false);

  expect_termination_of(&mut spec, &subject);
  spec.terminate();
}

// "discard Terminated when unwatched between sysmsg and processing"
//
// The original keeps the watcher busy on a latch while the probe stops, then
// sends `U` and opens the latch, so the watcher's mailbox holds `U` and the
// death notice at once. The port drives the system itself: it runs the system
// one step at a time until the probe has terminated, which has sent the notice
// to the watcher, and sends `U` before the watcher runs. The watcher then
// processes the notice, which queues `Terminated` behind `U`, then `U`, then
// the `Terminated` that the unwatch must discard.
#[test]
fn discard_terminated_when_unwatched_between_sysmsg_and_processing() {
  let mut spec = FraktorSpec::new(SPEC_SYSTEM_NAME);
  let mut order = TestProbe::new(spec.system_mut());
  let w = spec
    .system_mut()
    .actor_of_named(
      Props::new({
        let probe = order.ref_handle();
        move || WuWatcher { probe: probe.clone() }
      }),
      "myDearWatcher",
    )
    .expect("the name myDearWatcher is free");
  let p = TestProbe::new(spec.system_mut());
  w.tell(W(p.ref_handle()), spec.test_actor());
  spec.system_mut().run_until_idle();

  spec.test_kit_mut().watch(&p.ref_handle());
  spec.system_mut().stop(&p.ref_handle());
  while !spec.system().is_actor_terminated(&p.ref_handle()) {
    assert!(spec.system_mut().run_one(), "the probe terminates");
  }
  w.tell(U(p.ref_handle()), spec.test_actor());
  let terminated = spec.test_kit_mut().expect_msg_terminated(seconds(3));
  assert_eq!(terminated.target(), &p.ref_handle());
  assert_eq!(order.expect_msg_type::<WatchingAtUnwatch>(), WatchingAtUnwatch(false));

  w.tell(Identify::new(()), spec.test_actor());
  let identity = spec.expect_msg_type::<ActorIdentity>();
  assert_eq!(identity.actor_ref(), Some(&w));
  w.tell(Identify::new(()), spec.test_actor());
  let identity = spec.expect_msg_type::<ActorIdentity>();
  assert_eq!(identity.actor_ref(), Some(&w));
  spec.terminate();
}

// "watch with custom message"
#[test]
fn watch_with_custom_message() {
  let mut spec = FraktorSpec::new(SPEC_SYSTEM_NAME);
  let mut verifier_probe = TestProbe::new(spec.system_mut());
  let verifier = spec.system_mut().actor_of(WatchWithVerifier::props(verifier_probe.ref_handle()));
  let subject = spec.system_mut().actor_of(Props::empty());
  verifier.tell(WatchThis(subject.clone()), spec.test_actor());
  assert_eq!(spec.expect_msg_type::<Watching>(), Watching);

  subject.tell(PoisonPill, spec.test_actor());
  assert_eq!(verifier_probe.expect_msg_type::<CustomWatchMsg>(), CustomWatchMsg(subject));
  spec.terminate();
}

// "stash watchWith termination message correctly"
#[test]
fn stash_watch_with_termination_message_correctly() {
  let mut spec = FraktorSpec::new(SPEC_SYSTEM_NAME);
  let mut verifier_probe = TestProbe::new(spec.system_mut());
  let verifier = spec.system_mut().actor_of(WatchWithVerifier::props(verifier_probe.ref_handle()));
  let subject = spec.system_mut().actor_of(Props::empty());
  verifier.tell(WatchThis(subject.clone()), spec.test_actor());
  assert_eq!(spec.expect_msg_type::<Watching>(), Watching);
  verifier.tell(StartStashing(1), spec.test_actor());
  assert_eq!(spec.expect_msg_type::<StashingStarted>(), StashingStarted);

  subject.tell(PoisonPill, spec.test_actor());
  assert_eq!(verifier_probe.expect_msg_type::<CustomWatchMsg>(), CustomWatchMsg(subject));
  spec.terminate();
}
