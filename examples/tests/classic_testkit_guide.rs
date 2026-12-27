// SPDX-License-Identifier: Apache-2.0

//! Classic TestKit usage guide as runnable integration tests.
//!
//! Teaches:
//! - `FraktorSpec` with built-in `expect_msg`, `expect_msg_type`, `expect_no_message`,
//!   `receive_n`, and `within` (`#test-expect`, `#test-within`)
//! - `TestProbe` fan-out, custom probe names, reply, forward, and death watch
//!   (`#test-probe`, `#test-probe-with-custom-name`, `#test-probe-reply`,
//!   `#test-probe-forward`, `#test-probe-watch`)
//! - Synchronous inspection and direct receive with `TestActorRef` (`#test-actor-ref`)
//! - State, data, and timer inspection with `TestFsmRef` (`#test-fsm-ref`)
//! - Testing scheduled timer triggers via an injected seam (`#timer-test`)
//! - Intercepting expected error logs with `EventFilter` (`#event-filter`)
//! - Parent-child testing via dependency injection, `TestProbe::child_actor_of`, and a
//!   fabricated parent proxy (`#test-dependentchild`, `#test-dependentparent`,
//!   `#test-TestProbe-parent`, `#test-fabricated-parent`)
//!
//! Pekko v2.0.0 source:
//! - `docs/src/test/scala/docs/testkit/TestkitDocSpec.scala` (`#test-probe`,
//!   `#test-probe-with-custom-name`, `#test-probe-reply`, `#test-probe-forward`,
//!   `#test-probe-watch`, `#test-within`, `#test-expect`, `#test-actor-ref`,
//!   `#test-fsm-ref`, `#timer-test`, `#event-filter`)
//! - `docs/src/test/scala/docs/testkit/ParentChildSpec.scala` (`#test-dependentchild`,
//!   `#test-dependentparent`, `#test-TestProbe-parent`, `#test-fabricated-parent`)
//!
//! Run:
//! `cargo test -p fraktor-examples --test integration classic_testkit_guide`

use std::{any::Any, time::Duration};

use fraktor_actor_kernel::kernel::actor::actor_ref::ActorRef;
use fraktor_actor_kernel::kernel::actor::error::ActorKilledError;
use fraktor_actor_kernel::kernel::actor::fsm::Fsm;
use fraktor_actor_kernel::kernel::actor::fsm::FsmState;
use fraktor_actor_kernel::kernel::actor::fsm::FsmView;
use fraktor_actor_kernel::kernel::actor::Actor;
use fraktor_actor_kernel::kernel::actor::ActorContext;
use fraktor_actor_kernel::kernel::actor::Kill;
use fraktor_actor_kernel::kernel::actor::PoisonPill;
use fraktor_actor_kernel::kernel::actor::Props;
use fraktor_actor_kernel::kernel::message::Message;
use fraktor_actor_kernel::kernel::timing::timeout::Timeout;
use fraktor_testkit::{
  event_filter::EventFilter, fraktorspec::FraktorSpec, test_actor_ref::TestActorRef, test_fsm_ref::TestFsmRef,
  test_kit::TestProbe,
};

use fraktor_actor_kernel::kernel::actor::supervision::ActorError;
#[derive(Clone, Debug, PartialEq, Eq)]
struct Say42;

#[derive(Clone, Debug, PartialEq, Eq)]
struct TriggerScheduling(String);

#[derive(Clone, Debug, PartialEq, Eq)]
struct ScheduledMessage(String);

struct WorkerActor {
  handled: usize,
}

impl WorkerActor {
  fn new() -> Self {
    Self { handled: 0 }
  }
}

impl Actor for WorkerActor {
  fn receive(&mut self, ctx: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if message.is::<Say42>() {
      self.handled += 1;
      ctx.sender().tell(42_i32, ctx.self_ref());
    } else if let Some(&text) = message.downcast_ref::<&'static str>() {
      if text == "some work" {
        self.handled += 1;
        ctx.sender().tell("some result", ctx.self_ref());
      }
    };
    Ok(())
  }

  fn underlying_snapshot(&self) -> Option<Box<dyn Any + Send + Sync>> {
    Some(Box::new(self.handled))
  }
}

struct DoubleEcho {
  dest1: Option<ActorRef>,
  dest2: Option<ActorRef>,
}

impl DoubleEcho {
  fn new() -> Self {
    Self { dest1: None, dest2: None }
  }
}

impl Actor for DoubleEcho {
  fn receive(&mut self, ctx: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if let Some((first, second)) = message.downcast_ref::<(ActorRef, ActorRef)>() {
      self.dest1 = Some(first.clone());
      self.dest2 = Some(second.clone());
      return Ok(());
    }
    if let (Some(dest1), Some(dest2)) = (&self.dest1, &self.dest2) {
      dest1.tell(message.clone(), ctx.self_ref());
      dest2.tell(message, ctx.self_ref());
    };
    Ok(())
  }
}

struct SourceActor {
  target: ActorRef,
}

impl Actor for SourceActor {
  fn receive(&mut self, ctx: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if message.downcast_ref::<&'static str>().is_some_and(|&text| text == "start") {
      self.target.tell("work", ctx.self_ref());
    };
    Ok(())
  }
}

struct DestinationActor {
  reply_to: ActorRef,
}

impl Actor for DestinationActor {
  fn receive(&mut self, ctx: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if let Some(&work) = message.downcast_ref::<&'static str>() {
      self.reply_to.tell(format!("done:{work}"), ctx.sender());
    };
    Ok(())
  }
}

struct IdleActor;

impl Actor for IdleActor {
  fn receive(&mut self, _ctx: &mut ActorContext<'_>, _message: Message) -> Result<(), ActorError> {
    Ok(())
  }
}

type ScheduleHook = Box<dyn Fn(&mut ActorContext<'_>, ScheduledMessage) + Send + Sync>;

struct TimerActor {
  on_schedule: ScheduleHook,
}

impl Actor for TimerActor {
  fn receive(&mut self, ctx: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if let Some(trigger) = message.downcast_ref::<TriggerScheduling>() {
      (self.on_schedule)(ctx, ScheduledMessage(trigger.0.clone()));
    };
    Ok(())
  }
}

struct ChildActor;

impl Actor for ChildActor {
  fn receive(&mut self, ctx: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if message.downcast_ref::<&'static str>().is_some_and(|&text| text == "ping") {
      let parent = ctx.resolve_actor_ref(&ctx.self_ref().path().parent());
      parent.tell("pong", ctx.self_ref());
    };
    Ok(())
  }
}

struct DependentChild {
  parent: ActorRef,
}

impl Actor for DependentChild {
  fn receive(&mut self, ctx: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if message.downcast_ref::<&'static str>().is_some_and(|&text| text == "ping") {
      self.parent.tell("pong", ctx.self_ref());
    };
    Ok(())
  }
}

struct MockedChild;

impl Actor for MockedChild {
  fn receive(&mut self, ctx: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if message.downcast_ref::<&'static str>().is_some_and(|&text| text == "ping") {
      ctx.sender().tell("pong", ctx.self_ref());
    };
    Ok(())
  }
}

struct DependentParent {
  child_props: Props,
  probe: ActorRef,
  child: Option<ActorRef>,
}

impl Actor for DependentParent {
  fn pre_start(&mut self, ctx: &mut ActorContext<'_>) -> Result<(), ActorError> {
    self.child = Some(ctx.actor_of(self.child_props.clone(), "child").expect("spawn child"));
    Ok(())
  }

  fn receive(&mut self, ctx: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    let Some(&text) = message.downcast_ref::<&'static str>() else {
      return Ok(());
    };
    if text == "pingit" {
      if let Some(child) = &self.child {
        child.tell("ping", ctx.self_ref());
      }
    } else if text == "pong" {
      self.probe.tell("ponged", ctx.self_ref());
    };
    Ok(())
  }
}

struct FabricatedParent {
  proxy: ActorRef,
  child: Option<ActorRef>,
}

impl Actor for FabricatedParent {
  fn pre_start(&mut self, ctx: &mut ActorContext<'_>) -> Result<(), ActorError> {
    self.child = Some(ctx.actor_of(Props::new(|| ChildActor), "child").expect("spawn child"));
    Ok(())
  }

  fn receive(&mut self, ctx: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    let Some(child) = &self.child else {
      return Ok(());
    };
    if ctx.sender() == *child {
      self.proxy.tell(message, ctx.sender());
    } else {
      child.tell(message, ctx.sender());
    };
    Ok(())
  }
}

fn build_demo_fsm(context: &mut ActorContext<'_>) -> Fsm<i32, String> {
  let mut fsm = Fsm::new(context);
  fsm.start_with(1, String::new());
  fsm.when(1, |_ctx: &mut ActorContext<'_>, _view: &FsmView<i32>, event: &Message, _data: &String| {
    Ok(
      event
        .downcast_ref::<String>()
        .filter(|text| text.as_str() == "go")
        .map(|_| FsmState::goto(2).using(String::from("go"))),
    )
  });
  fsm.when(2, |_ctx: &mut ActorContext<'_>, _view: &FsmView<i32>, event: &Message, _data: &String| {
    Ok(
      event
        .downcast_ref::<String>()
        .filter(|text| text.as_str() == "back")
        .map(|_| FsmState::goto(1).using(String::from("back"))),
    )
  });
  fsm
}

#[test]
fn built_in_expect_methods_and_within() {
  let mut spec = FraktorSpec::new("classic-testkit-expect");
  let test_actor = spec.test_actor();
  let dead_letters = spec.system().dead_letters();

  test_actor.tell("hello", dead_letters.clone());
  test_actor.tell(42_i32, dead_letters.clone());
  let hello = spec.expect_msg("hello");
  assert_eq!(hello.downcast_ref::<&'static str>().copied(), Some("hello"));
  let number: i32 = spec.expect_msg_type();
  assert_eq!(number, 42);
  spec.test_kit_mut().expect_no_message(Duration::from_millis(20));

  test_actor.tell("receiveN-1", dead_letters.clone());
  test_actor.tell("receiveN-2", dead_letters);
  let batch = spec.test_kit_mut().receive_n(2, Duration::from_secs(1));
  assert_eq!(batch.len(), 2);

  let worker = spec.system_mut().actor_of(Props::new(WorkerActor::new));
  let sender = spec.test_actor();
  spec.within(Duration::from_millis(500), |spec| {
    worker.tell("some work", sender);
    spec.expect_msg("some result");
    spec.test_kit_mut().expect_no_message(Duration::from_millis(20));
  });

  spec.terminate();
}

#[test]
fn test_probe_fanout_custom_name_reply_forward_and_watch() {
  let mut spec = FraktorSpec::new("classic-testkit-probe");

  let mut probe1 = TestProbe::with_name(spec.system_mut(), "worker");
  let mut probe2 = TestProbe::with_name(spec.system_mut(), "aggregator");
  assert!(probe1.ref_handle().path().name().starts_with("worker"));
  assert!(probe2.ref_handle().path().name().starts_with("aggregator"));

  let echo = spec.system_mut().actor_of(Props::new(DoubleEcho::new));
  let dead_letters = spec.system().dead_letters();
  echo.tell((probe1.ref_handle(), probe2.ref_handle()), dead_letters.clone());
  echo.tell("hello", dead_letters.clone());
  probe1.expect_msg_within(Duration::from_millis(500), "hello");
  probe2.expect_msg_within(Duration::from_millis(500), "hello");

  // Probe reply to an ask future.
  let mut reply_probe = TestProbe::new(spec.system_mut());
  let future = reply_probe.ref_handle().ask_with_timeout("hello", Timeout::new(Duration::from_secs(2)));
  reply_probe.expect_msg_within(Duration::from_millis(500), "hello");
  reply_probe.last_message().sender().tell("world", reply_probe.ref_handle());
  spec.system_mut().run_until_idle();
  let answer = future.await_result(Duration::from_secs(2));
  assert_eq!(answer.downcast_ref::<&'static str>().copied(), Some("world"));

  // Probe forward between Source and Destination.
  let mut forward_probe = TestProbe::new(spec.system_mut());
  let mut result_probe = TestProbe::new(spec.system_mut());
  let source = {
    let target = forward_probe.ref_handle();
    spec.system_mut().actor_of(Props::new(move || SourceActor { target: target.clone() }))
  };
  let destination = {
    let reply_to = result_probe.ref_handle();
    spec.system_mut().actor_of(Props::new(move || DestinationActor { reply_to: reply_to.clone() }))
  };
  source.tell("start", dead_letters.clone());
  let work = forward_probe.expect_msg("work");
  let original_sender = forward_probe.last_message().sender().clone();
  destination.tell(work, original_sender);
  let forwarded_result: String = result_probe.expect_msg_type();
  assert_eq!(forwarded_result, "done:work");

  // Probe death watch.
  let target = spec.system_mut().actor_of(Props::new(|| IdleActor));
  let mut watch_probe = TestProbe::new(spec.system_mut());
  watch_probe.watch(&target);
  target.tell(PoisonPill, dead_letters);
  let terminated = watch_probe.expect_msg_terminated_within(Duration::from_secs(2));
  assert_eq!(*terminated.target(), target);

  spec.terminate();
}

#[test]
fn test_actor_ref_and_test_fsm_ref() {
  let mut spec = FraktorSpec::new("classic-testkit-refs");

  // TestActorRef: direct receive and underlying state snapshot.
  let actor_ref = TestActorRef::new(spec.system_mut(), WorkerActor::new);
  let reply_to = spec.test_actor();
  actor_ref.receive_with_sender(Say42, reply_to);
  assert_eq!(spec.expect_msg_type::<i32>(), 42);
  assert_eq!(actor_ref.underlying_snapshot::<usize>(), 1);

  // TestFsmRef: transitions, set_state, and timers.
  let fsm = TestFsmRef::new(spec.system_mut(), build_demo_fsm);
  assert_eq!(fsm.state_name(), 1);
  assert_eq!(fsm.state_data(), "");

  fsm.tell(String::from("go"), spec.system().dead_letters());
  spec.system_mut().run_until_idle();
  assert_eq!(fsm.state_name(), 2);
  assert_eq!(fsm.state_data(), "go");

  fsm.set_state(Some(1), None, None);
  assert_eq!(fsm.state_name(), 1);

  assert!(!fsm.is_timer_active("test"));
  fsm.start_timer_with_fixed_delay("test", Message::new(12_i32), Duration::from_secs(10));
  assert!(fsm.is_timer_active("test"));
  fsm.cancel_timer("test");
  assert!(!fsm.is_timer_active("test"));

  spec.terminate();
}

#[test]
fn timer_seam_and_event_filter_intercept() {
  let mut spec = FraktorSpec::new("classic-testkit-timer-filter");

  // Timer test via an injected scheduling seam.
  let mut probe = TestProbe::new(spec.system_mut());
  let sink = probe.ref_handle();
  let timer_actor = spec.system_mut().actor_of(Props::new(move || {
    let sink = sink.clone();
    TimerActor {
      on_schedule: Box::new(move |ctx, msg| {
        sink.tell(msg, ctx.self_ref());
      }),
    }
  }));
  timer_actor.tell(TriggerScheduling(String::from("abc")), spec.system().dead_letters());
  let scheduled: ScheduledMessage = probe.expect_msg_type();
  assert_eq!(scheduled, ScheduledMessage(String::from("abc")));

  // EventFilter intercepting ActorKilledError on Kill.
  let victim = spec.system_mut().actor_of(Props::new(|| IdleActor));
  let dead_letters = spec.system().dead_letters();
  let filter = EventFilter::of::<ActorKilledError>().with_occurrences(1);
  spec.intercept(&filter, |_spec| {
    victim.tell(Kill, dead_letters);
  });

  spec.terminate();
}

#[test]
fn parent_child_testing_patterns() {
  let mut spec = FraktorSpec::new("classic-testkit-parent-child");

  // DependentChild tested without its real parent.
  let mut child_probe = TestProbe::new(spec.system_mut());
  let parent_ref = child_probe.ref_handle();
  let dep_child = spec.system_mut().actor_of(Props::new(move || DependentChild { parent: parent_ref.clone() }));
  child_probe.send(&dep_child, "ping");
  child_probe.expect_msg("pong");

  // DependentParent tested with a mocked child Props.
  let mut parent_probe = TestProbe::new(spec.system_mut());
  let probe_ref = parent_probe.ref_handle();
  let dep_parent = spec.system_mut().actor_of(Props::new(move || DependentParent {
    child_props: Props::new(|| MockedChild),
    probe: probe_ref.clone(),
    child: None,
  }));
  parent_probe.send(&dep_parent, "pingit");
  parent_probe.expect_msg("ponged");

  // TestProbe serving directly as parent via child_actor_of.
  let mut probe_parent = TestProbe::new(spec.system_mut());
  let child = probe_parent.child_actor_of(Props::new(|| ChildActor));
  probe_parent.send(&child, "ping");
  probe_parent.expect_msg("pong");

  // Fabricated parent forwarding messages between proxy probe and real Child.
  let mut proxy = TestProbe::new(spec.system_mut());
  let proxy_ref = proxy.ref_handle();
  let fabricated =
    spec.system_mut().actor_of(Props::new(move || FabricatedParent { proxy: proxy_ref.clone(), child: None }));
  proxy.send(&fabricated, "ping");
  proxy.expect_msg("pong");

  spec.terminate();
}
