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

//! Real-system (`ActorTestKit`) tests for `ActorContext` methods that are
//! otherwise only reached indirectly, through stash or timer helpers (#2039) or
//! through a helper of their test (#2164).

use std::{
  any::Any,
  collections::BTreeMap,
  io,
  panic::{self, AssertUnwindSafe},
  sync::{
    atomic::{AtomicUsize, Ordering},
    mpsc, Arc,
  },
  time::Duration,
};

use crate::support::{dispatchers, setup, thread_name};
use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_domain::actor::Address;
use fraktor_actor_kernel::kernel::{
  actor::{
    actor_ref::ActorRef as ClassicActorRef,
    setup::{ActorProtocol, ActorSystemSetup, BootstrapSetup, Setup},
    supervision::ActorError,
    Actor, ActorContext as ClassicActorContext, Props as ClassicProps, UnhandledMessage,
  },
  dispatch::DEFAULT_DISPATCHER_ID,
  event::EventClass,
  executor::ShardBoundary,
  message::Message,
};
use fraktor_actor_typed_kernel::{
  actor_ref::ActorRef,
  adapter::typed::TypedActorRefOps,
  behavior::{
    poison_pill::{PoisonPill, PoisonPillInterceptor},
    Behavior, Behaviors, Signal,
  },
  props::{DispatcherSelector, Props},
};
use fraktor_testkit_typed::{
  actor_test_kit::ActorTestKit, behavior_test_kit::ActorSystemStub, logging_test_kit::LoggingTestKit,
};

#[derive(Clone, Debug, PartialEq, Eq)]
enum TimerMsg {
  Start(ActorRef<String>),
  Tick(ActorRef<String>),
}

#[test]
fn current_behavior_returns_alive_behavior_in_real_system() {
  let mut kit = ActorTestKit::new("ActorContextCurrentBehaviorRealSystem");
  let probe = kit.create_test_probe::<bool>();

  let actor = kit.spawn(Behaviors::receive(|ctx, reply_to: ActorRef<bool>| {
    let alive = ctx.current_behavior().is_alive();
    reply_to.tell(alive);
    Behaviors::same()
  }));

  actor.tell(probe.actor_ref().clone());
  assert!(probe.expect_message(true));
  kit.shutdown_test_kit();
}

#[test]
fn on_unhandled_publishes_unhandled_message_to_event_stream_in_real_system() {
  let mut kit = ActorTestKit::new("ActorContextOnUnhandledRealSystem");
  let probe = kit.create_test_probe::<String>();
  let probe_ref = probe.actor_ref().clone();

  let weak = kit.system().classic().downgrade();
  let subscriber = weak.function_ref("unhandled-subscriber", move |_: Option<&ClassicActorRef>, message: Message| {
    if message.downcast_ref::<UnhandledMessage>().is_some() {
      probe_ref.tell("unhandled".to_owned());
    }
  });
  let event_stream = kit.system().classic().event_stream();
  event_stream.subscribe(Some(subscriber.clone()), EventClass::of::<UnhandledMessage>());

  let actor = kit.spawn(Behaviors::receive(|ctx, message: String| {
    ctx.on_unhandled(message);
    Behaviors::same()
  }));

  actor.tell("dropped".to_owned());
  assert_eq!(probe.expect_message("unhandled".to_owned()), "unhandled");
  event_stream.unsubscribe_all(Some(subscriber));
  kit.shutdown_test_kit();
}

#[test]
fn send_to_dead_letters_delivers_dead_letter_in_real_system() {
  let mut kit = ActorTestKit::new("ActorContextSendToDeadLettersRealSystem");
  let dead_letters = kit.create_dead_letter_probe();

  let actor = kit.spawn(Behaviors::receive(|ctx, message: String| {
    ctx.send_to_dead_letters(message);
    Behaviors::same()
  }));

  actor.tell("lost".to_owned());
  let letter = dead_letters.receive_message();
  assert_eq!(letter.sender(), &kit.system().classic().dead_letters());
  assert_eq!(letter.recipient(), &actor.to_classic().expect("real system actor has a classic ref"));
  kit.shutdown_test_kit();
}

/// The actor drops the message once the function has returned (#3919).
#[test]
fn discard_message_drops_the_message_behind_the_function_in_real_system() {
  struct Tracked(mpsc::Sender<&'static str>);

  impl Drop for Tracked {
    fn drop(&mut self) {
      self.0.send("dropped").expect("the test listens");
    }
  }

  let mut kit = ActorTestKit::new("ActorContextDiscardMessageRealSystem");
  let (events, seen) = mpsc::channel();
  let actor = kit.spawn(Behaviors::receive(|ctx, message: Tracked| {
    let events = message.0.clone();
    ctx.discard_message(message);
    events.send("returning").expect("the test listens");
    Behaviors::same()
  }));

  actor.tell(Tracked(events));
  kit.system().classic().downgrade().run_until_idle();
  assert_eq!(seen.try_iter().collect::<Vec<_>>(), ["returning", "dropped"]);
  kit.shutdown_test_kit();
}

// `StashBufferImpl.scala:255-261`: stashed messages remaining when unstash
// stops the actor are sent to dead letters with `dead_letters` as sender and
// `self` as recipient.
#[test]
fn stash_remainder_dead_letter_uses_dead_letters_as_sender() {
  let mut kit = ActorTestKit::new("StashRemainderDeadLetterSender");
  let dead_letters = kit.create_dead_letter_probe();

  let actor = kit.spawn(Behaviors::with_stash(4, |stash| {
    Behaviors::receive(move |ctx, message: String| {
      if message == "go" {
        stash.unstash_all(ctx, Behaviors::receive_message(|_: String| Behaviors::stopped()))
      } else {
        stash.stash(message);
        Behaviors::same()
      }
    })
  }));

  actor.tell("first".to_owned());
  actor.tell("second".to_owned());
  actor.tell("go".to_owned());
  let letter = dead_letters.receive_message();
  assert_eq!(letter.sender(), &kit.system().classic().dead_letters());
  assert_eq!(letter.recipient(), &actor.to_classic().expect("real system actor has a classic ref"));
  assert_eq!(letter.with_message(|msg: &String| msg.clone()), Some("second".to_owned()));
  kit.shutdown_test_kit();
}

#[test]
fn keep_and_forget_behavior_on_failure_tracks_outermost_slot_in_real_system() {
  let mut kit = ActorTestKit::new("ActorContextFailureBehaviorSlotRealSystem");
  let probe = kit.create_test_probe::<(bool, bool, bool)>();

  let actor = kit.spawn(Behaviors::receive(|ctx, reply_to: ActorRef<(bool, bool, bool)>| {
    let current = ctx.current_behavior();
    let first = ctx.keep_behavior_on_failure(&current);
    let second = ctx.keep_behavior_on_failure(&current);
    ctx.forget_behavior_on_failure();
    let after_forget = ctx.keep_behavior_on_failure(&current);
    ctx.forget_behavior_on_failure();
    reply_to.tell((first, second, after_forget));
    Behaviors::same()
  }));

  actor.tell(probe.actor_ref().clone());
  assert_eq!(probe.expect_message((true, false, true)), (true, false, true));
  kit.shutdown_test_kit();
}

#[test]
fn execution_context_below_a_transformer_is_the_dispatcher_of_the_actor() {
  let mut kit = ActorTestKit::with_setup("ActorContextExecutionContextRealSystem", setup(dispatchers()));
  let probe = kit.create_test_probe::<String>();
  let below: Behavior<ActorRef<String>> = Behaviors::receive(|ctx, reply_to: ActorRef<String>| {
    ctx
      .execution_context()
      .execute(Box::new(move || reply_to.tell(thread_name())))
      .expect("the executor takes the task");
    Behaviors::same()
  });
  let behavior = below.transform_messages(|(reply_to,): (ActorRef<String>,)| Some(reply_to));
  let actor = kit.spawn_with_props(behavior, DispatcherSelector::blocking());

  actor.tell((probe.actor_ref().clone(),));
  let thread = probe.receive_message();
  let expected = "ActorContextExecutionContextRealSystem-pekko.actor.default-blocking-io-dispatcher-";
  assert!(thread.starts_with(expected), "unexpected thread: {thread}");
  kit.shutdown_test_kit();
}

#[test]
fn timer_scheduler_fires_scheduled_message_in_real_system() {
  let mut kit = ActorTestKit::new("ActorContextTimerSchedulerRealSystem");
  let probe = kit.create_test_probe::<String>();

  let actor = kit.spawn(Behaviors::receive(|ctx, message: TimerMsg| match message {
    | TimerMsg::Start(reply_to) => {
      ctx
        .timer_scheduler()
        .start_single_timer("tick", TimerMsg::Tick(reply_to), Duration::from_millis(10))
        .expect("the scheduler takes the timer");
      Behaviors::same()
    },
    | TimerMsg::Tick(reply_to) => {
      reply_to.tell("ticked".to_owned());
      Behaviors::same()
    },
  }));

  actor.tell(TimerMsg::Start(probe.actor_ref().clone()));
  assert_eq!(probe.expect_message("ticked".to_owned()), "ticked");
  kit.shutdown_test_kit();
}

#[test]
fn system_exposes_name_address_and_guardian_path_in_real_system() {
  let mut kit = ActorTestKit::new("ActorContextSystemRealSystem");
  let probe = kit.create_test_probe::<(String, Address, String, bool)>();

  let actor = kit.spawn(Behaviors::receive(|ctx, reply_to: ActorRef<(String, Address, String, bool)>| {
    let sys = ctx.system();
    reply_to.tell((
      sys.name().to_owned(),
      sys.address().clone(),
      sys.path().to_string_without_address(),
      sys.is_terminated(),
    ));
    Behaviors::same()
  }));

  actor.tell(probe.actor_ref().clone());
  let (name, address, guardian_path, terminated) = probe.receive_message();
  assert_eq!(name, "ActorContextSystemRealSystem");
  assert_eq!(address, Address::new("fraktor", "ActorContextSystemRealSystem"));
  assert_eq!(guardian_path, "/user");
  assert!(!terminated);
  kit.shutdown_test_kit();
}

/// A configuration of the test that names the user of the process.
#[derive(Debug)]
struct Owner(String);

impl Setup for Owner {}

/// Answers with the name of the system and the owner that its settings hold, and hands a child on.
fn settings_reader() -> Behavior<(ActorRef<(String, String)>, u8)> {
  Behaviors::receive(|ctx, (reply_to, generations): (ActorRef<(String, String)>, u8)| {
    if generations > 0 {
      ctx.spawn_anonymous(settings_reader()).tell((reply_to, generations - 1));
      return Behaviors::same();
    }
    let settings = ctx.system().settings();
    let owner = settings.setup().get::<Owner>().expect("the setup holds the owner");
    reply_to.tell((settings.name().to_owned(), owner.0.clone()));
    Behaviors::same()
  })
}

#[test]
fn system_exposes_its_settings_to_an_actor_and_its_child_in_real_system() {
  let setup = ActorSystemSetup::empty().with_setup(Owner("somebody".to_owned()));
  let mut kit = ActorTestKit::with_setup("ActorContextSettingsRealSystem", setup);
  let probe = kit.create_test_probe::<(String, String)>();
  let actor = kit.spawn(settings_reader());

  for generations in [0, 1] {
    actor.tell((probe.actor_ref().clone(), generations));
    probe.expect_message(("ActorContextSettingsRealSystem".to_owned(), "somebody".to_owned()));
  }
  kit.shutdown_test_kit();
}

#[test]
fn settings_of_a_stub_hide_the_user_of_the_process_in_their_text() {
  let user_name = ChannelBoundary::new().user_name().expect("the platform of the test names its user");
  let stub =
    ActorSystemStub::with_setup("StubSettings", ActorSystemSetup::empty().with_setup(Owner(user_name.clone())));

  let settings = stub.settings();
  assert_eq!(settings.name(), "StubSettings");
  assert_eq!(settings.setup().get::<Owner>().map(|owner| &owner.0), Some(&user_name));
  let text = settings.to_string();
  assert!(text.contains("Owner(\"<username>\")"), "{text}");
}

#[test]
fn typed_system_and_stub_honor_pekko_protocol_override() {
  let setup = ActorSystemSetup::empty().with_setup(BootstrapSetup::new().with_protocol(ActorProtocol::Pekko));
  let mut kit = ActorTestKit::with_setup("ActorContextSystemPekkoOverride", setup);
  let probe = kit.create_test_probe::<Address>();

  let actor = kit.spawn(Behaviors::receive(|ctx, reply_to: ActorRef<Address>| {
    reply_to.tell(ctx.system().address().clone());
    Behaviors::same()
  }));

  actor.tell(probe.actor_ref().clone());
  let address = probe.receive_message();
  assert_eq!(address, Address::new("pekko", "ActorContextSystemPekkoOverride"));
  assert_eq!(kit.system().path().to_string(), "pekko://ActorContextSystemPekkoOverride/user");
  kit.shutdown_test_kit();

  let stub = ActorSystemStub::with_protocol("StubPekko", ActorProtocol::Pekko);
  assert_eq!(stub.address(), &Address::new("pekko", "StubPekko"));
  assert_eq!(stub.path().to_string(), "pekko://StubPekko/user");
}

#[test]
fn spawn_with_props_and_spawn_anonymous_with_props_start_children_in_real_system() {
  let mut kit = ActorTestKit::new("ActorContextSpawnWithPropsRealSystem");
  let probe = kit.create_test_probe::<String>();

  let parent = kit.spawn(Behaviors::receive(|ctx, reply_to: ActorRef<String>| {
    let named_props = Props::empty().with_dispatcher_from_config(DEFAULT_DISPATCHER_ID);
    let anon_props = Props::empty().with_dispatcher_same_as_parent();
    let named = ctx.spawn_with_props(
      Behaviors::receive_message(|(label, out): (String, ActorRef<String>)| {
        out.tell(label);
        Behaviors::same()
      }),
      "named-with-props",
      named_props,
    );
    let anon = ctx.spawn_anonymous_with_props(
      Behaviors::receive_message(|(label, out): (String, ActorRef<String>)| {
        out.tell(label);
        Behaviors::same()
      }),
      anon_props,
    );
    named.tell(("named".to_owned(), reply_to.clone()));
    anon.tell(("anon".to_owned(), reply_to));
    Behaviors::same()
  }));

  parent.tell(probe.actor_ref().clone());
  let mut got = vec![probe.receive_message(), probe.receive_message()];
  got.sort();
  assert_eq!(got, vec!["anon".to_owned(), "named".to_owned()]);
  kit.shutdown_test_kit();
}

#[test]
fn spawn_with_props_refuses_unknown_dispatcher_in_real_system() {
  let mut kit = ActorTestKit::new("ActorContextUnknownDispatcherRealSystem");
  let probe = kit.create_test_probe::<bool>();

  let parent = kit.spawn(Behaviors::receive(|ctx, reply_to: ActorRef<bool>| {
    let bad_props = Props::from(DispatcherSelector::from_config("nonexistent-dispatcher"));
    let outcome = panic::catch_unwind(AssertUnwindSafe(|| {
      let _ = ctx.spawn_with_props(Behaviors::empty::<()>(), "bad-child", bad_props);
    }));
    reply_to.tell(outcome.is_err());
    Behaviors::same()
  }));

  parent.tell(probe.actor_ref().clone());
  assert!(probe.expect_message(true), "unknown dispatcher config path must be refused at spawn");
  kit.shutdown_test_kit();
}

// ComposedStoppingBehavior (ActorAdapter.scala:346-365) runs the stop callback
// only after the previous behavior handled PostStop without failing.
#[test]
fn stop_callback_is_skipped_when_the_previous_post_stop_fails() {
  let kit = ActorTestKit::new("StopCallbackAfterFailedPostStop");
  let probe = kit.create_test_probe::<String>();
  let calls = Arc::new(AtomicUsize::new(0));
  let counter = Arc::clone(&calls);
  let actor = kit.spawn(Behaviors::try_receive_with_signal(
    move |_, _: String| {
      let counter = Arc::clone(&counter);
      Ok(Behaviors::stopped_with_post_stop(move || {
        counter.fetch_add(1, Ordering::SeqCst);
      }))
    },
    |_, signal| match signal {
      | Signal::PostStop => Err(ActorError::custom("post-stop failed")),
      | _ => Ok(Behaviors::same()),
    },
  ));
  actor.tell(String::from("stop"));
  probe.expect_terminated(&actor);
  assert_eq!(calls.load(Ordering::SeqCst), 0, "the stop callback ran after PostStop failed");
}

// An initially stopped actor runs its stop callback once (Behavior.scala:309-311).
#[test]
fn initially_stopped_actor_runs_its_stop_callback_once() {
  let kit = ActorTestKit::new("InitiallyStoppedCallbackOnce");
  let probe = kit.create_test_probe::<String>();
  let calls = Arc::new(AtomicUsize::new(0));
  let counter = Arc::clone(&calls);
  let actor = kit.spawn(Behaviors::stopped_with_post_stop::<String, _>(move || {
    counter.fetch_add(1, Ordering::SeqCst);
  }));
  probe.expect_terminated(&actor);
  assert_eq!(calls.load(Ordering::SeqCst), 1);
}

// ActorAdapter.aroundReceive (ActorAdapter.scala:117-118) takes PoisonPill as a
// signal before any protocol message, whatever the protocol type is.
#[test]
fn poison_pill_is_a_signal_for_any_protocol() {
  let kit = ActorTestKit::new("PoisonPillAnyProtocol");
  let probe = kit.create_test_probe::<String>();
  let any = kit.spawn(Behaviors::intercept(
    PoisonPillInterceptor::<Box<dyn Any + Send>>::new,
    Behaviors::receive_message(|_: Box<dyn Any + Send>| Behaviors::same()),
  ));
  any.unsafe_upcast::<PoisonPill>().tell(PoisonPill);
  probe.expect_terminated(&any);
  let pills = kit.spawn(Behaviors::intercept(
    PoisonPillInterceptor::<PoisonPill>::new,
    Behaviors::receive_message(|_: PoisonPill| Behaviors::same()),
  ));
  pills.tell(PoisonPill);
  probe.expect_terminated(&pills);
}

// WithMdcBehaviorInterceptor.aroundStart (WithMdcBehaviorInterceptor.scala:51-81)
// removes nested MDC interceptors, so the outermost one wins.
#[test]
fn outermost_with_mdc_wins_at_start() {
  let kit = ActorTestKit::new("OutermostWithMdc");
  let scope = |name: &str| BTreeMap::from([(String::from("scope"), String::from(name))]);
  let inner = Behaviors::with_mdc(
    scope("inner"),
    |_: &String| BTreeMap::new(),
    Behaviors::receive(|ctx, _: String| {
      ctx.log().info("mdc-nesting");
      Behaviors::same()
    }),
  );
  let actor = kit.spawn(Behaviors::with_mdc(scope("outer"), |_: &String| BTreeMap::new(), inner));
  LoggingTestKit::info("mdc-nesting").with_mdc(scope("outer")).expect(kit.system(), || {
    actor.tell(String::from("log"));
  });
}

// WithMdcBehaviorInterceptor.setMdcValues (WithMdcBehaviorInterceptor.scala:107-114)
// adds its keys to the MDC, so a setup inside a nested `with_mdc` logs both.
#[test]
fn nested_with_mdc_adds_its_keys_to_the_outer_ones_at_start() {
  let kit = ActorTestKit::new("NestedWithMdcStart");
  let entry = |key: &str| BTreeMap::from([(String::from(key), String::from("v"))]);
  let setup = Behaviors::setup(|ctx| {
    ctx.log().info("mdc-start");
    Behaviors::receive_message(|_: String| Behaviors::same())
  });
  let inner = Behaviors::with_mdc(entry("inner"), |_: &String| BTreeMap::new(), setup);
  let both = BTreeMap::from([(String::from("outer"), String::from("v")), (String::from("inner"), String::from("v"))]);
  LoggingTestKit::info("mdc-start").with_mdc(both).expect(kit.system(), || {
    kit.spawn(Behaviors::with_mdc(entry("outer"), |_: &String| BTreeMap::new(), inner));
  });
}

// ActorAdapter.aroundReceive (ActorAdapter.scala:117-118) takes a raw classic
// PoisonPill as a signal too, not only one sent through the typed reference.
#[test]
fn raw_classic_poison_pill_is_a_signal() {
  let kit = ActorTestKit::new("RawClassicPoisonPill");
  let probe = kit.create_test_probe::<String>();
  let actor = kit.spawn(Behaviors::intercept(
    PoisonPillInterceptor::<PoisonPill>::new,
    Behaviors::receive_message(|_: PoisonPill| Behaviors::same()),
  ));
  let classic = actor.classic_ref().expect("a local actor");
  classic.tell(PoisonPill, classic.no_sender());
  probe.expect_terminated(&actor);
}

#[test]
fn child_finds_only_a_child_with_that_name_in_real_system() {
  let kit = ActorTestKit::new("ActorContextChildRealSystem");
  let probe = kit.create_test_probe::<(bool, bool)>();
  let parent = kit.spawn(Behaviors::receive(|ctx, reply_to: ActorRef<(bool, bool)>| {
    let named = ctx.spawn(Behaviors::empty::<()>(), "named");
    let found = ctx.child("named").is_some_and(|child| child.path() == named.path());
    reply_to.tell((found, ctx.child("other").is_some()));
    Behaviors::same()
  }));
  parent.tell(probe.actor_ref().clone());
  probe.expect_message((true, false));
}

#[test]
fn spawn_message_adapter_named_adapts_under_its_name_in_real_system() {
  let kit = ActorTestKit::new("ActorContextNamedAdapterRealSystem");
  let adapters = kit.create_test_probe::<ActorRef<u32>>();
  let adapted = kit.create_test_probe::<String>();
  let (adapters_ref, adapted_ref) = (adapters.actor_ref().clone(), adapted.actor_ref().clone());
  kit.spawn(Behaviors::setup(move |ctx| {
    adapters_ref.tell(ctx.spawn_message_adapter_named(|number: u32| format!("adapted {number}"), "numbers"));
    let adapted_ref = adapted_ref.clone();
    Behaviors::receive_message(move |text: String| {
      adapted_ref.tell(text);
      Behaviors::same()
    })
  }));
  let adapter = adapters.receive_message();
  assert!(adapter.path().name().contains("numbers"), "adapter path name `{}`", adapter.path().name());
  adapter.tell(7);
  adapted.expect_message("adapted 7".to_owned());
}

#[test]
fn classic_actor_of_starts_a_named_classic_child_in_real_system() {
  struct Forwards(ActorRef<String>);
  impl Actor for Forwards {
    fn receive(&mut self, _: &mut ClassicActorContext<'_>, message: Message) -> Result<(), ActorError> {
      if let Some(text) = message.downcast_ref::<String>() {
        self.0.tell(text.clone());
      }
      Ok(())
    }
  }
  let kit = ActorTestKit::new("ActorContextClassicActorOfRealSystem");
  let probe = kit.create_test_probe::<String>();
  let probe_ref = probe.actor_ref().clone();
  let parent = kit.spawn(Behaviors::receive(move |ctx, text: String| {
    let forwards_to = probe_ref.clone();
    let props = ClassicProps::new(move || Forwards(forwards_to.clone()));
    let child = ctx.classic_actor_of(props, Some("forwards")).expect("a kernel actor runs the behavior");
    let child = child.expect("the name is free");
    probe_ref.tell(child.path().to_string());
    child.tell(text, child.no_sender());
    Behaviors::same()
  }));
  parent.tell("hello".to_owned());
  probe.expect_message(format!("{}/forwards", parent.path()));
  probe.expect_message("hello".to_owned());
}

#[test]
fn lend_classic_lends_the_context_of_the_actor_in_real_system() {
  let kit = ActorTestKit::new("ActorContextLendClassicRealSystem");
  let probe = kit.create_test_probe::<(bool, String)>();
  let actor = kit.spawn(Behaviors::receive(|ctx, reply_to: ActorRef<(bool, String)>| {
    let mut lent_by = String::new();
    let was_lent = ctx.lend_classic(&mut |classic| lent_by = classic.self_ref().path().to_string());
    reply_to.tell((was_lent, lent_by));
    Behaviors::same()
  }));
  actor.tell(probe.actor_ref().clone());
  probe.expect_message((true, actor.path().to_string()));
}

// `io::Error` has no `PartialEq`, so `watch_with` does not take this message.
#[test]
fn watch_with_any_delivers_its_message_when_the_watched_actor_stops_in_real_system() {
  enum Watch {
    Start(ActorRef<()>),
    Gone(io::Error),
  }
  let kit = ActorTestKit::new("ActorContextWatchWithAnyRealSystem");
  let probe = kit.create_test_probe::<String>();
  let probe_ref = probe.actor_ref().clone();
  let watched = kit.spawn(Behaviors::receive_message(|()| Behaviors::stopped()));
  let watcher = kit.spawn(Behaviors::receive(move |ctx, message| match message {
    | Watch::Start(watched) => {
      ctx.watch_with_any(&watched, Watch::Gone(io::Error::other("watched is gone")));
      watched.tell(());
      Behaviors::same()
    },
    | Watch::Gone(error) => {
      probe_ref.tell(error.to_string());
      Behaviors::same()
    },
  }));
  watcher.tell(Watch::Start(watched));
  probe.expect_message("watched is gone".to_owned());
}
