// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2017-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Replays the runs of `crates/actor-typed/kernel/specs/interface/typed_try_receive_result_contract.qnt`
//! directly against real `fraktor-actor-typed-kernel` behaviors, interceptors, and
//! `ActorAdapter` (#2195).

use std::sync::{
  atomic::{AtomicBool, AtomicUsize, Ordering},
  Arc,
};

use fraktor_actor_kernel::kernel::{
  actor::{
    actor_ref::ActorRef as ClassicActorRef,
    logging::{Error as ErrorEvent, LogEvent},
    supervision::{ActorError, Directive, RestartWindow, SupervisorStrategy},
    Actor, ActorContext as ClassicActorContext, Kill, Props as ClassicProps,
  },
  event::EventClass,
  message::Message,
};
use fraktor_actor_typed_kernel::{
  adapter::classic::ClassicActorContextOps,
  behavior::{Behavior, BehaviorInterceptor, Behaviors, PartialReceive, ReceiveTarget, Signal, SignalTarget},
  context::ActorContext,
  props::Props,
};
use fraktor_testkit_typed::{actor_test_kit::ActorTestKit, behavior_test_kit::BehaviorTestKit};
use serde::Deserialize;

#[derive(Clone, Debug, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "camelCase")]
struct Observed {
  phase: String,
  start_failed: bool,
  receive_failed: bool,
  signal_err: bool,
  propagated_err: bool,
}

#[derive(Deserialize)]
struct Row {
  action: String,
  #[serde(flatten)]
  state: Observed,
}

#[derive(Debug)]
struct Diverged {
  step: String,
  model: Observed,
  actor: Observed,
}

struct ForwardingInterceptor;

impl<T: Send + 'static> BehaviorInterceptor<T> for ForwardingInterceptor {
  fn around_receive(
    &self,
    ctx: &mut dyn ActorContext<T>,
    message: T,
    target: &ReceiveTarget<'_, T>,
  ) -> Result<PartialReceive<T>, ActorError> {
    target.apply(ctx, message)
  }

  fn around_signal(
    &self,
    ctx: &mut dyn ActorContext<T>,
    signal: &Signal,
    target: &SignalTarget<'_, T>,
  ) -> Result<Behavior<T>, ActorError> {
    target.apply(ctx, signal)
  }
}

struct ClassicRestarter {
  behavior: Behavior<&'static str>,
  sibling: Option<ClassicActorRef>,
}

impl Actor for ClassicRestarter {
  fn pre_start(&mut self, context: &mut ClassicActorContext<'_>) -> Result<(), ActorError> {
    let child = self.behavior.clone();
    let parent = Behaviors::receive(move |context, (): ()| {
      let _child = context.spawn_anonymous(child.clone());
      Behaviors::ignore()
    });
    context.spawn_anonymous(parent, &Props::empty()).tell(());
    self.sibling = Some(context.actor_of_anonymous(ClassicProps::empty()));
    Ok(())
  }

  fn receive(&mut self, _context: &mut ClassicActorContext<'_>, _message: Message) -> Result<(), ActorError> {
    let sibling = self.sibling.as_ref().expect("the sibling has started");
    sibling.tell(Kill, sibling.no_sender());
    Ok(())
  }

  fn supervisor_strategy(&self) -> SupervisorStrategy {
    SupervisorStrategy::all_for_one(1, RestartWindow::Unbounded).with_decider(|_, _| Directive::Restart)
  }
}

fn restart_from_classic(kit: &ActorTestKit, behavior: Behavior<&'static str>) {
  let system = kit.system().classic().downgrade();
  let props = ClassicProps::new(move || ClassicRestarter { behavior: behavior.clone(), sibling: None });
  let parent = system.system_actor_of(props, "classic-restarter").expect("the classic parent starts");
  system.run_until_idle();
  // The sibling's failure restarts the typed parent. The classic restart
  // recreates its surviving typed child, whose PreRestart error reaches the kernel.
  parent.tell((), parent.no_sender());
  system.run_until_idle();
}

fn runs(json: &str) -> Vec<(String, Vec<Row>)> {
  let runs: serde_json::Map<String, serde_json::Value> = serde_json::from_str(json).expect("fixture decodes");
  runs.into_iter().map(|(run, rows)| (run, serde_json::from_value(rows).expect("rows decode"))).collect()
}

fn replay(rows: Vec<Row>) -> Result<(), Box<Diverged>> {
  assert_eq!(rows.first().map(|r| r.action.as_str()), Some("init"));
  let fail_on_post_stop = rows.iter().any(|r| r.action == "postStopErr");
  let fail_on_pre_restart = rows.iter().any(|r| r.action == "preRestartErr");

  let mut state = Observed {
    phase: String::from("Deferred"),
    start_failed: false,
    receive_failed: false,
    signal_err: false,
    propagated_err: false,
  };
  let mut stub = BehaviorTestKit::new(Behaviors::ignore::<&'static str>());
  let mut active_behavior: Option<Behavior<&'static str>> = None;

  for row in &rows {
    match row.action.as_str() {
      | "init" => {},
      | "startOk" => {
        let post_err = fail_on_post_stop;
        let restart_err = fail_on_pre_restart;
        let deferred = Behaviors::intercept(
          || ForwardingInterceptor,
          Behaviors::try_setup::<&'static str, _>(move |_ctx| {
            Ok(Behaviors::try_receive_with_signal(
              move |_ctx, msg| {
                if msg == "err" {
                  Err(ActorError::custom("receive_err"))
                } else {
                  Ok(Behaviors::same())
                }
              },
              move |_ctx, signal| match signal {
                | Signal::PostStop if post_err => Err(ActorError::custom("post_stop_err")),
                | Signal::PreRestart if restart_err => Err(ActorError::custom("pre_restart_err")),
                | _ => Ok(Behaviors::same()),
              },
            ))
          }),
        );
        let started = deferred.start(stub.context_mut()).expect("startOk succeeds");
        active_behavior = Some(started);
        state.phase = String::from("Running");
      },
      | "startErr" => {
        let deferred = Behaviors::intercept(
          || ForwardingInterceptor,
          Behaviors::try_setup::<&'static str, _>(|_ctx| Err(ActorError::custom("start_err"))),
        );
        let outcome = deferred.start(stub.context_mut());
        assert!(outcome.is_err(), "startErr must return Err(ActorError)");
        state.phase = String::from("Stopped");
        state.start_failed = true;
        state.propagated_err = true;
      },
      | "receiveOk" => {
        let current = active_behavior.as_ref().expect("started behavior");
        let next = current.interpret_message(stub.context_mut(), "ok").expect("receiveOk succeeds").into_behavior();
        let canonical = next.canonicalize(current, stub.context_mut()).expect("canonicalize succeeds");
        active_behavior = Some(canonical);
      },
      | "receiveErr" => {
        let current = active_behavior.as_ref().expect("started behavior");
        let outcome = current.interpret_message(stub.context_mut(), "err");
        state.receive_failed = true;
        state.propagated_err = outcome.is_err();
      },
      | "postStopOk" | "postStopErr" | "preRestartErr" => {
        let is_restart = row.action == "preRestartErr";
        let signal = if is_restart { Signal::PreRestart } else { Signal::PostStop };
        let current = active_behavior.as_ref().expect("started behavior");
        let sig_outcome = current.interpret_signal(stub.context_mut(), &signal);

        // Drive real ActorAdapter in ActorTestKit and observe real lifecycle
        // signal delivery, termination/restart completion, and ErrorEvent
        // publication on EventStream rather than hardcoding `Stopped`.
        let pre_restart_count = Arc::new(AtomicUsize::new(0));
        let post_stop_count = Arc::new(AtomicUsize::new(0));
        let error_event_seen = Arc::new(AtomicBool::new(false));
        let pre_flag = Arc::clone(&pre_restart_count);
        let post_flag = Arc::clone(&post_stop_count);
        let err_flag = Arc::clone(&error_event_seen);
        let err_on_stop = row.action == "postStopErr";
        let mut kit = ActorTestKit::new("TypedTryReceiveMbtAdapter");
        let weak = kit.system().classic().downgrade();
        let err_sub = weak.function_ref("mbt-err-sub", move |_: Option<&ClassicActorRef>, msg: Message| {
          if let Some(ev) = msg.downcast_ref::<ErrorEvent>() {
            let expected = if is_restart {
              ev.cause_name() == Some("PreRestartException") && ev.message() == Some("adapter_pre_restart_err")
            } else {
              ev.message().is_some_and(|text| text.contains("adapter_post_stop_err"))
                || ev.cause_message().is_some_and(|text| text.contains("adapter_post_stop_err"))
            };
            if expected {
              err_flag.store(true, Ordering::SeqCst);
            }
          }
        });
        let _ = kit.system().classic().event_stream().subscribe(Some(err_sub), EventClass::of::<ErrorEvent>());

        let behavior = Behaviors::intercept(
          || ForwardingInterceptor,
          Behaviors::try_receive_with_signal(
            move |_ctx, _msg: &'static str| Err(ActorError::custom("adapter_receive_err")),
            move |_ctx, sig| match sig {
              | Signal::PostStop => {
                post_flag.fetch_add(1, Ordering::SeqCst);
                if err_on_stop {
                  Err(ActorError::custom("adapter_post_stop_err"))
                } else {
                  Ok(Behaviors::same())
                }
              },
              | Signal::PreRestart => {
                pre_flag.fetch_add(1, Ordering::SeqCst);
                if is_restart {
                  Err(ActorError::custom("adapter_pre_restart_err"))
                } else {
                  Ok(Behaviors::same())
                }
              },
              | _ => Ok(Behaviors::same()),
            },
          ),
        );
        let adapter_stopped_cleanly = if is_restart {
          let starts = Arc::new(AtomicUsize::new(0));
          let count = Arc::clone(&starts);
          restart_from_classic(
            &kit,
            Behaviors::setup(move |_| {
              count.fetch_add(1, Ordering::SeqCst);
              behavior.clone()
            }),
          );
          pre_restart_count.load(Ordering::SeqCst) == 1
            && post_stop_count.load(Ordering::SeqCst) == 0
            && starts.load(Ordering::SeqCst) == 2
        } else {
          let actor = kit.spawn(behavior);
          let probe = kit.create_test_probe::<()>();
          actor.tell("trigger");
          probe.expect_terminated(&actor);
          post_stop_count.load(Ordering::SeqCst) == 1
        };
        kit.shutdown_test_kit();

        let observed_signal_err = error_event_seen.load(Ordering::SeqCst) && sig_outcome.is_err();
        active_behavior = Some(Behaviors::stopped());
        state.phase = String::from(if adapter_stopped_cleanly { "Stopped" } else { "Running" });
        if observed_signal_err {
          state.signal_err = true;
          state.propagated_err = true;
        }
      },
      | other => panic!("unmapped Quint action: {other}"),
    }

    if state != row.state {
      return Err(Box::new(Diverged { step: row.action.clone(), model: row.state.clone(), actor: state }));
    }
  }

  Ok(())
}

#[test]
fn typed_try_receive_result_replays_selected_runs() {
  let runs = runs(include_str!("typed_try_receive_result_traces.json"));
  assert_eq!(runs.len(), 4, "all 4 positive runs must be replayed");
  for (name, rows) in runs {
    if let Err(diverged) = replay(rows) {
      panic!("{name}: {diverged:?}");
    }
  }
}

#[test]
fn typed_try_receive_result_rejects_signal_err_leaving_behavior_alive() {
  let runs = runs(include_str!("typed_try_receive_result_signal_err_leaves_behavior_alive_traces.json"));
  assert!(!runs.is_empty());
  for (name, rows) in runs {
    match replay(rows).map_err(|d| *d) {
      | Err(Diverged { step, model, actor })
        if matches!(step.as_str(), "postStopErr" | "preRestartErr")
          && model.phase == "Running"
          && actor.phase == "Stopped" => {},
      | other => panic!("{name}: expected divergence at signal error step, got {other:?}"),
    }
  }
}

#[test]
fn typed_try_receive_result_rejects_swallowed_receive_err() {
  let runs = runs(include_str!("typed_try_receive_result_receive_err_swallowed_as_same_traces.json"));
  assert!(!runs.is_empty());
  for (name, rows) in runs {
    match replay(rows).map_err(|d| *d) {
      | Err(Diverged { step, model, actor }) if step == "receiveErr" && !model.propagated_err && actor.propagated_err =>
        {},
      | other => panic!("{name}: expected divergence at receiveErr, got {other:?}"),
    }
  }
}

#[test]
fn recovered_try_unstash_error_clears_on_failure_so_post_stop_reaches_new_behavior() {
  let b_post_stop = Arc::new(AtomicBool::new(false));
  let c_post_stop = Arc::new(AtomicBool::new(false));
  let b_flag = Arc::clone(&b_post_stop);
  let c_flag = Arc::clone(&c_post_stop);

  let mut kit = ActorTestKit::new("RecoveredUnstashClearsOnFailure");
  let actor = kit.spawn(Behaviors::with_stash(4, move |stash| {
    let b_flag = Arc::clone(&b_flag);
    let c_flag = Arc::clone(&c_flag);
    Behaviors::try_receive(move |ctx, msg: &'static str| {
      if msg == "stash" {
        let _ = stash.stash("boom");
        Ok(Behaviors::same())
      } else if msg == "unstash_and_recover" {
        let b_flag = Arc::clone(&b_flag);
        let c_flag = Arc::clone(&c_flag);
        let b = Behaviors::try_receive_with_signal(
          |_c, _m: &'static str| Err(ActorError::custom("b_failed")),
          move |_c, sig| {
            if matches!(sig, Signal::PostStop) {
              b_flag.store(true, Ordering::SeqCst);
            }
            Ok(Behaviors::same())
          },
        );
        let c = Behaviors::receive_with_signal(
          |_c, m: &'static str| {
            if m == "stop" {
              Behaviors::stopped()
            } else {
              Behaviors::same()
            }
          },
          move |_c, sig| {
            if matches!(sig, Signal::PostStop) {
              c_flag.store(true, Ordering::SeqCst);
            }
            Behaviors::same()
          },
        );
        match stash.try_unstash_all(ctx, b) {
          | Ok(next) => Ok(next),
          | Err(_) => Ok(c),
        }
      } else {
        Ok(Behaviors::same())
      }
    })
  }));

  let probe = kit.create_test_probe::<()>();
  actor.tell("stash");
  actor.tell("unstash_and_recover");
  actor.tell("stop");
  probe.expect_terminated(&actor);
  kit.shutdown_test_kit();

  assert!(c_post_stop.load(Ordering::SeqCst), "recovered behavior C must receive PostStop");
  assert!(!b_post_stop.load(Ordering::SeqCst), "stale failed unstash behavior B must NOT receive PostStop");
}
