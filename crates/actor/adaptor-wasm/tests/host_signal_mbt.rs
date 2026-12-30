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

//! Replays every state of the `specs/boundary/wasm_host_signal_boundary.qnt` runs on the real
//! `HostWakeSignal` and a fake host, comparing the host's armed timers and
//! the waits' outcomes after each step. Regenerate the fixtures with
//! `cargo run --example quint_trace`.

mod support;

use std::{
  future::Future,
  pin::Pin,
  sync::{
    atomic::{AtomicUsize, Ordering},
    Arc,
  },
  task::{Context, Poll, Wake, Waker},
  time::Duration,
};

use fraktor_actor_adaptor_wasm::HostWakeSignal;
use fraktor_actor_port::{AsyncWakeSignal, WakeSignal};
use serde_json::{json, Value};
use support::FakeHost;

/// A waker that counts its wakes.
#[derive(Default)]
struct CountingWaker(AtomicUsize);

impl Wake for CountingWaker {
  fn wake(self: Arc<Self>) {
    self.wake_by_ref();
  }

  fn wake_by_ref(self: &Arc<Self>) {
    self.0.fetch_add(1, Ordering::AcqRel);
  }
}

const FIELDS: [&str; 5] = ["armed", "completed", "wakes", "ignored", "waiting"];
// Virtual-clock wait duration handed to FakeHost (never sleeps in real time).
const VIRTUAL_WAIT_LIMIT: Duration = Duration::from_millis(10);

#[derive(Debug, PartialEq)]
struct Divergence {
  step: usize,
  action: String,
  field: &'static str,
  expected: Value,
  actual: Value,
}

fn run(fixture: &str, name: &str) -> Vec<Value> {
  let traces: Value = serde_json::from_str(fixture).unwrap();
  traces[name].as_array().unwrap_or_else(|| panic!("run {name} is missing")).clone()
}

/// Takes each action of `states` on the adapter and returns the first field
/// whose observed value differs from the model's state after that action.
fn replay(states: &[Value]) -> Result<(), Divergence> {
  let host = Arc::new(FakeHost::default());
  let signal = HostWakeSignal::new(host.clone());
  let counter = Arc::new(CountingWaker::default());
  let waker = Waker::from(Arc::clone(&counter));
  let mut wait: Option<Pin<Box<dyn Future<Output = ()> + Send + '_>>> = None;
  let (mut completed, mut ignored) = (0, 0);
  // Map each real host token allocated in this trace to its 0-based model token index.
  let mut seen_tokens: Vec<u32> = Vec::new();
  for (step, model) in states.iter().enumerate() {
    let action = model["action"].as_str().unwrap();
    let resolve_token = |tokens: &[u32]| {
      let model_token = usize::try_from(model["token"].as_i64().unwrap()).unwrap();
      tokens.get(model_token).copied().unwrap_or(u32::MAX)
    };
    match action {
      | "init" => {},
      | "notify" => signal.notify(),
      | "beginWait(limited)" => wait = Some(Box::pin(signal.wait_async(Some(VIRTUAL_WAIT_LIMIT)))),
      | "beginWait(unlimited)" => wait = Some(Box::pin(signal.wait_async(None))),
      | "poll" => {
        let pending = wait.as_mut().expect("poll needs a wait");
        if pending.as_mut().poll(&mut Context::from_waker(&waker)) == Poll::Ready(()) {
          completed += 1;
          wait = None;
        }
      },
      | "dropWait" => wait = None,
      | "hostFires" => {
        let real_token = resolve_token(&seen_tokens);
        assert!(host.fire(real_token), "step {step}: the host had no timer {real_token} to fire");
        ignored += usize::from(!signal.on_timer(real_token));
      },
      | "lateCallback" => {
        let real_token = resolve_token(&seen_tokens);
        ignored += usize::from(!signal.on_timer(real_token));
      },
      | other => panic!("step {step}: unknown action {other}"),
    }
    let raw_armed = host.armed();
    for &real_token in &raw_armed {
      if !seen_tokens.contains(&real_token) {
        seen_tokens.push(real_token);
      }
    }
    let mut relative_armed: Vec<u32> = raw_armed
      .iter()
      .map(|real_token| {
        u32::try_from(seen_tokens.iter().position(|seen| seen == real_token).expect("armed token recorded")).unwrap()
      })
      .collect();
    relative_armed.sort_unstable();
    let observed = json!({
      "armed": relative_armed,
      "completed": completed,
      "wakes": counter.0.load(Ordering::Acquire),
      "ignored": ignored,
      "waiting": wait.is_some(),
    });
    for field in FIELDS {
      if observed[field] != model[field] {
        return Err(Divergence {
          step,
          action: action.to_owned(),
          field,
          expected: model[field].clone(),
          actual: observed[field].clone(),
        });
      }
    }
  }
  Ok(())
}

#[test]
fn replays_every_host_signal_run() {
  let fixture = include_str!("host_signal_traces.json");
  let runs: Value = serde_json::from_str(fixture).unwrap();
  assert_eq!(runs.as_object().unwrap().len(), 7);
  for (name, states) in runs.as_object().unwrap() {
    assert_eq!(replay(states.as_array().unwrap()), Ok(()), "run {name}");
  }
}

#[test]
fn rejects_a_model_that_loses_a_raise_before_the_wait() {
  let states = run(include_str!("host_signal_loses_early_raise_traces.json"), "notifyBeforeWaitIsNotLostTest");
  assert_eq!(
    replay(&states),
    Err(Divergence { step: 3, action: "poll".to_owned(), field: "armed", expected: json!([0]), actual: json!([]) })
  );
}

#[test]
fn rejects_a_model_that_keeps_the_timer_of_an_ended_wait() {
  let states = run(include_str!("host_signal_keeps_ended_timer_traces.json"), "notifyClearsArmedTimerTest");
  assert_eq!(
    replay(&states),
    Err(Divergence { step: 4, action: "poll".to_owned(), field: "armed", expected: json!([0]), actual: json!([]) })
  );
}

#[test]
fn rejects_a_model_that_wakes_a_dropped_wait() {
  let states = run(include_str!("host_signal_wakes_dropped_wait_traces.json"), "droppedWaitIsNotWokenTest");
  assert_eq!(
    replay(&states),
    Err(Divergence { step: 4, action: "notify".to_owned(), field: "wakes", expected: json!(1), actual: json!(0) })
  );
}

#[test]
fn rejects_a_model_that_arms_a_second_timer_for_one_wait() {
  let states = run(include_str!("host_signal_arms_twice_traces.json"), "repeatedPollArmsOnceTest");
  assert_eq!(
    replay(&states),
    Err(Divergence { step: 3, action: "poll".to_owned(), field: "armed", expected: json!([0, 1]), actual: json!([0]) })
  );
}
