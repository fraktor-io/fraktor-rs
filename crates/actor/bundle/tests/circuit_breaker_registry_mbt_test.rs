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

//! Replays CircuitBreakersRegistry and allowlist transitions from the Quint fixture.

mod support {
  mod circuit_breaker_registry_assertions;
  mod circuit_breaker_registry_system;
  mod idle_scheduler;

  pub(super) use circuit_breaker_registry_system::{inspect_duration, System};
}

use core::any::type_name;
use core::error::Error;
use core::fmt;
use core::future::{poll_fn, ready, Future};
use core::pin::{pin, Pin};
use core::task::{Context, Poll, Waker};
use core::time::Duration;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};

use fraktor_actor_kernel::kernel::actor::extension::ExtensionError;
use fraktor_actor_kernel::kernel::pattern::circuit_breaker::{
  config::{CircuitBreakerConfig, CircuitBreakerSettings, CircuitBreakersConfig},
  error::{CircuitBreakerError, CircuitBreakerFailureError},
  CircuitBreaker, CircuitBreakerCall,
};
use fraktor_actor_kernel::kernel::routing::TimeoutError;
use itf::from_str;
use serde::{Deserialize, Deserializer};
use support::{inspect_duration, System};

#[derive(Debug)]
struct Allowed;

#[derive(Debug)]
struct Other;

impl fmt::Display for Allowed {
  fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
    formatter.write_str("allowed")
  }
}

impl Error for Allowed {}

impl fmt::Display for Other {
  fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
    formatter.write_str("other")
  }
}

impl Error for Other {}

#[derive(Debug, Deserialize, PartialEq)]
#[serde(rename_all = "camelCase")]
struct ConfigSnapshot {
  max_failures: u32,
  #[serde(deserialize_with = "duration_from_millis")]
  call_millis: Duration,
  #[serde(deserialize_with = "duration_from_millis")]
  reset_millis: Duration,
  #[serde(deserialize_with = "duration_from_millis")]
  max_reset_millis: Duration,
  backoff_tenths: u32,
  random_tenths: u32,
}

fn duration_from_millis<'de, D: Deserializer<'de>>(deserializer: D) -> Result<Duration, D::Error> {
  u64::deserialize(deserializer).map(Duration::from_millis)
}

impl From<CircuitBreakerSettings> for ConfigSnapshot {
  fn from(settings: CircuitBreakerSettings) -> Self {
    Self {
      max_failures: settings.max_failures(),
      call_millis: settings.call_timeout(),
      reset_millis: settings.reset_timeout(),
      max_reset_millis: settings.max_reset_timeout(),
      backoff_tenths: (settings.exponential_backoff_factor() * 10.0) as u32,
      random_tenths: (settings.random_factor() * 10.0) as u32,
    }
  }
}

#[derive(Clone, Copy, Debug, Default, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
struct Notices {
  succeeded: bool,
  failed: bool,
  timed_out: bool,
}

#[derive(Debug, Deserialize, PartialEq)]
struct Snapshot {
  phase: String,
  failures: u32,
  returned: String,
  notices: Notices,
  settings: Option<ConfigSnapshot>,
  pending: isize,
  dropped: bool,
  duration_millis: Option<i64>,
}

#[derive(Deserialize)]
struct Row {
  action: String,
  registry: Snapshot,
}

type Call = CircuitBreakerCall<(), CircuitBreakerFailureError>;

struct Replay {
  systems: [System; 2],
  breakers: [Option<CircuitBreaker>; 4],
  notices: [Arc<Mutex<Notices>>; 4],
  pending_key: Option<usize>,
  pending: Option<Call>,
  pending_body_ready: Arc<AtomicBool>,
}

impl Replay {
  fn new(clock_installed: bool) -> Self {
    let default = CircuitBreakerConfig {
      max_failures: Some(2),
      call_timeout: Some(Duration::from_millis(90)),
      reset_timeout: Some(Duration::from_millis(250)),
      max_reset_timeout: Some(Duration::from_millis(500)),
      exponential_backoff: Some(2.0),
      random_factor: Some(0.2),
      exception_allowlist: Some([CircuitBreakerFailureError::TIMEOUT_CLASS.into()].into()),
    };
    let identified = CircuitBreakerConfig {
      max_failures: Some(1),
      call_timeout: Some(Duration::from_micros(100_750)),
      reset_timeout: Some(Duration::from_millis(200)),
      exponential_backoff: Some(1.0),
      random_factor: Some(0.0),
      exception_allowlist: Some([type_name::<Allowed>().into()].into()),
      ..CircuitBreakerConfig::default()
    };
    let zero = CircuitBreakerConfig {
      call_timeout: Some(Duration::ZERO),
      exception_allowlist: Some([type_name::<Allowed>().into()].into()),
      ..CircuitBreakerConfig::default()
    };
    let first =
      CircuitBreakersConfig::default().with_section("default", default).with_section("identified", identified);
    let second = CircuitBreakersConfig::default().with_section("zero", zero);
    let first = System::new_with_clock("CircuitBreakerRegistryA", first, clock_installed);
    Self {
      systems: [first, System::new("CircuitBreakerRegistryB", second)],
      breakers: Default::default(),
      notices: Default::default(),
      pending_key: None,
      pending: None,
      pending_body_ready: Arc::new(AtomicBool::new(false)),
    }
  }

  fn lookup(&mut self, key: usize) -> Result<(), ExtensionError> {
    let name = ["identified", "unconfigured", "identified", "zero"][key];
    let breaker = CircuitBreaker::lookup(name, &mut self.systems[key / 2].system)?;
    if self.breakers[key].is_none() {
      let success = self.notices[key].clone();
      let failure = self.notices[key].clone();
      let timeout = self.notices[key].clone();
      breaker
        .on_call_success(move |_| success.lock().unwrap().succeeded = true)
        .on_call_failure(move |_| failure.lock().unwrap().failed = true)
        .on_call_timeout(move |_| timeout.lock().unwrap().timed_out = true);
    }
    self.breakers[key] = Some(breaker);
    Ok(())
  }

  fn breaker(&self, key: usize) -> &CircuitBreaker {
    self.breakers[key].as_ref().expect("the trace looks the breaker up first")
  }

  fn call(&self, key: usize, kind: &str, judgment: &str) -> &'static str {
    let body = || Ok(ready(body_result(kind)));
    let breaker = self.breaker(key);
    let call = match judgment {
      | "DefaultJudgment" => breaker.call_with_circuit_breaker(body),
      | "CountFailure" => breaker.call_with_circuit_breaker_defining_failure(body, |_| true),
      | "CountSuccess" => breaker.call_with_circuit_breaker_defining_failure(body, |_| false),
      | _ => panic!("unrecognised Quint failure judgment {judgment}"),
    };
    returned(ready_result(call))
  }

  fn start_pending(&mut self, key: usize) {
    self.pending_body_ready.store(false, Ordering::Release);
    let ready = self.pending_body_ready.clone();
    let mut call = self.breaker(key).call_with_circuit_breaker(|| {
      Ok(poll_fn(
        move |_| {
          if ready.load(Ordering::Acquire) {
            Poll::Ready(body_result("allowed"))
          } else {
            Poll::Pending
          }
        },
      ))
    });
    assert!(Pin::new(&mut call).poll(&mut Context::from_waker(Waker::noop())).is_pending());
    self.pending_key = Some(key);
    self.pending = Some(call);
  }

  fn finish_pending(&mut self) -> &'static str {
    self.pending_body_ready.store(true, Ordering::Release);
    self.pending_key = None;
    let result = ready_result(self.pending.take().expect("a pending call with a live body"));
    if let Err(CircuitBreakerError::Failed(error)) = &result {
      assert!(error.source().is_some_and(|cause| cause.is::<Allowed>()));
    }
    returned(result)
  }

  fn fire_timeout(&mut self, key: usize) -> &'static str {
    let delay = self.breaker(key).settings().call_timeout();
    self.systems[key / 2].advance(u64::try_from(delay.as_millis()).unwrap() + 20);
    self.pending_key = None;
    self.pending.take().map_or("none", |call| returned(ready_result(call)))
  }

  fn snapshot(&self, key: usize, returned: &str) -> Snapshot {
    let breaker = self.breakers[key].as_ref();
    let phase = match breaker {
      | None => "absent",
      | Some(breaker) if breaker.is_closed() => "closed",
      | Some(breaker) if breaker.is_open() => "open",
      | Some(_) => "half-open",
    };
    Snapshot {
      phase: phase.into(),
      failures: breaker.map_or(0, CircuitBreaker::current_failure_count),
      returned: returned.into(),
      notices: *self.notices[key].lock().unwrap(),
      settings: breaker.map(|breaker| breaker.settings().into()),
      pending: self.pending_key.map_or(-1, |key| key as isize),
      dropped: self.pending_key.is_some() && self.pending.is_none(),
      duration_millis: None,
    }
  }

  fn step(&mut self, action: &str) -> Snapshot {
    let (name, args) = action.split_once('(').map_or((action, ""), |(name, args)| (name, args.trim_end_matches(')')));
    let mut args = args.split(", ");
    let key = args.next().and_then(|arg| arg.parse().ok()).or(self.pending_key).expect("action identifies a breaker");
    *self.notices[key].lock().unwrap() = Notices::default();
    let result = match name {
      | "lookup" => match self.lookup(key) {
        | Ok(()) => "none",
        | Err(error) => return self.snapshot(key, &error.to_string()),
      },
      | "installClock" => {
        self.systems[key / 2].install_clock();
        "none"
      },
      | "call" => self.call(key, args.next().unwrap().trim_matches('"'), args.next().unwrap()),
      | "advanceClock" => {
        self.systems[key / 2].advance(args.next().unwrap().parse().unwrap());
        "none"
      },
      | "startPending" => {
        self.start_pending(key);
        "none"
      },
      | "dropPending" => {
        drop(self.pending.take());
        "none"
      },
      | "finishPending" => self.finish_pending(),
      | "fireCallTimeout" => self.fire_timeout(key),
      | "inspectDuration" => {
        let mut snapshot = self.snapshot(key, "none");
        snapshot.duration_millis = Some(inspect_duration(args.next().unwrap().parse().unwrap()));
        return snapshot;
      },
      | _ => panic!("unrecognised Quint action {action}"),
    };
    self.snapshot(key, result)
  }
}

fn body_result(kind: &str) -> Result<(), CircuitBreakerFailureError> {
  Err(match kind {
    | "ok" => return Ok(()),
    | "allowed" => CircuitBreakerFailureError::new(Allowed),
    | "other" => CircuitBreakerFailureError::new(Other),
    | "body-timeout" => CircuitBreakerFailureError::new(TimeoutError::new("body deadline")),
    | "completion" => CircuitBreakerFailureError::completion(Some(CircuitBreakerFailureError::new(Allowed))),
    | "no-cause" => CircuitBreakerFailureError::completion(None),
    | "nested" => CircuitBreakerFailureError::completion(Some(CircuitBreakerFailureError::completion(Some(
      CircuitBreakerFailureError::new(Allowed),
    )))),
    | _ => panic!("unrecognised Quint call result {kind}"),
  })
}

fn ready_result<T>(future: impl Future<Output = T>) -> T {
  match pin!(future).poll(&mut Context::from_waker(Waker::noop())) {
    | Poll::Ready(result) => result,
    | Poll::Pending => panic!("the modeled call did not settle"),
  }
}

fn returned(result: Result<(), CircuitBreakerError<CircuitBreakerFailureError>>) -> &'static str {
  match result {
    | Ok(()) => "ok",
    | Err(CircuitBreakerError::Failed(_)) => "failed",
    | Err(CircuitBreakerError::Panicked(error)) => panic!("the modeled body panicked: {error:?}"),
    | Err(CircuitBreakerError::Timeout(_)) => "timeout",
    | Err(CircuitBreakerError::Open(_)) => "refused",
    | Err(CircuitBreakerError::Unscheduled(error)) => panic!("scheduler refused the modeled call: {error:?}"),
    | Err(CircuitBreakerError::Refused(error)) => panic!("the executor refused a listener: {error:?}"),
  }
}

#[derive(Debug, PartialEq)]
struct ReplayMismatch<'a> {
  step: usize,
  action: &'a str,
  expected: &'a Snapshot,
  actual: Box<Snapshot>,
}

fn replay(rows: &[Row]) -> Result<(), ReplayMismatch<'_>> {
  let clock_installed = match rows.first().map(|row| row.action.as_str()) {
    | Some("start(true)") => true,
    | Some("start(false)") => false,
    | _ => panic!("the trace must say whether the first system has a clock"),
  };
  let mut replay = Replay::new(clock_installed);
  for (step, row) in rows.iter().enumerate().skip(1) {
    let actual = replay.step(&row.action);
    if actual != row.registry {
      return Err(ReplayMismatch { step, action: &row.action, expected: &row.registry, actual: Box::new(actual) });
    }
  }
  Ok(())
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Runs {
  #[serde(default)]
  duration_conversion_test: Vec<Row>,
  #[serde(default)]
  same_id_same_system_test: Vec<Row>,
  #[serde(default)]
  exception_allowlist_test: Vec<Row>,
  #[serde(default)]
  dropped_call_still_times_out_test: Vec<Row>,
  #[serde(default)]
  lookup_recovers_after_clock_installation_test: Vec<Row>,
  #[serde(default)]
  custom_judgment_test: Vec<Row>,
  #[serde(default)]
  deferred_allowed_test: Vec<Row>,
  #[serde(default)]
  shared_clock_resets_both_test: Vec<Row>,
}

fn traces(fixture: &str) -> Runs {
  from_str(fixture).expect("decode the circuit breaker registry traces")
}

#[test]
fn circuit_breaker_registry_matches_quint_spec() {
  let runs = traces(include_str!("circuit_breaker_registry_traces.json"));
  for (name, steps) in [
    ("durationConversionTest", runs.duration_conversion_test),
    ("sameIdSameSystemTest", runs.same_id_same_system_test),
    ("exceptionAllowlistTest", runs.exception_allowlist_test),
    ("droppedCallStillTimesOutTest", runs.dropped_call_still_times_out_test),
    ("lookupRecoversAfterClockInstallationTest", runs.lookup_recovers_after_clock_installation_test),
    ("customJudgmentTest", runs.custom_judgment_test),
    ("deferredAllowedTest", runs.deferred_allowed_test),
    ("sharedClockResetsBothTest", runs.shared_clock_resets_both_test),
  ] {
    assert!(!steps.is_empty(), "fixture has no steps for {name}");
    assert_eq!(replay(&steps), Ok(()), "{name}");
  }
}

#[test]
fn circuit_breaker_registry_rejects_quint_mutants() {
  let recreated = traces(include_str!("circuit_breaker_registry_recreates_entry_traces.json"));
  let ReplayMismatch { action, expected, actual, .. } = replay(&recreated.same_id_same_system_test).unwrap_err();
  assert_eq!(action, "lookup(0)");
  assert_eq!((expected.phase.as_str(), actual.phase.as_str()), ("closed", "open"));

  let counted = traces(include_str!("circuit_breaker_registry_counts_allowed_traces.json"));
  let ReplayMismatch { action, expected, actual, .. } = replay(&counted.exception_allowlist_test).unwrap_err();
  assert_eq!(action, "call(0, \"allowed\", DefaultJudgment)");
  assert_eq!((expected.phase.as_str(), actual.phase.as_str()), ("open", "closed"));
  assert_eq!((expected.notices.succeeded, actual.notices.succeeded), (false, true));

  let retained = traces(include_str!("circuit_breaker_registry_retains_clock_failure_traces.json"));
  let ReplayMismatch { step, action, expected, actual } =
    replay(&retained.lookup_recovers_after_clock_installation_test).unwrap_err();
  assert_eq!((step, action), (3, "lookup(0)"));
  assert_eq!((expected.phase.as_str(), actual.phase.as_str()), ("absent", "closed"));
  assert_eq!(expected.returned, "MissingMonotonicClock: identified circuit breakers require a monotonic clock");
  assert_eq!(actual.returned, "none");

  let tied = traces(include_str!("circuit_breaker_registry_ties_judgment_to_result_traces.json"));
  let ReplayMismatch { action, expected, actual, .. } = replay(&tied.custom_judgment_test).unwrap_err();
  assert_eq!(action, "call(0, \"ok\", CountFailure)");
  assert_eq!((expected.phase.as_str(), actual.phase.as_str()), ("closed", "open"));
  assert_eq!((expected.returned.as_str(), actual.returned.as_str()), ("ok", "ok"));

  let deferred = traces(include_str!("circuit_breaker_registry_counts_deferred_allowed_traces.json"));
  let ReplayMismatch { action, expected, actual, .. } = replay(&deferred.deferred_allowed_test).unwrap_err();
  assert_eq!(action, "finishPending");
  assert_eq!((expected.notices.succeeded, actual.notices.succeeded), (false, true));

  let selected = traces(include_str!("circuit_breaker_registry_advances_only_selected_id_traces.json"));
  let ReplayMismatch { step, action, expected, actual } = replay(&selected.shared_clock_resets_both_test).unwrap_err();
  assert_eq!((step, action), (7, "lookup(0)"));
  assert_eq!((expected.phase.as_str(), actual.phase.as_str()), ("open", "half-open"));

  let raised = traces(include_str!("circuit_breaker_registry_raises_duration_limit_traces.json"));
  let ReplayMismatch { action, expected, actual, .. } = replay(&raised.duration_conversion_test).unwrap_err();
  assert_eq!(action, "inspectDuration(0, 9223372036855000000)");
  assert_eq!((expected.duration_millis, actual.duration_millis), (Some(9_223_372_036_855), Some(-1)));
}
