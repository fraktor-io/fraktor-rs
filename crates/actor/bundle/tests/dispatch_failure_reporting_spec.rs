// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// contributor license agreements. See the NOTICE file distributed with
// this work for additional information regarding copyright ownership.
// The ASF licenses this file to You under the Apache License, Version 2.0
// (the "License"); you may not use this file except in compliance with
// the License. You may obtain a copy of the License at
//
//    http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Ports of Pekko v2.0.0
//! `actor-tests/src/test/scala/org/apache/pekko/dispatch/DispatchFailureReportingSpec.scala`,
//! the cases of "DispatchFailureReporting" that call the report directly.
//!
//! The original swaps `Console.out` inside each reporting thread to read
//! what the report printed. Rust has no standard output scoped to a thread,
//! so each case that reads the output runs again in a child process of this
//! test binary and reads the child's standard output; the counts it can
//! see in-process are checked in the child.

use fraktor_testkit::test_kit_extension::TestTimeFactor;
use std::panic::{self, AssertUnwindSafe};
use std::process::Command;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::Arc;
use std::thread;
use std::time::{Duration, Instant};

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_kernel::kernel::actor::actor_ref::ActorRef;
use fraktor_actor_kernel::kernel::actor::actor_system::ActorSystem;
use fraktor_actor_kernel::kernel::actor::logging::Error;
use fraktor_actor_kernel::kernel::dispatch::DispatchFailureReporting;
use fraktor_actor_kernel::kernel::event::{EventClass, EventStream};

use std::env;
const CHILD_ENV: &str = "FRAKTOR_DISPATCH_FAILURE_REPORTING_SPEC_CHILD";
const WAIT_LIMIT: Duration = Duration::from_secs(10);

struct SubscriberFailed;

fn system(name: &str) -> ActorSystem {
  ActorSystem::new(name, Arc::new(ChannelBoundary::new()))
}

fn stream(system: &ActorSystem) -> EventStream {
  EventStream::new(system.downgrade(), false)
}

fn error(message: &str) -> Error {
  Error::new(String::from("test"), 0, message)
}

/// Stands in for the original's `MinimalActorRef` whose `!` runs `on_error`:
/// a function reference runs its handler before the sender returns.
fn error_subscriber(system: &mut ActorSystem, name: &str, on_error: impl Fn() + Send + Sync + 'static) -> ActorRef {
  system.function_ref(name, move |_, _| on_error())
}

fn subscribe(stream: &EventStream, subscriber: &ActorRef) {
  assert!(stream.subscribe(Some(subscriber.clone()), EventClass::of::<Error>()), "the subscription is new");
}

fn unsubscribe(stream: &EventStream, subscriber: &ActorRef) {
  assert!(stream.unsubscribe(Some(subscriber.clone()), EventClass::of::<Error>()), "the subscription is removed");
}

fn exact_test_name(fn_name: &str) -> String {
  let module = module_path!();
  match module.split_once("::") {
    | Some((_, rest)) => format!("{rest}::{fn_name}"),
    | None => fn_name.to_string(),
  }
}

/// Runs `case` in a child process of this binary and returns the child's
/// standard output; in the child itself it runs `body` and returns `None`.
fn standard_out_of(case: &str, body: impl FnOnce()) -> Option<String> {
  if env::var_os(CHILD_ENV).is_some() {
    body();
    return None;
  }
  let target = exact_test_name(case);
  let child = Command::new(env::current_exe().expect("the path of this test binary"))
    .args(["--exact", &target, "--test-threads=1", "--nocapture"])
    .env(CHILD_ENV, "1")
    .output()
    .expect("the test binary runs again");
  let stdout = String::from_utf8_lossy(&child.stdout).into_owned();
  let stderr = String::from_utf8_lossy(&child.stderr);
  assert!(child.status.success(), "the child run failed ({}):\n{stdout}\n{stderr}", child.status);
  assert!(stdout.contains("1 passed"), "the child run did not run the case:\n{stdout}\n{stderr}");
  Some(stdout)
}

fn wait_until(condition: impl Fn() -> bool) -> bool {
  let deadline = Instant::now() + TestTimeFactor::from_env().dilated(WAIT_LIMIT);
  while !condition() {
    if Instant::now() >= deadline {
      return false;
    }
    thread::sleep(TestTimeFactor::from_env().dilated(Duration::from_millis(1)));
  }
  true
}

// Original L183-210 ("send a nested failure to stdout even when it crosses
// event streams").
#[test]
fn send_a_nested_failure_to_stdout_even_when_it_crosses_event_streams() {
  let stdout = standard_out_of("send_a_nested_failure_to_stdout_even_when_it_crosses_event_streams", || {
    let mut system = system("DispatchFailureReportingSpec");
    let event_stream = stream(&system);
    let nested_event_stream = stream(&system);
    let deliveries = Arc::new(AtomicUsize::new(0));
    let nested_deliveries = Arc::new(AtomicUsize::new(0));
    let reentrant = {
      let deliveries = Arc::clone(&deliveries);
      let nested_event_stream = nested_event_stream.clone();
      error_subscriber(&mut system, "reentrant", move || {
        deliveries.fetch_add(1, Ordering::SeqCst);
        DispatchFailureReporting::report(&nested_event_stream, error("nested failure"));
      })
    };
    subscribe(&event_stream, &reentrant);
    let nested = {
      let nested_deliveries = Arc::clone(&nested_deliveries);
      error_subscriber(&mut system, "nested", move || {
        nested_deliveries.fetch_add(1, Ordering::SeqCst);
      })
    };
    subscribe(&nested_event_stream, &nested);

    DispatchFailureReporting::report(&event_stream, error("outer failure"));
    assert_eq!(deliveries.load(Ordering::SeqCst), 1);
    assert_eq!(nested_deliveries.load(Ordering::SeqCst), 0);

    DispatchFailureReporting::report(&event_stream, error("second outer failure"));
    assert_eq!(deliveries.load(Ordering::SeqCst), 2);
    assert_eq!(nested_deliveries.load(Ordering::SeqCst), 0);
  });
  if let Some(stdout) = stdout {
    assert_eq!(stdout.lines().filter(|line| line.contains("nested failure")).count(), 2, "{stdout}");
  }
}

// Original L212-229 ("release the guard when an EventStream subscriber
// throws").
#[test]
fn release_the_guard_when_an_event_stream_subscriber_throws() {
  let mut system = system("DispatchFailureReportingSpec");
  let event_stream = stream(&system);
  let subscriber = error_subscriber(&mut system, "throwing", || panic::panic_any(SubscriberFailed));
  subscribe(&event_stream, &subscriber);

  let caught = panic::catch_unwind(AssertUnwindSafe(|| {
    DispatchFailureReporting::report(&event_stream, error("outer failure"));
  }))
  .expect_err("the subscriber's panic reaches the reporter");
  assert!(caught.is::<SubscriberFailed>(), "the subscriber's own panic comes back");

  unsubscribe(&event_stream, &subscriber);
  let deliveries = Arc::new(AtomicUsize::new(0));
  let counting = {
    let deliveries = Arc::clone(&deliveries);
    error_subscriber(&mut system, "counting", move || {
      deliveries.fetch_add(1, Ordering::SeqCst);
    })
  };
  subscribe(&event_stream, &counting);
  DispatchFailureReporting::report(&event_stream, error("outer failure"));
  assert_eq!(deliveries.load(Ordering::SeqCst), 1);
}

// Original L231-287 ("keep concurrent reports and their nested stdout
// output isolated"). The original's checks that `Console.out` and
// `System.out` are left as they were have nothing to compare in Rust,
// where no report swaps the standard output.
#[test]
fn keep_concurrent_reports_and_their_nested_stdout_output_isolated() {
  const THREAD_COUNT: usize = 16;
  let stdout = standard_out_of("keep_concurrent_reports_and_their_nested_stdout_output_isolated", || {
    let mut system = system("DispatchFailureReportingSpec");
    let event_stream = stream(&system);
    let entered = Arc::new(AtomicUsize::new(0));
    let proceed = Arc::new(AtomicBool::new(false));
    let deliveries = Arc::new(AtomicUsize::new(0));
    let subscriber = {
      let (entered, proceed, deliveries) = (Arc::clone(&entered), Arc::clone(&proceed), Arc::clone(&deliveries));
      let event_stream = event_stream.clone();
      error_subscriber(&mut system, "blocking", move || {
        deliveries.fetch_add(1, Ordering::SeqCst);
        entered.fetch_add(1, Ordering::SeqCst);
        assert!(wait_until(|| proceed.load(Ordering::SeqCst)), "the reporters are released");
        let name = thread::current().name().unwrap_or_default().to_string();
        DispatchFailureReporting::report(&event_stream, error(&format!("nested failure on {name}")));
      })
    };
    subscribe(&event_stream, &subscriber);
    let threads: Vec<_> = (0..THREAD_COUNT)
      .map(|i| {
        let event_stream = event_stream.clone();
        thread::Builder::new()
          .name(format!("dispatch-failure-reporter-{i}"))
          .spawn(move || DispatchFailureReporting::report(&event_stream, error("concurrent failure")))
          .expect("the reporting thread starts")
      })
      .collect();

    // Every publish stays in flight until all threads have entered the
    // subscriber, so a guard shared by all threads would divert all but one.
    let all_entered = wait_until(|| entered.load(Ordering::SeqCst) == THREAD_COUNT);
    let delivered = deliveries.load(Ordering::SeqCst);
    proceed.store(true, Ordering::SeqCst);
    for thread in threads {
      thread.join().expect("the reporting thread ends without a panic");
    }
    unsubscribe(&event_stream, &subscriber);
    assert!(all_entered, "all {THREAD_COUNT} reports entered the subscriber, {delivered} did");
    assert_eq!(delivered, THREAD_COUNT);
  });
  if let Some(stdout) = stdout {
    let nested: Vec<&str> = stdout.lines().filter(|line| line.contains("nested failure on")).collect();
    assert_eq!(nested.len(), THREAD_COUNT, "{stdout}");
    for i in 0..THREAD_COUNT {
      let own = format!("nested failure on dispatch-failure-reporter-{i}");
      assert_eq!(nested.iter().filter(|line| line.ends_with(&own)).count(), 1, "{own} in {stdout}");
    }
  }
}
