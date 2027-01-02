// SPDX-License-Identifier: Apache-2.0
//
// Copyright 2024-2026 IDEO PLUS LLC
// Copyright 2026 The Fraktor Project Authors
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.

//! The publisher end and the waits of [`AsyncTimeProbe`] behave as `TestPublisher.Probe` and
//! `TestSubscriber.Probe` of Apache Pekko do (#4206).
//!
//! The paths are those of Pekko v2.0.0: `StreamTestKit.scala` is in
//! `stream-testkit/src/main/scala/org/apache/pekko/stream/testkit`, and `ActorGraphInterpreter.scala` in
//! `stream/src/main/scala/org/apache/pekko/stream/impl/fusing`.

extern crate fraktor_actor;

use std::{
  panic::{catch_unwind, AssertUnwindSafe},
  time::Duration,
};

use fraktor_stream_kernel::kernel::{
  async_time::timers::{InitialDelayStage, InitialTimeoutStage},
  dsl::Flow,
  error::StreamError,
  traversal::NotUsed,
};
use fraktor_stream_testkit::testkit::async_time::{AsyncTimeChain, AsyncTimeProbe};

type Probe = AsyncTimeProbe<i32, i32>;

/// `pekko.test.single-expect-default`, the time that an expectation waits on the clock of the probe.
const SINGLE_EXPECT: Duration = Duration::from_secs(3);

const fn plain(chain: AsyncTimeChain) -> AsyncTimeChain {
  chain
}

fn delayed(delay: Duration) -> impl FnOnce(AsyncTimeChain) -> AsyncTimeChain {
  move |chain| chain.via(|id, i, o, registry| InitialDelayStage::new(delay).build_stage_logic(id, i, o, registry))
}

fn boom() -> StreamError {
  StreamError::from_message("boom")
}

/// The message of the assertion that `call` fails with.
fn refusal(call: impl FnOnce()) -> String {
  let payload = catch_unwind(AssertUnwindSafe(call)).expect_err("the call fails");
  let text = payload.downcast_ref::<String>().cloned();
  text.or_else(|| payload.downcast_ref::<&str>().map(ToString::to_string)).expect("a message")
}

/// A probe with a publisher from each constructor that has one. Each has an input buffer of two elements.
fn each_with_a_publisher() -> Vec<(&'static str, Probe)> {
  vec![
    ("manual_with_input_buffer", Probe::manual_with_input_buffer(2, plain)),
    ("manual_with_start_delay", Probe::manual_with_start_delay(2, Duration::from_secs(1), plain)),
    ("manual_via", Probe::manual_via(2, &Flow::<i32, i32, NotUsed>::from_function(|element| element))),
    ("from_elements_then_manual", Probe::from_elements_then_manual(vec![], 2, plain)),
  ]
}

/// `ActorGraphInterpreter.scala:263-268`: `receiveError` clears the input buffer and fails at once.
#[test]
fn an_error_drops_the_elements_that_wait_in_the_input_buffer() {
  for (constructor, mut probe) in each_with_a_publisher() {
    probe.send_next(1).send_next(2).send_error(boom());
    probe.request(1);
    assert_eq!(probe.expect_error().to_string(), "boom", "{constructor}: no element comes before the error");
    assert!(probe.next_signal_within(SINGLE_EXPECT).is_none(), "{constructor}: nothing follows the error");
  }
}

/// `ActorGraphInterpreter.scala:263-268`: an error also overtakes the elements that a completion waits for.
#[test]
fn an_error_overtakes_a_completion_that_waits() {
  for (constructor, mut probe) in each_with_a_publisher() {
    probe.send_next(1).send_next(2).send_complete().send_error(boom());
    assert_eq!(probe.expect_error().to_string(), "boom", "{constructor}");
  }
}

/// `Concat` has the default `onUpstreamFailure`, which fails the stage (`GraphStage.scala:2134`).
#[test]
fn an_error_drops_the_list_before_the_publisher() {
  let mut probe = Probe::from_elements_then_manual(vec![1, 2], 2, plain);
  probe.request(1).expect_next(1);
  probe.send_error(boom());
  assert_eq!(probe.expect_error().to_string(), "boom");
}

/// `StreamTestKit.scala:897-903`: the function of `receiveWithin` is defined for every signal.
#[test]
fn receive_within_takes_the_end_and_waits_for_the_rest_of_its_time() {
  let window = Duration::from_secs(5);
  let mut completed = Probe::from_elements(vec![Ok(1), Ok(2)], plain);
  completed.request(10);
  assert_eq!(completed.receive_within(window, 10), [1, 2]);
  assert_eq!(completed.elapsed(), window, "the wait goes on behind the completion");
  assert!(completed.next_signal_within(Duration::ZERO).is_none(), "the completion is gone");

  let mut failed = Probe::from_elements(vec![Ok(1), Err(boom())], plain);
  failed.request(10);
  assert_eq!(failed.receive_within(window, 10), [1]);
  assert!(failed.next_signal_within(Duration::ZERO).is_none(), "the error is gone");
}

/// `TestKit.scala:792-804`: each message that is taken counts, also one that gives no element.
#[test]
fn receive_within_counts_the_end_among_its_messages() {
  let mut probe = Probe::from_elements(vec![Ok(1), Ok(2)], plain);
  probe.request(10);
  assert_eq!(probe.receive_within(Duration::from_secs(5), 3), [1, 2]);
  assert_eq!(probe.elapsed(), Duration::ZERO, "the third message ends the call");

  let mut exact = Probe::from_elements(vec![Ok(1), Ok(2)], plain);
  exact.request(10);
  assert_eq!(exact.receive_within(Duration::from_secs(5), 2), [1, 2]);
  exact.expect_complete();
}

/// `Graph.scala:1439-1446`: the completion of a later input of `Concat` waits for the inputs before it.
#[test]
fn a_completion_waits_for_the_list_before_the_publisher() {
  let mut probe = Probe::from_elements_then_manual(vec![1, 2, 3], 2, plain);
  probe.send_complete().request(1).expect_next(1);
  assert!(probe.next_signal_within(SINGLE_EXPECT).is_none(), "the completion waits for the rest of the list");
  probe.request(2).expect_next_n([2, 3]).expect_complete();
}

/// The same with an element of the publisher between the list and the completion.
#[test]
fn a_completion_waits_for_the_list_and_for_the_elements_of_the_publisher() {
  let mut probe = Probe::from_elements_then_manual(vec![1, 2], 2, plain);
  probe.send_next(3).send_complete();
  probe.request(3).expect_next_n([1, 2, 3]).expect_complete();
}

/// `Graph.scala:1441-1444`: with the list gone, a completion of the publisher ends the stream without demand.
#[test]
fn a_completion_behind_a_delivered_list_needs_no_demand() {
  let mut probe = Probe::from_elements_then_manual(vec![1, 2], 2, plain);
  probe.request(2).expect_next_n([1, 2]);
  probe.send_complete().expect_complete();
}

/// `StreamTestKit.scala:346-350` and `:1117-1119`: each call takes one `RequestMore`, and the demand of it
/// becomes the current pending requests. The input boundary asks for a whole buffer first, and for a half
/// of it behind each half that it has passed on (`ActorGraphInterpreter.scala:174,209-223,298`).
#[test]
fn expect_request_takes_one_signal_and_adds_its_demand() {
  let mut probe = Probe::manual_with_input_buffer(4, plain);
  assert_eq!(probe.upstream_requests(), 0, "no signal is taken yet");
  probe.expect_request();
  assert_eq!(probe.upstream_requests(), 4);
  assert!(refusal(|| {
    probe.expect_request();
  })
  .starts_with("timeout (3s) during expectMsg: expecting request()"));
  assert_eq!(probe.elapsed(), SINGLE_EXPECT, "the call waits before it fails");

  probe.request(2).send_next(1).send_next(2).expect_next_n([1, 2]);
  assert_eq!(probe.upstream_requests(), 2, "each element takes one of the demand");
  probe.expect_request();
  assert_eq!(probe.upstream_requests(), 4, "the half buffer is asked for again");
}

/// `StreamTestKit.scala:1117-1119`: a cancellation is no request, and it is taken all the same.
#[test]
fn expect_request_takes_and_refuses_a_cancellation() {
  for (constructor, mut probe) in each_with_a_publisher() {
    probe.expect_request().cancel();
    let refused = refusal(|| {
      probe.expect_request();
    });
    assert_eq!(
      refused, "expected: expecting request() signal but got unexpected message CancelSubscription",
      "{constructor}"
    );
    let gone = refusal(|| {
      probe.expect_cancellation();
    });
    assert!(gone.starts_with("timeout (3s) during fishForSpecificMessage"), "{constructor}: {gone}");
  }
}

/// `StreamTestKit.scala:324-329`: `sendNext` waits for demand, here until a timer lets an operator pull.
#[test]
fn send_next_waits_for_the_demand_that_a_timer_brings() {
  let mut probe = Probe::manual_with_input_buffer(1, delayed(Duration::from_secs(2)));
  probe.request(10);
  assert!(probe.upstream_has_room(), "the input buffer is asked for");
  probe.send_next(1);
  assert!(!probe.upstream_has_room(), "the buffer is full until the timer fires");
  assert_eq!(probe.elapsed(), Duration::ZERO);
  probe.send_next(2);
  assert_eq!(probe.elapsed(), Duration::from_secs(2));
  probe.expect_next_n([1, 2]);
}

/// `StreamTestKit.scala:1117-1119`: without demand `sendNext` fails after the time of an expectation.
#[test]
fn send_next_fails_after_it_waited_in_vain() {
  for (constructor, mut probe) in each_with_a_publisher() {
    probe.send_next(1).send_next(2);
    // The `Detacher` in front of `Concat` holds one more (`GraphStages.scala:89-127`).
    let extra = constructor == "from_elements_then_manual";
    if extra {
      probe.send_next(3);
    }
    let (before, refused) = (
      probe.elapsed(),
      refusal(|| {
        probe.send_next(4);
      }),
    );
    assert!(refused.starts_with("timeout (3s) during expectMsg: expecting request()"), "{constructor}: {refused}");
    assert_eq!(probe.elapsed() - before, SINGLE_EXPECT, "{constructor}");
  }
}

/// `StreamTestKit.scala:352-355` and `TestKit.scala:535-546`: the call waits, and it takes the signal.
#[test]
fn expect_cancellation_waits_and_takes_the_signal_once() {
  for (constructor, mut probe) in each_with_a_publisher() {
    let before = probe.elapsed();
    let refused = refusal(|| {
      probe.expect_cancellation();
    });
    assert!(refused.starts_with("timeout (3s) during fishForSpecificMessage"), "{constructor}: {refused}");
    assert_eq!(probe.elapsed() - before, SINGLE_EXPECT, "{constructor}: the call waits before it fails");
    probe.cancel().expect_cancellation();
    let again = refusal(|| {
      probe.expect_cancellation();
    });
    assert!(again.starts_with("timeout (3s) during fishForSpecificMessage"), "{constructor}: {again}");
    assert_eq!(probe.upstream_cancellation(), Some(None), "{constructor}: the cause can still be read");
  }
}

/// `TestKit.scala:535-546`: the call waits for a cancellation that comes within its time.
#[test]
fn expect_cancellation_waits_for_the_cancellation_that_a_timer_brings() {
  let timeout = Duration::from_secs(2);
  let mut probe = Probe::manual(|chain| {
    chain.via(|id, i, o, registry| InitialTimeoutStage::new(timeout).build_stage_logic(id, i, o, registry))
  });
  probe.expect_cancellation();
  assert_eq!(probe.elapsed(), timeout);
}

/// `TestKit.scala:535-546`: the signals before the cancellation are skipped, and their demand is lost.
#[test]
fn expect_cancellation_skips_the_requests_before_it() {
  let mut probe = Probe::manual_with_input_buffer(4, plain);
  probe.cancel().expect_cancellation();
  assert_eq!(probe.upstream_requests(), 0);
  assert!(!probe.upstream_has_room());
}

/// `ActorGraphInterpreter.scala:231-239`: a boundary that has completed does not cancel its publisher.
#[test]
fn a_completed_publisher_gets_no_cancellation() {
  for (constructor, mut probe) in each_with_a_publisher() {
    probe.send_next(1).send_next(2).send_complete().cancel();
    assert_eq!(probe.upstream_cancellation(), None, "{constructor}");
  }
}

/// `ActorGraphInterpreter.scala:241-242,264,280`: a boundary that downstream has cancelled ignores the rest.
#[test]
fn what_is_sent_behind_a_cancellation_is_ignored() {
  for (constructor, mut probe) in each_with_a_publisher() {
    probe.cancel().send_next(1).send_error(boom()).send_complete();
    assert!(probe.next_signal_within(Duration::ZERO).is_none(), "{constructor}");
    assert_eq!(probe.upstream_cancellation(), Some(None), "{constructor}");
  }
}

/// `ActorGraphInterpreter.scala:162-163`: an input buffer needs a size that is a power of two.
#[test]
fn an_input_buffer_has_a_size_that_is_a_power_of_two() {
  for size in [0, 3] {
    let refused = refusal(|| drop(Probe::manual_with_input_buffer(size, plain)));
    assert!(refused.starts_with("the input buffer size must be a power of two"), "{refused}");
  }
}
