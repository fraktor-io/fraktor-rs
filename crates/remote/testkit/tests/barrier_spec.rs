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

//! Port of `BarrierSpec.scala`: the barrier coordinator alone (lines 44-267), and behind a
//! controller (lines 269-556).

mod support {
  mod barrier_fixture;
  mod fixture;

  pub(super) use barrier_fixture::{once, BarrierFixture};
  pub(super) use fixture::{done, node, role, Fixture};
}

mod barrier {
  mod many_clients_test;
}

use std::time::Duration;

use fraktor_remote_testkit::testconductor::{
  barrier::BarrierData,
  controller::{ClientDisconnected, NodeInfo},
  fault::{
    BarrierEmptyError, BarrierTimeoutError, ClientLostError, DuplicateNodeError, FailedBarrierError, WrongBarrierError,
  },
  messages::{EnterBarrier, FailBarrier, RemoveClient, RemoveNode, ToClient},
};
use fraktor_testkit::{event_filter::EventFilter, fraktorspec::FraktorSpec, test_kit::TestProbe};

use crate::support::{done, node, once, role, BarrierFixture, Fixture};

const SECOND: Duration = Duration::from_secs(1);

/// The state at `barrier`, where only `arrived` waits. The deadline is the one that was `seen`.
fn waiting(clients: &[NodeInfo], barrier: &str, arrived: &TestProbe, seen: &BarrierData) -> BarrierData {
  assert!(seen.deadline.is_some(), "an open barrier has a deadline");
  let (clients, arrived) = (clients.to_vec(), vec![arrived.ref_handle()]);
  BarrierData { clients, barrier: barrier.to_owned(), arrived, deadline: seen.deadline }
}

/// "register clients and remove them" (`BarrierSpec.scala:46-55`).
#[test]
fn a_barrier_coordinator_must_register_clients_and_remove_them() {
  let mut spec = FraktorSpec::new("BarrierSpec");
  let b = spec.barrier();
  spec.tell(&b, node("a", spec.system().dead_letters()));
  spec.tell(&b, RemoveClient { name: role("b") });
  spec.tell(&b, RemoveClient { name: role("a") });
  spec.intercept(&once::<BarrierEmptyError>(), |spec| spec.tell(&b, RemoveClient { name: role("a") }));
  let failure: BarrierEmptyError = spec.expect_failed(&b, 3 * SECOND);
  let message = "cannot remove RoleName(a): no client to remove".to_owned();
  assert_eq!(failure, BarrierEmptyError { data: BarrierData::default(), message });
  spec.finish(&b);
}

/// "register clients and disconnect them" (`BarrierSpec.scala:57-64`).
#[test]
fn a_barrier_coordinator_must_register_clients_and_disconnect_them() {
  let mut spec = FraktorSpec::new("BarrierSpec");
  let b = spec.barrier();
  spec.tell(&b, node("a", spec.system().dead_letters()));
  spec.tell(&b, ClientDisconnected { name: role("b") });
  spec.quiet(SECOND);
  spec.tell(&b, ClientDisconnected { name: role("a") });
  spec.quiet(SECOND);
  spec.finish(&b);
}

/// "fail entering barrier when nobody registered" (`BarrierSpec.scala:66-70`).
#[test]
fn a_barrier_coordinator_must_fail_entering_barrier_when_nobody_registered() {
  let mut spec = FraktorSpec::new("BarrierSpec");
  let b = spec.barrier();
  spec.tell(&b, EnterBarrier { name: "bar1".to_owned(), timeout: None });
  assert_eq!(spec.expect_msg_type::<ToClient>(), ToClient::barrier_result("bar1", false));
  spec.finish(&b);
}

/// "enter barrier" (`BarrierSpec.scala:72-84`).
#[test]
fn a_barrier_coordinator_must_enter_barrier() {
  let mut spec = FraktorSpec::new("BarrierSpec");
  let barrier = spec.barrier();
  let [mut a, mut b] = spec.probes();
  spec.tell(&barrier, node("a", a.ref_handle()));
  spec.tell(&barrier, node("b", b.ref_handle()));
  spec.enter(&a, &barrier, "bar2");
  spec.no_msg([&mut a, &mut b]);
  spec.within(2 * SECOND, |spec| {
    spec.enter(&b, &barrier, "bar2");
    spec.passes("bar2", [&mut a, &mut b]);
  });
  spec.finish(&barrier);
}

/// "enter barrier with joining node" (`BarrierSpec.scala:86-101`).
#[test]
fn a_barrier_coordinator_must_enter_barrier_with_joining_node() {
  let mut spec = FraktorSpec::new("BarrierSpec");
  let barrier = spec.barrier();
  let [mut a, mut b, mut c] = spec.probes();
  spec.tell(&barrier, node("a", a.ref_handle()));
  spec.tell(&barrier, node("b", b.ref_handle()));
  spec.enter(&a, &barrier, "bar3");
  spec.tell(&barrier, node("c", c.ref_handle()));
  spec.enter(&b, &barrier, "bar3");
  spec.no_msg([&mut a, &mut b, &mut c]);
  spec.within(2 * SECOND, |spec| {
    spec.enter(&c, &barrier, "bar3");
    spec.passes("bar3", [&mut a, &mut b, &mut c]);
  });
  spec.finish(&barrier);
}

/// "enter barrier with leaving node" (`BarrierSpec.scala:103-120`).
#[test]
fn a_barrier_coordinator_must_enter_barrier_with_leaving_node() {
  let mut spec = FraktorSpec::new("BarrierSpec");
  let barrier = spec.barrier();
  let mut probes = spec.probes();
  spec.register(&barrier, ["a", "b", "c"], &probes);
  let [a, b, c] = &mut probes;
  spec.enter(a, &barrier, "bar4");
  spec.enter(b, &barrier, "bar4");
  spec.tell(&barrier, RemoveClient { name: role("a") });
  spec.tell(&barrier, ClientDisconnected { name: role("a") });
  spec.no_msg([a, b, c]);
  spec.within(2 * SECOND, |spec| {
    spec.tell(&barrier, RemoveClient { name: role("c") });
    spec.passes("bar4", [b]);
  });
  spec.tell(&barrier, ClientDisconnected { name: role("c") });
  spec.no_msg([a, b, c]);
  spec.finish(&barrier);
}

/// "leave barrier when last arrived is removed" (`BarrierSpec.scala:122-131`).
#[test]
fn a_barrier_coordinator_must_leave_barrier_when_last_arrived_is_removed() {
  let mut spec = FraktorSpec::new("BarrierSpec");
  let barrier = spec.barrier();
  let mut probes = spec.probes();
  spec.register(&barrier, ["a", "b"], &probes);
  let [a, b] = &mut probes;
  spec.enter(a, &barrier, "bar5");
  spec.tell(&barrier, RemoveClient { name: role("a") });
  spec.enter(b, &barrier, "foo");
  spec.passes("foo", [b]);
  spec.no_msg([a]);
  spec.finish(&barrier);
}

/// "fail barrier with disconnecing node" (`BarrierSpec.scala:133-152`).
#[test]
fn a_barrier_coordinator_must_fail_barrier_with_disconnecing_node() {
  let mut spec = FraktorSpec::new("BarrierSpec");
  let barrier = spec.barrier();
  let probes = spec.probes();
  spec.register(&barrier, ["a", "b"], &probes);
  let [a, _] = &probes;
  spec.enter(a, &barrier, "bar6");
  spec.intercept(&once::<ClientLostError>(), |spec| spec.tell(&barrier, ClientDisconnected { name: role("b") }));
  let failure: ClientLostError = spec.expect_failed(&barrier, 3 * SECOND);
  let data = waiting(&[node("a", a.ref_handle())], "bar6", a, &failure.data);
  assert_eq!(failure, ClientLostError { data, client: role("b") });
  spec.finish(&barrier);
}

/// "fail barrier with disconnecing node who already arrived" (`BarrierSpec.scala:154-176`).
#[test]
fn a_barrier_coordinator_must_fail_barrier_with_disconnecing_node_who_already_arrived() {
  let mut spec = FraktorSpec::new("BarrierSpec");
  let barrier = spec.barrier();
  let probes = spec.probes();
  spec.register(&barrier, ["a", "b", "c"], &probes);
  let [a, b, c] = &probes;
  spec.enter(a, &barrier, "bar7");
  spec.enter(b, &barrier, "bar7");
  spec.intercept(&once::<ClientLostError>(), |spec| spec.tell(&barrier, ClientDisconnected { name: role("b") }));
  let failure: ClientLostError = spec.expect_failed(&barrier, 3 * SECOND);
  let data = waiting(&[node("a", a.ref_handle()), node("c", c.ref_handle())], "bar7", a, &failure.data);
  assert_eq!(failure, ClientLostError { data, client: role("b") });
  spec.finish(&barrier);
}

/// "fail when entering wrong barrier" (`BarrierSpec.scala:178-199`).
#[test]
fn a_barrier_coordinator_must_fail_when_entering_wrong_barrier() {
  let mut spec = FraktorSpec::new("BarrierSpec");
  let barrier = spec.barrier();
  let probes = spec.probes();
  spec.register(&barrier, ["a", "b"], &probes);
  let [a, b] = &probes;
  spec.enter(a, &barrier, "bar8");
  spec.intercept(&once::<WrongBarrierError>(), |spec| spec.enter(b, &barrier, "foo"));
  let failure: WrongBarrierError = spec.expect_failed(&barrier, 3 * SECOND);
  let data = waiting(&[node("a", a.ref_handle()), node("b", b.ref_handle())], "bar8", a, &failure.data);
  let text = "RoleName(b) tried to enter 'foo' while we were waiting for 'bar8'";
  assert_eq!(failure.to_string(), text);
  assert_eq!(failure, WrongBarrierError { barrier: "foo".to_owned(), client: b.ref_handle(), data });
  spec.finish(&barrier);
}

/// "fail barrier after first failure" (`BarrierSpec.scala:201-222`).
#[test]
fn a_barrier_coordinator_must_fail_barrier_after_first_failure() {
  let mut spec = FraktorSpec::new("BarrierSpec");
  let barrier = spec.barrier();
  let [mut a] = spec.probes();
  spec.intercept(&once::<BarrierEmptyError>(), |spec| spec.tell(&barrier, RemoveClient { name: role("a") }));
  let failure: BarrierEmptyError = spec.expect_failed(&barrier, 3 * SECOND);
  assert_eq!(failure.data, BarrierData::default());
  assert_eq!(failure.to_string(), "cannot remove RoleName(a): no client to remove");
  spec.tell(&barrier, node("a", a.ref_handle()));
  spec.enter(&a, &barrier, "bar9");
  spec.fails("bar9", [&mut a]);
  spec.finish(&barrier);
}

/// "fail after barrier timeout" (`BarrierSpec.scala:224-243`).
#[test]
fn a_barrier_coordinator_must_fail_after_barrier_timeout() {
  let mut spec = FraktorSpec::new("BarrierSpec");
  let barrier = spec.barrier();
  let probes = spec.probes();
  spec.register(&barrier, ["a", "b"], &probes);
  let [a, b] = &probes;
  spec.enter(a, &barrier, "bar10");
  let failure: BarrierTimeoutError =
    spec.intercept(&once::<BarrierTimeoutError>(), |spec| spec.expect_failed(&barrier, 7 * SECOND));
  let data = waiting(&[node("a", a.ref_handle()), node("b", b.ref_handle())], "bar10", a, &failure.data);
  assert_eq!(failure, BarrierTimeoutError { data });
  spec.finish(&barrier);
}

/// "fail if a node registers twice" (`BarrierSpec.scala:245-261`).
#[test]
fn a_barrier_coordinator_must_fail_if_a_node_registers_twice() {
  let mut spec = FraktorSpec::new("BarrierSpec");
  let barrier = spec.barrier();
  let [a, b] = spec.probes();
  let (first, second) = (node("a", a.ref_handle()), node("a", b.ref_handle()));
  spec.tell(&barrier, first.clone());
  spec.intercept(&once::<DuplicateNodeError>(), |spec| spec.tell(&barrier, second.clone()));
  let failure: DuplicateNodeError = spec.expect_failed(&barrier, 3 * SECOND);
  let data = BarrierData { clients: vec![first], ..BarrierData::default() };
  assert_eq!(failure, DuplicateNodeError { data, node: second });
  spec.finish(&barrier);
}

/// "finally have no failure messages left" (`BarrierSpec.scala:263-265`).
#[test]
fn a_barrier_coordinator_must_finally_have_no_failure_messages_left() {
  let mut spec = FraktorSpec::new("BarrierSpec");
  let barrier = spec.barrier();
  spec.intercept(&once::<BarrierEmptyError>(), |spec| spec.tell(&barrier, RemoveClient { name: role("a") }));
  spec.expect_failed::<BarrierEmptyError>(&barrier, 3 * SECOND);
  spec.quiet(SECOND);
  spec.finish(&barrier);
}

/// "register clients and remove them" (`BarrierSpec.scala:271-282`).
#[test]
fn a_controller_must_register_clients_and_remove_them() {
  let mut spec = FraktorSpec::new("BarrierSpec");
  let b = spec.controller(1);
  spec.tell(&b, node("a", spec.test_actor()));
  assert_eq!(spec.expect_msg_type::<ToClient>(), done());
  spec.tell(&b, RemoveNode { node: role("b") });
  spec.tell(&b, RemoveNode { node: role("a") });
  let warning = EventFilter::warning().start("cannot remove").with_occurrences(1);
  spec.intercept(&warning, |spec| spec.tell(&b, RemoveNode { node: role("a") }));
  spec.quiet(5 * SECOND);
  spec.finish(&b);
}

/// "register clients and disconnect them" (`BarrierSpec.scala:284-293`).
#[test]
fn a_controller_must_register_clients_and_disconnect_them() {
  let mut spec = FraktorSpec::new("BarrierSpec");
  let b = spec.controller(1);
  spec.tell(&b, node("a", spec.test_actor()));
  assert_eq!(spec.expect_msg_type::<ToClient>(), done());
  spec.tell(&b, ClientDisconnected { name: role("b") });
  spec.quiet(SECOND);
  spec.tell(&b, ClientDisconnected { name: role("a") });
  spec.quiet(SECOND);
  spec.finish(&b);
}

/// "fail entering barrier when nobody registered" (`BarrierSpec.scala:295-300`).
#[test]
fn a_controller_must_fail_entering_barrier_when_nobody_registered() {
  let mut spec = FraktorSpec::new("BarrierSpec");
  let b = spec.controller(0);
  spec.tell(&b, EnterBarrier { name: "b".to_owned(), timeout: None });
  assert_eq!(spec.expect_msg_type::<ToClient>(), ToClient::barrier_result("b", false));
  spec.finish(&b);
}

/// "enter barrier" (`BarrierSpec.scala:302-317`).
#[test]
fn a_controller_must_enter_barrier() {
  let mut spec = FraktorSpec::new("BarrierSpec");
  let (barrier, [mut a, mut b]) = spec.started(["a", "b"]);
  spec.enter(&a, &barrier, "bar11");
  spec.no_msg([&mut a, &mut b]);
  spec.within(2 * SECOND, |spec| {
    spec.enter(&b, &barrier, "bar11");
    spec.passes("bar11", [&mut a, &mut b]);
  });
  spec.finish(&barrier);
}

/// "enter barrier with joining node" (`BarrierSpec.scala:319-338`).
#[test]
fn a_controller_must_enter_barrier_with_joining_node() {
  let mut spec = FraktorSpec::new("BarrierSpec");
  let (barrier, [mut a, mut b]) = spec.started(["a", "b"]);
  let [mut c] = spec.probes();
  spec.enter(&a, &barrier, "bar12");
  spec.tell(&barrier, node("c", c.ref_handle()));
  assert_eq!(c.expect_msg_type::<ToClient>(), done());
  spec.enter(&b, &barrier, "bar12");
  spec.no_msg([&mut a, &mut b, &mut c]);
  spec.within(2 * SECOND, |spec| {
    spec.enter(&c, &barrier, "bar12");
    spec.passes("bar12", [&mut a, &mut b, &mut c]);
  });
  spec.finish(&barrier);
}

/// "enter barrier with leaving node" (`BarrierSpec.scala:340-361`).
#[test]
fn a_controller_must_enter_barrier_with_leaving_node() {
  let mut spec = FraktorSpec::new("BarrierSpec");
  let (barrier, [mut a, mut b, mut c]) = spec.started(["a", "b", "c"]);
  spec.enter(&a, &barrier, "bar13");
  spec.enter(&b, &barrier, "bar13");
  spec.tell(&barrier, RemoveNode { node: role("a") });
  spec.tell(&barrier, ClientDisconnected { name: role("a") });
  spec.no_msg([&mut a, &mut b, &mut c]);
  spec.within(2 * SECOND, |spec| {
    spec.tell(&barrier, RemoveNode { node: role("c") });
    spec.passes("bar13", [&mut b]);
  });
  spec.tell(&barrier, ClientDisconnected { name: role("c") });
  spec.no_msg([&mut a, &mut b, &mut c]);
  spec.finish(&barrier);
}

/// "leave barrier when last arrived is removed" (`BarrierSpec.scala:363-375`).
#[test]
fn a_controller_must_leave_barrier_when_last_arrived_is_removed() {
  let mut spec = FraktorSpec::new("BarrierSpec");
  let (barrier, [mut a, mut b]) = spec.started(["a", "b"]);
  spec.enter(&a, &barrier, "bar14");
  spec.tell(&barrier, RemoveNode { node: role("a") });
  spec.enter(&b, &barrier, "foo");
  spec.passes("foo", [&mut b]);
  spec.no_msg([&mut a]);
  spec.finish(&barrier);
}

/// "fail barrier with disconnecing node" (`BarrierSpec.scala:377-393`).
#[test]
fn a_controller_must_fail_barrier_with_disconnecing_node() {
  let mut spec = FraktorSpec::new("BarrierSpec");
  let (barrier, [mut a, _b]) = spec.started(["a", "b"]);
  spec.enter(&a, &barrier, "bar15");
  spec.tell(&barrier, ClientDisconnected { name: role("unknown") });
  spec.no_msg([&mut a]);
  spec.intercept(&once::<ClientLostError>(), |spec| spec.tell(&barrier, ClientDisconnected { name: role("b") }));
  spec.fails("bar15", [&mut a]);
  spec.finish(&barrier);
}

/// "fail barrier with disconnecing node who already arrived" (`BarrierSpec.scala:395-413`).
#[test]
fn a_controller_must_fail_barrier_with_disconnecing_node_who_already_arrived() {
  let mut spec = FraktorSpec::new("BarrierSpec");
  let (barrier, [mut a, mut b, _c]) = spec.started(["a", "b", "c"]);
  spec.enter(&a, &barrier, "bar16");
  spec.enter(&b, &barrier, "bar16");
  spec.intercept(&once::<ClientLostError>(), |spec| spec.tell(&barrier, ClientDisconnected { name: role("b") }));
  spec.fails("bar16", [&mut a]);
  spec.no_msg([&mut b]);
  spec.finish(&barrier);
}

/// "fail when entering wrong barrier" (`BarrierSpec.scala:415-431`).
#[test]
fn a_controller_must_fail_when_entering_wrong_barrier() {
  let mut spec = FraktorSpec::new("BarrierSpec");
  let (barrier, [mut a, mut b]) = spec.started(["a", "b"]);
  spec.enter(&a, &barrier, "bar17");
  spec.intercept(&once::<WrongBarrierError>(), |spec| spec.enter(&b, &barrier, "foo"));
  spec.fails("bar17", [&mut a]);
  spec.fails("foo", [&mut b]);
  spec.finish(&barrier);
}

/// "fail after barrier timeout" (`BarrierSpec.scala:433-450`).
#[test]
fn a_controller_must_fail_after_barrier_timeout() {
  let mut spec = FraktorSpec::new("BarrierSpec");
  let (barrier, [mut a, mut b]) = spec.started(["a", "b"]);
  spec.enter_within(&a, &barrier, "bar18", 2 * SECOND);
  spec.intercept(&once::<BarrierTimeoutError>(), |spec| spec.quiet(4 * SECOND));
  spec.enter(&b, &barrier, "bar18");
  spec.fails("bar18", [&mut a, &mut b]);
  spec.finish(&barrier);
}

/// "fail if a node registers twice" (`BarrierSpec.scala:452-464`).
#[test]
fn a_controller_must_fail_if_a_node_registers_twice() {
  let mut spec = FraktorSpec::new("BarrierSpec");
  let controller = spec.controller(2);
  let [mut a, mut b] = spec.probes();
  spec.tell(&controller, node("a", a.ref_handle()));
  spec.intercept(&once::<DuplicateNodeError>(), |spec| spec.tell(&controller, node("a", b.ref_handle())));
  spec.fails("initial startup", [&mut a, &mut b]);
  spec.finish(&controller);
}

/// "fail subsequent barriers if a node registers twice" (`BarrierSpec.scala:466-480`).
#[test]
fn a_controller_must_fail_subsequent_barriers_if_a_node_registers_twice() {
  let mut spec = FraktorSpec::new("BarrierSpec");
  let controller = spec.controller(1);
  let [mut a, mut b] = spec.probes();
  spec.tell(&controller, node("a", a.ref_handle()));
  assert_eq!(a.expect_msg_type::<ToClient>(), done());
  spec.intercept(&once::<DuplicateNodeError>(), |spec| {
    spec.tell(&controller, node("a", b.ref_handle()));
    spec.fails("initial startup", [&mut b]);
  });
  spec.enter(&a, &controller, "bar19");
  spec.fails("bar19", [&mut a]);
  spec.finish(&controller);
}

/// "fail subsequent barriers after forced failure" (`BarrierSpec.scala:482-502`).
#[test]
fn a_controller_must_fail_subsequent_barriers_after_forced_failure() {
  let mut spec = FraktorSpec::new("BarrierSpec");
  let (barrier, [mut a, mut b]) = spec.started(["a", "b"]);
  spec.enter_within(&a, &barrier, "bar20", 2 * SECOND);
  spec.intercept(&once::<FailedBarrierError>(), |spec| {
    b.send(&barrier, FailBarrier { name: "bar20".to_owned() });
    spec.fails("bar20", [&mut a]);
    let quiet = spec.dilated(SECOND);
    b.expect_no_message(quiet);
  });
  spec.enter(&a, &barrier, "bar21");
  spec.enter(&b, &barrier, "bar21");
  spec.fails("bar21", [&mut a, &mut b]);
  spec.finish(&barrier);
}

/// "timeout within the shortest timeout if the new timeout is shorter" (`BarrierSpec.scala:504-526`).
#[test]
fn a_controller_must_timeout_within_the_shortest_timeout_if_the_new_timeout_is_shorter() {
  let mut spec = FraktorSpec::new("BarrierSpec");
  let (barrier, [mut a, mut b, mut c]) = spec.started(["a", "b", "c"]);
  spec.enter_within(&a, &barrier, "bar22", 10 * SECOND);
  spec.enter_within(&b, &barrier, "bar22", 2 * SECOND);
  spec.intercept(&once::<BarrierTimeoutError>(), |spec| spec.quiet(4 * SECOND));
  spec.enter(&c, &barrier, "bar22");
  spec.fails("bar22", [&mut a, &mut b, &mut c]);
  spec.finish(&barrier);
}

/// "timeout within the shortest timeout if the new timeout is longer" (`BarrierSpec.scala:528-550`).
#[test]
fn a_controller_must_timeout_within_the_shortest_timeout_if_the_new_timeout_is_longer() {
  let mut spec = FraktorSpec::new("BarrierSpec");
  let (barrier, [mut a, mut b, mut c]) = spec.started(["a", "b", "c"]);
  spec.enter_within(&a, &barrier, "bar23", 2 * SECOND);
  spec.enter_within(&b, &barrier, "bar23", 10 * SECOND);
  spec.intercept(&once::<BarrierTimeoutError>(), |spec| spec.quiet(4 * SECOND));
  spec.enter(&c, &barrier, "bar23");
  spec.fails("bar23", [&mut a, &mut b, &mut c]);
  spec.finish(&barrier);
}

/// "finally have no failure messages left" (`BarrierSpec.scala:552-554`).
#[test]
fn a_controller_must_finally_have_no_failure_messages_left() {
  let mut spec = FraktorSpec::new("BarrierSpec");
  let (barrier, [mut a, b]) = spec.started(["a", "b"]);
  spec.enter(&a, &barrier, "last");
  spec.intercept(&once::<WrongBarrierError>(), |spec| spec.enter(&b, &barrier, "other"));
  spec.fails("last", [&mut a]);
  spec.quiet(SECOND);
  spec.finish(&barrier);
}
