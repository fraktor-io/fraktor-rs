// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2016-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Control.scala and SystemMessageDelivery.scala on running streams.

extern crate fraktor_remote_testkit;

mod support {
  mod control_stream;
  mod test_host;
  mod test_node;
  mod test_time;

  pub(super) use control_stream::{
    delivery, delivery_stage, msg, numbered, recv, reply, wait, Delivery, Host, Report, TestAssociation, RESEND,
  };
  pub(super) use test_time::TestTime;
}

use std::{
  sync::{mpsc, Arc},
  time::Duration,
};

use fraktor_actor_kernel_domain::actor::Address;
use fraktor_remote_kernel::kernel::{
  artery::control_stages::{
    DeliveryInput, InboundControlJunctionStage, OutboundControlJunctionStage, SystemMessageAckerStage,
  },
  control::{HandshakeReq, UniqueAddress},
  control_junction::JunctionMessage::{Control, Ordinary},
  handshake::OutboundItem,
  system_message::delivery::DeliveryItem,
};
use fraktor_remote_kernel_domain::system_message::ReplyKind::{Ack, Nack};
use fraktor_stream_kernel::kernel::stage::callback::AsyncCallback;
use support::{
  delivery, delivery_stage, msg, numbered, recv, reply, wait, Delivery, Host, Report, TestAssociation, TestTime, RESEND,
};

/// OutboundControlJunctionSpec.scala:44-69
#[test]
fn side_channel_can_use_an_outstanding_pull() {
  let host = Host::new(true);
  let run = host.run(OutboundControlJunctionStage::new(2));
  run.mat.send_control_message(1);
  assert_eq!(run.next(), Control(1));
  run.send(2);
  assert_eq!(run.next(), Ordinary(2));
  run.mat.send_control_message(3);
  assert_eq!(run.next(), Control(3));
}

/// InboundControlJunctionSpec.scala:54-82 and Control.scala:136-147
#[test]
fn control_is_consumed_with_and_without_observers() {
  let host = Host::new(true);
  let run = host.run(InboundControlJunctionStage::new());
  let (tx, rx) = mpsc::channel();
  let observer = Arc::new(move |item: Option<&i32>| tx.send(item.copied()).unwrap());
  let attached = run.mat.attach(observer.clone());
  wait(|| attached.value()).unwrap();
  run.send(Ordinary(1));
  run.send(Control(2));
  run.send(Control(3));
  assert_eq!(recv(&rx), Some(2));
  assert_eq!(recv(&rx), Some(3));
  run.mat.detach(observer);
  run.send(Control(4));
  run.send(Ordinary(5));
  assert_eq!([run.next(), run.next()], [1, 5]);
  run.finish();
  run.completed();
  assert!(rx.try_recv().is_err());
}

/// SystemMessageAckerSpec.scala:54-131
#[test]
fn cumulative_replies_are_independent_per_origin() {
  let host = Host::new(true);
  let (tx, rx) = mpsc::channel();
  let run = host.run(SystemMessageAckerStage::new(9, move |to, reply| tx.send((to, reply)).unwrap()));
  for (sender, n, kind, highest) in
    [(1, 2, Nack, 0), (1, 1, Ack, 1), (1, 2, Ack, 2), (1, 1, Ack, 2), (2, 1, Ack, 1), (2, 3, Nack, 1), (2, 2, Ack, 2)]
  {
    run.send((sender, msg(n)));
    assert_eq!(recv(&rx), (sender, reply(kind, 9, highest)));
  }
  run.finish();
  run.completed();
  assert_eq!(run.output.try_iter().collect::<Vec<_>>(), [1, 2, 1, 2]);
}

/// SystemMessageDelivery.scala:409-412. The message between two numbered ones changes no numbering.
#[test]
fn acker_passes_unsequenced_messages_without_a_reply() {
  let host = Host::new(true);
  let (tx, rx) = mpsc::channel();
  let run = host.run(SystemMessageAckerStage::new(9, move |to, reply| tx.send((to, reply)).unwrap()));
  for item in [msg(1), DeliveryItem::Unsequenced(7), msg(2)] {
    run.send((1, item));
  }
  run.finish();
  run.completed();
  assert_eq!(run.output.try_iter().collect::<Vec<_>>(), [1, 7, 2]);
  assert_eq!(rx.try_iter().collect::<Vec<_>>(), [(1, reply(Ack, 9, 1)), (1, reply(Ack, 9, 2))]);
}

/// SystemMessageDeliverySpec.scala:196-331
#[test]
fn only_the_current_peer_can_drain_a_closing_stream() {
  let mut host = Host::new(false);
  let (control, run, _reports) = delivery(&host, 3);
  host.settle();
  for n in 1..=3 {
    run.system(n);
    host.settle();
    assert_eq!(run.item(), msg(n));
  }
  run.finish();
  for response in [reply(Nack, 9, 1), reply(Ack, 8, 3)] {
    host.settle();
    control.send(Control(response));
  }
  host.node.advance(after(RESEND));
  assert_eq!([run.item(), run.item()], [msg(2), msg(3)]);
  control.send(Control(reply(Ack, 9, 3)));
  host.settle();
  run.completed();
}

/// SystemMessageDelivery.scala:131-138,147-156,295-300
#[test]
fn give_up_stops_retries_and_quarantines_pending_messages() {
  let mut host = Host::new(false);
  let (_control, run, reports) = delivery(&host, 1);
  host.settle();
  run.system(1);
  host.settle();
  assert_eq!(run.item(), msg(1));
  host.node.advance(TestTime::dilated(Duration::from_secs(6)));
  let error = wait(|| run.end.value()).expect_err("give up fails the stream");
  assert!(error.to_string().contains("gave up"), "{error}");
  assert_eq!([recv(&reports), recv(&reports)], [Report::DeadLetter(1), Report::Quarantined]);
  host.node.advance(TestTime::dilated(Duration::from_secs(1)));
  assert!(run.output.try_recv().is_err());
}

/// SystemMessageDeliverySpec.scala:230-256. Lose the first transmission and feed
/// cumulative replies back through both junctions.
#[test]
fn lost_first_message_is_recovered_once_in_order() {
  let mut host = Host::new(false);
  let (control, run, reports) = delivery(&host, 2);
  let outbound = host.run(OutboundControlJunctionStage::new(4));
  let ingress = outbound.mat.clone();
  let acker = host.run(SystemMessageAckerStage::new(9, move |to, r| {
    assert_eq!(to, 1);
    ingress.send_control_message(r);
  }));
  host.settle();
  for n in 1..=2 {
    run.system(n);
    host.settle();
  }
  run.finish();
  assert_eq!(run.item(), msg(1));
  // Hands `item` to the acker, and its reply back to the delivery stage.
  let exchange = |host: &mut Host, item| {
    acker.send((1, item));
    host.settle();
    let Control(answer) = outbound.next() else { panic!("a reply is a control message") };
    control.send(Control(answer));
    host.settle();
    answer
  };
  // The first message is lost, so the second one arrives alone. Its reply releases nothing.
  assert_eq!(exchange(&mut host, run.item()), reply(Nack, 9, 0));
  host.node.advance(after(RESEND));
  for n in 1..=2 {
    assert_eq!(exchange(&mut host, run.item()), reply(Ack, 9, n));
    assert_eq!(acker.next(), n);
  }
  run.completed();
  assert!(reports.try_recv().is_err());
}

/// Control.scala:144-147 and SystemMessageDelivery.scala:171-177
#[test]
fn subject_completion_disposes_pending_delivery() {
  let host = Host::new(true);
  let (control, run, reports) = delivery(&host, 1);
  run.system(1);
  assert_eq!(run.item(), msg(1));
  control.finish();
  run.completed();
  assert_eq!([recv(&reports), recv(&reports)], [Report::DeadLetter(1), Report::Quarantined]);
}

/// Control.scala:144-147 and SystemMessageDelivery.scala:122-129,171-177.
#[test]
fn attachment_to_a_closed_subject_does_not_leave_an_open_stream() {
  let host = Host::new(true);
  let control = host.run(InboundControlJunctionStage::new());
  control.finish();
  control.completed();
  let (association, reports) = TestAssociation::new();
  let stream = host.run(delivery_stage(2, Duration::from_secs(2), control.mat, &association));
  stream.completed();
  assert!(reports.try_recv().is_err(), "no message was admitted");
}

/// The junction has no `onUpstreamFinish` (Control.scala:195-256), so the default completes the
/// stage at once and the buffer goes with it (GraphStage.scala:2128).
#[test]
fn upstream_finish_completes_the_outbound_junction_without_draining() {
  let mut host = Host::new(false);
  let (run, ask) = host.run_valve(OutboundControlJunctionStage::new(2));
  ask.invoke(());
  host.settle();
  run.mat.send_control_message(1);
  host.settle();
  assert_eq!(run.next(), Control(1));
  run.send(2);
  run.finish();
  host.settle();
  run.completed();
  assert!(run.output.try_recv().is_err());
}

/// Every admitted message schedules the tick again under the same key, which cancels the active timer
/// (SystemMessageDelivery.scala:261, GraphStage.scala:1999-2005).
#[test]
fn each_admitted_message_restarts_the_resend_timer() {
  let mut host = Host::new(false);
  let (_control, run, _reports) = delivery(&host, 2);
  host.settle();
  for n in 1..=2 {
    run.system(n);
    host.settle();
    assert_eq!(run.item(), msg(n));
    host.node.advance(TestTime::dilated(Duration::from_millis(60)));
  }
  assert!(run.output.try_recv().is_err(), "120 ms after the first message, 60 ms after the second");
  host.node.advance(after(Duration::from_millis(40)));
  assert_eq!([run.item(), run.item()], [msg(1), msg(2)]);
}

/// A `Nack` only acknowledges the prefix. The scheduled tick resends the rest
/// (SystemMessageDelivery.scala:183-194).
#[test]
fn nack_leaves_the_resend_to_the_scheduled_tick() {
  let mut host = Host::new(false);
  let (control, run, _reports) = delivery(&host, 2);
  host.settle();
  for n in 1..=2 {
    run.system(n);
    host.settle();
    assert_eq!(run.item(), msg(n));
  }
  control.send(Control(reply(Nack, 9, 1)));
  host.node.advance(TestTime::dilated(Duration::from_millis(90)));
  assert!(run.output.try_recv().is_err(), "resent before the tick");
  host.node.advance(after(Duration::from_millis(10)));
  assert_eq!(run.item(), msg(2));
  assert!(run.output.try_recv().is_err(), "resent the acknowledged message");
}

/// The scheduler rounds a deadline up to its next tick, which is 10 ms long.
fn after(delay: Duration) -> Duration {
  TestTime::dilated(delay) + Duration::from_millis(10)
}

/// A delivery stage whose outlet has demand only when the test asks.
struct Lane {
  host: Host,
  association: TestAssociation,
  reports: mpsc::Receiver<Report>,
  run: Delivery,
  ask: AsyncCallback<()>,
}

impl Lane {
  fn new() -> Self {
    let mut host = Host::new(false);
    let control = host.run(InboundControlJunctionStage::new());
    let (association, reports) = TestAssociation::new();
    let (run, ask) = host.run_valve(delivery_stage(2, Duration::from_secs(5), control.mat, &association));
    host.settle();
    Self { host, association, reports, run, ask }
  }

  fn ask(&mut self) {
    self.ask.invoke(());
    self.host.settle();
  }

  fn send(&mut self, input: DeliveryInput<u64>) {
    self.run.send(OutboundItem::User(input));
    self.host.settle();
  }

  fn request(&mut self) {
    self.run.send(OutboundItem::HandshakeReq(request()));
    self.host.settle();
  }

  /// Sends message `n` while there is demand, and checks its number.
  fn admit(&mut self, seq_no: u64, n: u64) {
    self.ask();
    self.send(DeliveryInput::System(n));
    assert_eq!(self.sent(), [OutboundItem::User(numbered(seq_no, n))]);
  }

  fn tick(&mut self) {
    self.host.node.advance(after(RESEND));
  }

  fn sent(&self) -> Vec<OutboundItem<DeliveryItem<u64>>> {
    self.run.output.try_iter().collect()
  }

  fn reports(&self) -> Vec<Report> {
    self.reports.try_iter().collect()
  }
}

fn request() -> HandshakeReq {
  let address = |port| Address::with_host_port("pekko", "peer", "127.0.0.1", port);
  HandshakeReq::new(UniqueAddress::new(address(25520), 1), address(25521))
}

fn other(n: u64) -> OutboundItem<DeliveryItem<u64>> {
  OutboundItem::User(DeliveryItem::Unsequenced(n))
}

/// SystemMessageDelivery.scala:284-291. The number of the next system message shows that the other
/// message took none.
#[test]
fn unsequenced_messages_pass_the_delivery_stage() {
  let mut lane = Lane::new();
  lane.ask();
  lane.send(DeliveryInput::Other(7));
  assert_eq!(lane.sent(), [other(7)]);
  lane.admit(1, 1);
  lane.tick();
  lane.ask();
  assert_eq!(lane.sent(), [OutboundItem::User(msg(1))], "only the system message is resent");
}

/// SystemMessageDelivery.scala:284-291. A retry takes the demand while the stage waits for its next
/// element.
#[test]
fn unsequenced_messages_wait_behind_the_resends() {
  let mut lane = Lane::new();
  lane.admit(1, 1);
  lane.admit(2, 2);
  lane.ask();
  lane.tick();
  lane.send(DeliveryInput::Other(7));
  assert_eq!(lane.sent(), [OutboundItem::User(msg(1))]);
  lane.ask();
  lane.ask();
  assert_eq!(lane.sent(), [OutboundItem::User(msg(2)), other(7)]);
}

/// SystemMessageDelivery.scala:274-277
#[test]
fn handshake_requests_pass_with_demand_and_are_dropped_without() {
  let mut lane = Lane::new();
  lane.ask();
  lane.request();
  assert_eq!(lane.sent(), [OutboundItem::HandshakeReq(request())]);
  lane.admit(1, 1);
  lane.ask();
  lane.tick();
  assert_eq!(lane.sent(), [OutboundItem::User(msg(1))]);
  lane.request();
  lane.admit(2, 2);
}

/// SystemMessageDelivery.scala:278-283,302-316. A clear loses the pending message without a quarantine.
#[test]
fn clear_notice_restarts_the_numbering() {
  let mut lane = Lane::new();
  lane.admit(1, 1);
  lane.ask();
  lane.send(DeliveryInput::Clear(2));
  assert_eq!(lane.reports(), [], "the stage has not seen the second incarnation");
  lane.send(DeliveryInput::Clear(1));
  assert_eq!(lane.reports(), [Report::DeadLetter(1)]);
  lane.tick();
  assert_eq!(lane.sent(), [], "nothing is left to resend");
  lane.send(DeliveryInput::System(2));
  assert_eq!(lane.sent(), [OutboundItem::User(numbered(1, 2))]);
}

/// SystemMessageDelivery.scala:246-254
#[test]
fn system_message_for_a_new_incarnation_restarts_the_numbering() {
  let mut lane = Lane::new();
  lane.admit(1, 1);
  lane.association.handshake(10);
  lane.admit(1, 2);
  assert_eq!(lane.reports(), [Report::DeadLetter(1)]);
}

/// SystemMessageDelivery.scala:228-233. The message that was taken is still sent with its old number.
#[test]
fn resend_for_a_new_incarnation_restarts_the_numbering() {
  let mut lane = Lane::new();
  lane.admit(1, 1);
  lane.admit(2, 2);
  lane.association.handshake(10);
  lane.ask();
  lane.tick();
  assert_eq!(lane.sent(), [OutboundItem::User(msg(1))]);
  assert_eq!(lane.reports(), [Report::DeadLetter(1), Report::DeadLetter(2)]);
  lane.admit(1, 3);
}

/// SystemMessageDelivery.scala:112-116,162-168. The peer that counts is the one of the association now.
#[test]
fn replies_count_for_the_current_incarnation_only() {
  let mut host = Host::new(false);
  let control = host.run(InboundControlJunctionStage::new());
  let (association, _reports) = TestAssociation::new();
  let run = host.run(delivery_stage(1, Duration::from_secs(5), control.mat.clone(), &association));
  association.handshake(10);
  host.settle();
  run.system(1);
  run.finish();
  for uid in [9, 10] {
    host.settle();
    assert!(!run.end.is_completed(), "the reply of the former peer counts");
    control.send(Control(reply(Ack, uid, 1)));
  }
  host.settle();
  run.completed();
}
