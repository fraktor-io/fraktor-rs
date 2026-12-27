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

  pub(super) use control_stream::{delivery, msg, recv, reply, wait, Host};
  pub(super) use test_time::TestTime;
}

use std::{
  sync::{
    mpsc::{self, Sender},
    Arc,
  },
  time::Duration,
};

use fraktor_remote_kernel::kernel::{
  artery::control_stages::{
    InboundControlJunctionStage, OutboundControlJunctionStage, SystemMessageAckerStage, SystemMessageDeliveryStage,
  },
  control_junction::JunctionMessage::{Control, Ordinary},
};
use fraktor_remote_kernel_domain::system_message::ReplyKind::{Ack, Nack};
use fraktor_stream_kernel::kernel::{
  dsl::Flow,
  error::StreamError,
  graph_ops::GraphFlow,
  operators::{FlowStage, TypedFlowStage},
  shape::InletId,
  stage::{CreateContext, InHandler, OutHandler, StageContext, StageLogic},
  traversal::NotUsed,
};
use support::{delivery, msg, recv, reply, wait, Host, TestTime};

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

/// SystemMessageDeliverySpec.scala:196-331
#[test]
fn only_the_current_peer_can_drain_a_closing_stream() {
  let host = Host::new(true);
  let (control, run, _events) = delivery(&host, 3);
  for n in 1..=3 {
    run.send(n);
    assert_eq!(run.next(), msg(n));
  }
  run.finish();
  control.send(Control(reply(Nack, 9, 1)));
  control.send(Control(reply(Ack, 8, 3)));
  assert_eq!(run.next(), msg(2));
  assert_eq!(run.next(), msg(3));
  control.send(Control(reply(Ack, 9, 3)));
  run.completed();
}

/// SystemMessageDelivery.scala:131-138,147-156,295-300
#[test]
fn give_up_stops_retries_and_quarantines_pending_messages() {
  let mut host = Host::new(false);
  let (_control, run, dead) = delivery(&host, 1);
  host.node.advance(Duration::ZERO);
  run.send(1);
  host.node.advance(Duration::ZERO);
  assert_eq!(run.next(), msg(1));
  host.node.advance(TestTime::dilated(Duration::from_secs(6)));
  let error = wait(|| run.end.value()).expect_err("give up fails the stream");
  assert!(error.to_string().contains("gave up"), "{error}");
  assert_eq!(recv(&dead), [1]);
  host.node.advance(TestTime::dilated(Duration::from_secs(1)));
  assert!(run.output.try_recv().is_err());
}

/// SystemMessageDeliverySpec.scala:230-256. Lose the first transmission and feed
/// cumulative replies back through both junctions.
#[test]
fn lost_first_message_is_recovered_once_in_order() {
  let host = Host::new(true);
  let (control, run, dead) = delivery(&host, 2);
  let outbound = host.run(OutboundControlJunctionStage::new(4));
  let ingress = outbound.mat.clone();
  let acker = host.run(SystemMessageAckerStage::new(9, move |to, r| {
    assert_eq!(to, 1);
    ingress.send_control_message(r);
  }));
  run.send(1);
  assert_eq!(run.next(), msg(1));
  run.send(2);
  run.finish();
  acker.send((1, run.next()));
  let nack = outbound.next();
  assert_eq!(nack, Control(reply(Nack, 9, 0)));
  control.send(nack);
  for n in 1..=2 {
    acker.send((1, run.next()));
    let ack = outbound.next();
    assert_eq!(ack, Control(reply(Ack, 9, n)));
    control.send(ack);
    assert_eq!(acker.next(), n);
  }
  run.completed();
  assert!(dead.try_recv().is_err());
}

/// Control.scala:144-147 and SystemMessageDelivery.scala:171-177
#[test]
fn subject_completion_disposes_pending_delivery() {
  let host = Host::new(true);
  let (control, run, dead) = delivery(&host, 1);
  run.send(1);
  assert_eq!(run.next(), msg(1));
  control.finish();
  run.completed();
  assert_eq!(recv(&dead), [1]);
}

/// Control.scala:144-147 and SystemMessageDelivery.scala:122-129,171-177.
#[test]
fn attachment_to_a_closed_subject_does_not_leave_an_open_stream() {
  let host = Host::new(true);
  let control = host.run(InboundControlJunctionStage::new());
  control.finish();
  control.completed();
  let stream = host.run(SystemMessageDeliveryStage::<u64>::new(
    9,
    2,
    TestTime::dilated(Duration::from_millis(100)),
    TestTime::dilated(Duration::from_secs(2)),
    control.mat,
    |_| panic!("no message was admitted"),
  ));
  stream.completed();
}

/// Reports one element and never asks for another.
struct TakeOne<T>(Sender<T>);
struct TakeOneIn<T>(Sender<T>);
struct TakeOneOut;

impl<T: Send + 'static> InHandler for TakeOneIn<T> {
  fn on_push(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    let item = cx.grab::<T>(InletId::new(0))?;
    self.0.send(item).map_err(|_| StreamError::from_message("probe closed"))
  }
}

impl OutHandler for TakeOneOut {
  fn on_pull(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    cx.pull(InletId::new(0)).map_err(StreamError::from_protocol)
  }
}

impl<T: Send + 'static> FlowStage for TakeOne<T> {
  type Mat = NotUsed;

  fn create_logic_and_materialized_value(
    &self,
    input: usize,
    output: usize,
    _: &CreateContext<'_>,
  ) -> Result<(StageLogic, Self::Mat), StreamError> {
    let mut logic = StageLogic::new(vec![input], vec![output]);
    logic.set_in_handler(0, Box::new(TakeOneIn(self.0.clone())));
    logic.set_out_handler(0, Box::new(TakeOneOut));
    Ok((logic, NotUsed))
  }
}

impl<T: Send + 'static> TypedFlowStage for TakeOne<T> {
  type In = T;
  type Out = ();
}

/// The junction has no `onUpstreamFinish` (Control.scala:195-256), so the default completes the
/// stage at once and the buffer goes with it (GraphStage.scala:2128).
#[test]
fn upstream_finish_completes_the_outbound_junction_without_draining() {
  let host = Host::new(true);
  let (tx, output) = mpsc::channel();
  let probe = Flow::from_graph(GraphFlow::from_flow_stage(TakeOne(tx)));
  let run = host.run_via(OutboundControlJunctionStage::new(2), probe, output);
  run.mat.send_control_message(1);
  assert_eq!(run.next(), Control(1));
  run.send(2);
  run.finish();
  run.completed();
  assert!(run.output.try_recv().is_err());
}

/// Every admitted message schedules the tick again under the same key, which cancels the active timer
/// (SystemMessageDelivery.scala:261, GraphStage.scala:1999-2005).
#[test]
fn each_admitted_message_restarts_the_resend_timer() {
  let mut host = Host::new(false);
  let (_control, run, _dead) = delivery(&host, 2);
  host.node.advance(Duration::ZERO);
  for n in 1..=2 {
    run.send(n);
    host.node.advance(Duration::ZERO);
    assert_eq!(run.next(), msg(n));
    host.node.advance(TestTime::dilated(Duration::from_millis(60)));
  }
  assert!(run.output.try_recv().is_err(), "120 ms after the first message, 60 ms after the second");
  host.node.advance(TestTime::dilated(Duration::from_millis(40)));
  assert_eq!([run.next(), run.next()], [msg(1), msg(2)]);
}

/// A `Nack` only acknowledges the prefix. The scheduled tick resends the rest
/// (SystemMessageDelivery.scala:183-194).
#[test]
fn nack_leaves_the_resend_to_the_scheduled_tick() {
  let mut host = Host::new(false);
  let (control, run, _dead) = delivery(&host, 2);
  host.node.advance(Duration::ZERO);
  for n in 1..=2 {
    run.send(n);
    host.node.advance(Duration::ZERO);
    assert_eq!(run.next(), msg(n));
  }
  control.send(Control(reply(Nack, 9, 1)));
  host.node.advance(TestTime::dilated(Duration::from_millis(99)));
  assert!(run.output.try_recv().is_err(), "resent before the tick");
  host.node.advance(TestTime::dilated(Duration::from_millis(1)));
  assert_eq!(run.next(), msg(2));
  assert!(run.output.try_recv().is_err(), "resent the acknowledged message");
}
