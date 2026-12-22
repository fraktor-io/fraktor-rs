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

//! Port of `remote/src/test/scala/org/apache/pekko/remote/ReliableDeliverySupervisorSpec.scala`
//! (Apache Pekko v2.0.0, 5 static cases).

use fraktor_remote_kernel::kernel::reliable_delivery::{
  acked_delivery::DeliveryAck,
  reliable_delivery_supervisor::{
    DeliveryEffect, DeliveryEvent, DeliveryPhase, DeliverySend, ReliableDeliverySupervisor, SupervisorConfig,
  },
};

const OLD_UID: i32 = 1;
const NEW_UID: i32 = 2;

fn new_supervisor(initial_uid: i32) -> ReliableDeliverySupervisor {
  let mut config = SupervisorConfig::new(10, 10);
  (config.initial_sys_msg_delivery_timeout_ms, config.quarantine_silent_system_timeout_ms) = (30_000, 30_000);
  config.sys_resend_timeout_ms = 30_000;
  let (supervisor, effects) =
    ReliableDeliverySupervisor::new(Some(initial_uid), None, config).expect("initial supervisor");
  assert_eq!(effects, vec![DeliveryEffect::CreateWriter(1, true), DeliveryEffect::ScheduleSysMsgRedelivery(30_000)]);
  supervisor
}

fn non_acked_seqs(supervisor: &ReliableDeliverySupervisor) -> Vec<u64> {
  supervisor.resend_buffer.non_acked.iter().filter_map(|s| s.seq).collect()
}

#[test]
fn ignore_acks_from_stale_endpoint_reader_uids_after_new_uid_is_confirmed() {
  let mut sup = new_supervisor(OLD_UID);
  assert_eq!(
    sup.handle(DeliveryEvent::GotIncarnation(NEW_UID)).unwrap(),
    vec![DeliveryEffect::NotifyParentGotIncarnation(NEW_UID)]
  );
  sup.handle(DeliveryEvent::Send(DeliverySend::system(100))).unwrap();
  sup.handle(DeliveryEvent::Send(DeliverySend::system(101))).unwrap();
  assert_eq!(non_acked_seqs(&sup), vec![0, 1]);

  assert!(sup.handle(DeliveryEvent::AckFromReader(OLD_UID, DeliveryAck::cumulative(0))).unwrap().is_empty());
  assert!(sup.handle(DeliveryEvent::UntaggedAck(DeliveryAck::cumulative(0))).unwrap().is_empty());
  assert_eq!(non_acked_seqs(&sup), vec![0, 1]);
  assert!(sup.handle(DeliveryEvent::AckFromReader(NEW_UID, DeliveryAck::cumulative(0))).unwrap().is_empty());
  assert_eq!(non_acked_seqs(&sup), vec![1]);
  assert_eq!(SupervisorConfig::new(10, 10).quarantine_silent_system_timeout_ms, 172_800_000);
  let dup_nack = DeliveryAck { cumulative_ack: 1, nacks: vec![1, 1] };
  assert_eq!(
    sup.handle(DeliveryEvent::AckFromReader(NEW_UID, dup_nack)).unwrap(),
    vec![DeliveryEffect::ForwardToWriter(1, DeliverySend::system(101).with_seq(1))]
  );
  assert!(non_acked_seqs(&sup).is_empty());
}

fn assert_recreated_active(sup: &mut ReliableDeliverySupervisor, old_writer: u64) {
  sup.has_handle = true;
  let effects = sup.handle(DeliveryEvent::ResumeReading).unwrap();
  assert_ne!(sup.writer_id, old_writer);
  assert!(effects.contains(&DeliveryEffect::CreateWriter(sup.writer_id, true)));
  assert_eq!(sup.phase, DeliveryPhase::Active);
  assert!(sup.handle(DeliveryEvent::IsIdle).unwrap().is_empty());
}

#[test]
fn recreate_writer_when_resuming_reading_while_idle() {
  let mut sup = new_supervisor(OLD_UID);
  let old_writer = sup.writer_id;
  assert!(sup.handle(DeliveryEvent::WriterTerminated).unwrap().contains(&DeliveryEffect::NotifyParentStoppedReading));
  assert_eq!(sup.phase, DeliveryPhase::Idle);
  assert_recreated_active(&mut sup, old_writer);
}

#[test]
fn recreate_writer_when_resuming_reading_while_gated() {
  let mut sup = new_supervisor(OLD_UID);
  let old_writer = sup.writer_id;
  sup.handle(DeliveryEvent::WriterFailed(1_000)).unwrap();
  sup.handle(DeliveryEvent::WriterTerminated).unwrap();
  assert_eq!(sup.phase, DeliveryPhase::Gated { writer_terminated: true, early_ungate_requested: false });
  assert_recreated_active(&mut sup, old_writer);
}

#[test]
fn forward_resume_reading_while_gated_before_writer_terminates() {
  let mut sup = new_supervisor(OLD_UID);
  let writer_id = sup.writer_id;
  sup.handle(DeliveryEvent::WriterFailed(1_000)).unwrap();
  assert_eq!(sup.phase, DeliveryPhase::Gated { writer_terminated: false, early_ungate_requested: false });

  assert_eq!(sup.handle(DeliveryEvent::ResumeReading).unwrap(), vec![DeliveryEffect::ForwardResumeReading(writer_id)]);
  assert_eq!(sup.phase, DeliveryPhase::Gated { writer_terminated: false, early_ungate_requested: true });
}

#[test]
fn reconnect_without_discarding_buffered_system_messages() {
  let mut sup = new_supervisor(OLD_UID);
  let old_writer = sup.writer_id;
  sup.handle(DeliveryEvent::Send(DeliverySend::system(10))).unwrap();
  sup.handle(DeliveryEvent::Send(DeliverySend::system(11))).unwrap();

  assert_eq!(sup.handle(DeliveryEvent::Reconnect).unwrap(), vec![DeliveryEffect::StopWriter(old_writer)]);
  assert!(!sup.has_handle && !sup.uid_confirmed);
  assert_eq!((non_acked_seqs(&sup), sup.seq_counter), (vec![0, 1], 2));

  assert_eq!(sup.handle(DeliveryEvent::WriterTerminated).unwrap(), vec![DeliveryEffect::ScheduleUngate(0)]);
  let ungate = sup.handle(DeliveryEvent::Ungate(1_000)).unwrap();
  let new_writer = sup.writer_id;
  assert_ne!(new_writer, old_writer);
  assert!(ungate.contains(&DeliveryEffect::CreateWriter(new_writer, false)));

  assert!(sup.handle(DeliveryEvent::Send(DeliverySend::system(12))).unwrap().is_empty());
  assert_eq!(
    sup.handle(DeliveryEvent::AttemptSysMsgRedelivery).unwrap(),
    vec![DeliveryEffect::ScheduleSysMsgRedelivery(30_000)]
  );
  assert_eq!((non_acked_seqs(&sup), sup.seq_counter), (vec![0, 1, 2], 3));

  assert_eq!(
    sup.handle(DeliveryEvent::GotIncarnation(OLD_UID)).unwrap(),
    vec![
      DeliveryEffect::NotifyParentGotIncarnation(OLD_UID),
      DeliveryEffect::ForwardToWriter(new_writer, DeliverySend::system(10).with_seq(0)),
      DeliveryEffect::ForwardToWriter(new_writer, DeliverySend::system(11).with_seq(1)),
      DeliveryEffect::ForwardToWriter(new_writer, DeliverySend::system(12).with_seq(2)),
    ]
  );
  assert!(sup.uid_confirmed);
}
