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

//! Classic persistence behavioral specs against the in-memory plugins covering recovery,
//! handled/ignored/ahead-of-journal snapshots, stale/duplicate explicit-wake attempts,
//! event adapters, retention, durable state CAS, and at-least-once delivery.

use std::{
  future::Future,
  pin::pin,
  str::from_utf8,
  sync::{
    atomic::{AtomicUsize, Ordering},
    Arc,
  },
  task::{Context, Poll, Wake, Waker},
  time::Duration,
};

use fraktor_actor_kernel::kernel::{actor::supervision::ActorError, message::Message};
use fraktor_persistence_domain::{
  at_least_once_delivery::RedeliveryPolicy,
  effector::EffectorPhase,
  event_sourcing::{Recovery, RetentionCriteria},
  journal_failure::{JournalFailureBackoff, JournalFailurePolicy},
};
use fraktor_persistence_kernel::{
  adapter::{EventAdapter, ReadEventAdapter, WriteEventAdapter},
  delivery::{AtLeastOnceDelivery, DeliveryError, DeliverySnapshot, UnconfirmedDelivery},
  dispatch_load_snapshot, dispatch_read_highest, dispatch_replay_messages, dispatch_write_messages, drive,
  durable_state::{DurableStateCoordinator, DurableStateOutcome},
  lifecycle::{PersistenceCommand, PersistenceConfig, PersistenceOutcome, PersistentActor},
  replay::ReplayFilterMode,
};
use fraktor_persistence_port::{
  durable_state::{DurableStateRecord, DurableStateStorePort},
  journal::{JournalError, JournalPort, JournalRecord, JournalWriteBatch, ReplayRead, WriterUuid},
  snapshot::{SnapshotError, SnapshotRecord, SnapshotSelection, SnapshotStorePort},
  PersistencePluginId, PortFuture,
};
use fraktor_persistence_testkit::{
  fault::{JournalFault, SnapshotFault, WakeGate},
  memory::{InMemoryDurableStateStore, InMemoryJournal, InMemoryPluginRegistry, InMemorySnapshotStore},
};

#[derive(Default)]
struct WakeSignal(AtomicUsize);
impl Wake for WakeSignal {
  fn wake(self: Arc<Self>) {
    self.0.fetch_add(1, Ordering::Release);
  }
}

fn waker_pair() -> (Arc<WakeSignal>, Waker) {
  let s = Arc::new(WakeSignal::default());
  let w = Waker::from(Arc::clone(&s));
  (s, w)
}

fn sync_run<F: PortFuture>(fut: F) -> F::Output {
  drive(fut, Waker::noop(), || Ok::<(), ()>(())).unwrap()
}

fn j_rec(pid: &str, seq: u64, writer: &str, payload: &[u8]) -> JournalRecord {
  JournalRecord {
    persistence_id: pid.into(),
    sequence_nr: seq,
    payload: payload.to_vec(),
    serializer_id: 1,
    manifest: String::new(),
    adapter_manifest: String::new(),
    writer_uuid: writer.into(),
    timestamp_millis: seq * 10,
    tags: Vec::new(),
    deleted: false,
  }
}

fn s_rec(pid: &str, seq: u64, payload: &[u8]) -> SnapshotRecord {
  SnapshotRecord {
    persistence_id: pid.into(),
    sequence_nr: seq,
    timestamp_millis: seq * 10,
    payload: payload.to_vec(),
    serializer_id: 1,
    manifest: "snap".into(),
  }
}

fn ds_rec(pid: &str, rev: u64, tag: &str) -> DurableStateRecord {
  DurableStateRecord {
    persistence_id: pid.into(),
    revision: rev,
    payload: b"v1".to_vec(),
    serializer_id: 1,
    manifest: "cart".into(),
    tag: tag.into(),
    timestamp_millis: rev * 10,
  }
}

fn writer(value: &str) -> WriterUuid {
  WriterUuid::new(value).expect("not empty")
}

fn restart_with_backoff() -> JournalFailurePolicy {
  let backoff = JournalFailureBackoff::new(Duration::from_millis(100), Duration::from_secs(30));
  JournalFailurePolicy::RestartWithBackoff(backoff.expect("valid delays"))
}

fn run_snapshot_case(
  journal: &InMemoryJournal,
  snaps: &InMemorySnapshotStore,
  pid: &str,
  accept: bool,
) -> (Option<(u64, u64, u64)>, Vec<u64>, u64) {
  let mut cfg = PersistenceConfig::new(pid.into());
  cfg.replay_page_size = 2;
  let mut actor: PersistentActor<String> = PersistentActor::new(cfg, writer("w1"));
  let start_cmds = actor.start().1;
  let [PersistenceCommand::LoadSnapshot { session_id, persistence_id, selection, .. }] = start_cmds.as_slice() else {
    panic!("expected LoadSnapshot");
  };
  let loaded = dispatch_load_snapshot(snaps, persistence_id, *selection, Waker::noop(), || Ok::<(), ()>(())).unwrap();
  let (snap_out, mut next_cmds) = actor.on_snapshot_loaded(*session_id, loaded);
  if matches!(snap_out.as_slice(), [PersistenceOutcome::SnapshotOffer(_)]) {
    next_cmds = actor.accept_snapshot(accept);
  }
  let [PersistenceCommand::ReadHighestSequenceNr { session_id, persistence_id, from_sequence_nr, .. }] =
    next_cmds.as_slice()
  else {
    panic!("expected ReadHighestSequenceNr");
  };
  let highest =
    dispatch_read_highest(journal, persistence_id, *from_sequence_nr, Waker::noop(), || Ok::<(), ()>(())).unwrap();
  let (mut outcomes, mut cmds) = actor.on_highest_sequence_nr(*session_id, highest);
  let (mut first_replay, mut recovered) = (None, Vec::new());
  loop {
    for o in outcomes.drain(..) {
      if let PersistenceOutcome::RecoveredEvent(r) = o {
        recovered.push(r.sequence_nr);
      }
    }
    let Some(PersistenceCommand::ReplayPage {
      session_id,
      batch_id,
      persistence_id,
      from_sequence_nr,
      to_sequence_nr,
      raw_offset,
      max,
    }) = cmds.pop()
    else {
      break;
    };
    first_replay.get_or_insert((from_sequence_nr, to_sequence_nr, raw_offset));
    let read = ReplayRead {
      persistence_id: &persistence_id,
      session_id,
      batch_id,
      from_sequence_nr,
      to_sequence_nr,
      raw_offset,
      max,
    };
    let page = dispatch_replay_messages(journal, read, Waker::noop(), || Ok::<(), ()>(())).unwrap();
    let (po, pc) = actor.on_replay_page(session_id, batch_id, page);
    outcomes.extend(po);
    cmds.extend(pc);
    if let Some(next_p) = actor.ack_replay_batch(session_id, batch_id) {
      cmds.push(next_p);
    }
  }
  assert_eq!(actor.phase(), EffectorPhase::Ready);
  let PersistenceCommand::WriteBatch { session_id, batch_id, batches } =
    actor.persist(vec![j_rec(pid, 0, "w-live", b"next")]).unwrap()
  else {
    panic!("expected WriteBatch");
  };
  let write_seq = batches[0].records()[0].sequence_nr;
  let res = dispatch_write_messages(journal, batches, Waker::noop(), || Ok::<(), ()>(())).unwrap();
  let (wo, _) = actor.on_write_result(session_id, batch_id, res);
  assert!(matches!(wo.as_slice(), [PersistenceOutcome::Persisted { sequence_nr, .. }] if *sequence_nr == write_seq));
  (first_replay, recovered, write_seq)
}

#[test]
fn snapshot_handled_ignored_and_ahead_of_journal_compare_first_replay_and_first_write() {
  for (pid, seeded, snap_seq, accept, expected_replay, expected_seqs, expected_write) in [
    ("o1", 5u64, 3u64, true, Some((4, 5, 0)), vec![4, 5], 6),
    ("o2", 5, 3, false, Some((1, 5, 0)), vec![1, 2, 3, 4, 5], 6),
    ("o3", 0, 4711, true, None, Vec::new(), 4712),
  ] {
    let journal = InMemoryJournal::new();
    let snaps = InMemorySnapshotStore::new();
    if seeded > 0 {
      let rows: Vec<_> = (1..=seeded).map(|s| j_rec(pid, s, "w0", &[s as u8])).collect();
      let batch = JournalWriteBatch::new(pid.into(), rows).unwrap();
      assert!(dispatch_write_messages(&journal, vec![batch], Waker::noop(), || Ok::<(), ()>(())).unwrap().is_ok());
    }
    assert!(sync_run(snaps.save_snapshot(s_rec(pid, snap_seq, b"snap"))).is_ok());
    assert_eq!(run_snapshot_case(&journal, &snaps, pid, accept), (expected_replay, expected_seqs, expected_write));
  }
}

#[test]
fn stale_and_duplicate_attempts_use_deterministic_pending_futures_and_explicit_wakes() {
  let journal = InMemoryJournal::new();
  let mut cfg = PersistenceConfig::new("stale".into());
  cfg.recovery = Recovery::None;
  cfg.journal_failure_policy = restart_with_backoff();
  let mut actor: PersistentActor<String> = PersistentActor::new(cfg, writer("w1"));
  let start_cmds = actor.start().1;
  let [PersistenceCommand::ReadHighestSequenceNr { session_id, .. }] = start_cmds.as_slice() else {
    panic!("expected ReadHighestSequenceNr");
  };
  assert!(matches!(
    actor.on_highest_sequence_nr(*session_id, Ok(0)).0.as_slice(),
    [PersistenceOutcome::RecoveryCompleted { .. }]
  ));

  let PersistenceCommand::WriteBatch { session_id: s1, batch_id: b1, batches } =
    actor.persist(vec![j_rec("stale", 0, "w1", b"e1")]).unwrap()
  else {
    panic!("expected WriteBatch");
  };
  let gate = WakeGate::new();
  journal.arm_gate(gate.clone());
  let (signal, waker) = waker_pair();
  let mut cx = Context::from_waker(&waker);
  let late = {
    let mut fut = pin!(journal.write_messages(batches));
    assert!(matches!(fut.as_mut().poll(&mut cx), Poll::Pending));
    assert!(gate.is_parked() && signal.0.load(Ordering::Acquire) == 0);
    let (to, tc) = actor.on_timeout(s1, b1);
    assert!(matches!(to.as_slice(), [PersistenceOutcome::PersistFailed { uncertain_commit: true, .. }]));
    assert!(matches!(tc.as_slice(), [PersistenceCommand::ScheduleBackoff { attempt: 1, .. }]));
    gate.release();
    assert_eq!((gate.wakes_sent(), signal.0.load(Ordering::Acquire)), (1, 1));
    let Poll::Ready(res) = fut.as_mut().poll(&mut cx) else { panic!("expected Ready") };
    res
  };
  assert_eq!(late, Ok(vec![Ok(())]));
  assert_eq!(actor.on_write_result(s1, b1, late.clone()), (Vec::new(), Vec::new()));
  assert_eq!(actor.on_write_result(s1, b1, late), (Vec::new(), Vec::new()));
}

#[test]
fn fault_injection_event_adapter_and_retention_work_end_to_end() {
  struct DoublingAdapter;
  impl WriteEventAdapter for DoublingAdapter {
    fn manifest(&self, _: &Message) -> Result<String, ActorError> {
      Ok("v2".into())
    }
    fn to_journal(&self, event: &Message) -> Result<Message, ActorError> {
      Ok(event.clone())
    }
  }
  impl ReadEventAdapter for DoublingAdapter {
    fn from_journal(&self, event: &Message, manifest: &str) -> Result<Vec<Message>, ActorError> {
      if manifest != "v2" {
        return Err(ActorError::message(format!("unknown manifest [{manifest}]")));
      }
      let event = text(event);
      Ok(vec![Message::new(format!("{event}:a")), Message::new(format!("{event}:b"))])
    }
  }
  fn text(event: &Message) -> String {
    event.downcast_ref::<String>().expect("a string").clone()
  }
  let adapter = EventAdapter::new(DoublingAdapter);
  let (journal, snaps) = (InMemoryJournal::new(), InMemorySnapshotStore::new());
  let mut cfg = PersistenceConfig::new("ret".into());
  cfg.journal_failure_policy = restart_with_backoff();
  cfg.recovery = Recovery::None;
  cfg.retention = RetentionCriteria::snapshot_every(2, 1, true).unwrap();
  cfg.replay_filter_mode = ReplayFilterMode::RepairByDiscardOld;
  let mut actor: PersistentActor<String> = PersistentActor::new(cfg, writer("w1"));
  let start_cmds = actor.start().1;
  let [PersistenceCommand::ReadHighestSequenceNr { session_id, .. }] = start_cmds.as_slice() else {
    panic!("expected ReadHighestSequenceNr");
  };
  assert!(matches!(
    actor.on_highest_sequence_nr(*session_id, Ok(0)).0.as_slice(),
    [PersistenceOutcome::RecoveryCompleted { .. }]
  ));

  journal.inject_fault(JournalFault::RejectBatch { batch_index: 0, reason: "bad".into() });
  let PersistenceCommand::WriteBatch { session_id, batch_id, batches } =
    actor.persist(vec![j_rec("ret", 0, "w1", b"x")]).unwrap()
  else {
    panic!("expected WriteBatch");
  };
  let rej = dispatch_write_messages(&journal, batches, Waker::noop(), || Ok::<(), ()>(())).unwrap();
  assert!(matches!(
    actor.on_write_result(session_id, batch_id, rej).0.as_slice(),
    [PersistenceOutcome::PersistRejected { .. }]
  ));
  assert_eq!(actor.phase(), EffectorPhase::Ready);

  let rows: Vec<_> = ["e1", "e2"]
    .into_iter()
    .map(|ev| {
      let event = Message::new(String::from(ev));
      let mut r = j_rec("ret", 0, "w1", text(&adapter.to_journal(&event).unwrap()).as_bytes());
      r.adapter_manifest = adapter.manifest(&event).unwrap();
      r
    })
    .collect();
  let PersistenceCommand::WriteBatch { session_id, batch_id, batches } = actor.persist(rows).unwrap() else {
    panic!("expected WriteBatch");
  };
  let ok = dispatch_write_messages(&journal, batches, Waker::noop(), || Ok::<(), ()>(())).unwrap();
  assert_eq!(actor.on_write_result(session_id, batch_id, ok).0.len(), 2);
  assert!(actor.snapshot_recommended());

  // The rejected event keeps the number 1, so that the write ends at 3.
  let sok = sync_run(snaps.save_snapshot(s_rec("ret", 3, b"s3")));
  let (out, rcmds) = actor.on_snapshot_saved(session_id, 3, sok, true);
  assert_eq!(out, vec![PersistenceOutcome::SnapshotSaved { sequence_nr: 3 }]);
  for cmd in rcmds {
    if let PersistenceCommand::DeleteMessages { persistence_id, to_sequence_nr, .. } = cmd {
      assert!(sync_run(journal.delete_messages_to(&persistence_id, to_sequence_nr)).is_ok());
    }
  }
  snaps.inject_fault(SnapshotFault::SaveFail(SnapshotError::IoFailure("io".into())));
  let sf = sync_run(snaps.save_snapshot(s_rec("ret", 3, b"s3")));
  assert!(matches!(
    actor.on_snapshot_saved(session_id, 3, sf, true).0.as_slice(),
    [PersistenceOutcome::SnapshotSaveFailed(_)]
  ));
  let read = ReplayRead {
    persistence_id: "ret",
    session_id: 1,
    batch_id: 1,
    from_sequence_nr: 1,
    to_sequence_nr: 3,
    raw_offset: 0,
    max: 10,
  };
  let replayed = dispatch_replay_messages(&journal, read, Waker::noop(), || Ok::<(), ()>(())).unwrap().unwrap();
  assert_eq!(replayed.len(), 2);
  assert!(replayed.iter().all(|r| r.deleted));
  let stored = Message::new(String::from_utf8(replayed[0].payload.clone()).unwrap());
  let read = adapter.from_journal(&stored, &replayed[0].adapter_manifest).unwrap();
  assert_eq!(read.iter().map(text).collect::<Vec<_>>(), ["e1:a", "e1:b"]);

  journal.inject_fault(JournalFault::WriteFail(JournalError::IoFailure("disk".into())));
  let PersistenceCommand::WriteBatch { session_id, batch_id, batches } =
    actor.persist(vec![j_rec("ret", 0, "w1", b"e3")]).unwrap()
  else {
    panic!("expected WriteBatch");
  };
  let fres = dispatch_write_messages(&journal, batches, Waker::noop(), || Ok::<(), ()>(())).unwrap();
  let (fo, fc) = actor.on_write_result(session_id, batch_id, fres);
  assert!(matches!(fo.as_slice(), [PersistenceOutcome::PersistFailed { uncertain_commit: true, .. }]));
  assert!(matches!(fc.as_slice(), [PersistenceCommand::ScheduleBackoff { attempt: 1, .. }]));
  assert!(matches!(
    actor.restart(writer("w2")).unwrap().1.as_slice(),
    [PersistenceCommand::ReadHighestSequenceNr { .. }]
  ));
}

#[test]
fn durable_state_coordinator_and_at_least_once_delivery_work_with_in_memory_stores() {
  let mut reg = InMemoryPluginRegistry::new();
  let sid = PersistencePluginId::new("mem.state").unwrap();
  reg.register_durable_state_store(sid.clone(), InMemoryDurableStateStore::new().with_pending_polls(1));
  reg.set_default_durable_state_store(sid);
  let mut coord = DurableStateCoordinator::new("cart-1".into());
  let (sig, waker) = waker_pair();
  let wait = || {
    assert!(sig.0.swap(0, Ordering::AcqRel) >= 1);
    Ok::<(), ()>(())
  };
  assert_eq!(
    coord.execute_get_via_registry(&reg, None, &waker, wait),
    DurableStateOutcome::Loaded { record: None, revision: 0 }
  );
  assert!(matches!(
    coord.execute_upsert_via_registry(&reg, None, ds_rec("cart-1", 1, "checkout"), &waker, wait),
    DurableStateOutcome::Upserted { revision: 1, .. }
  ));

  let store = InMemoryDurableStateStore::new();
  let mut c2 = DurableStateCoordinator::new("cart-2".into());
  let (inc, req, rec) = c2.prepare_upsert(ds_rec("cart-2", 1, "t")).unwrap();
  let gate = WakeGate::new();
  store.arm_gate(gate.clone());
  let (sig2, waker2) = waker_pair();
  let mut cx2 = Context::from_waker(&waker2);
  let late = {
    let mut fut = pin!(store.upsert_object(rec));
    assert!(matches!(fut.as_mut().poll(&mut cx2), Poll::Pending));
    assert_eq!(
      c2.on_write_timeout(inc, req),
      DurableStateOutcome::UncertainTimeout { incarnation: inc, request_id: req }
    );
    assert!(c2.is_settlement_required());
    gate.release();
    assert_eq!(sig2.0.load(Ordering::Acquire), 1);
    let Poll::Ready(r) = fut.as_mut().poll(&mut cx2) else { panic!("expected Ready") };
    r
  };
  assert_eq!(
    c2.on_write_result(inc, req, late),
    DurableStateOutcome::StaleResultIgnored { incarnation: inc, request_id: req }
  );
  assert!(matches!(
    c2.execute_get(&store, Waker::noop(), || Ok::<(), ()>(())),
    DurableStateOutcome::Loaded { record: Some(_), revision: 1 }
  ));
  assert!(!c2.is_settlement_required());

  let policy = RedeliveryPolicy::new(100, 1, 1);
  let mut delivery: AtLeastOnceDelivery<String, String> = AtLeastOnceDelivery::new(2, policy);
  assert!(delivery.complete_recovery(0).redeliveries.is_empty());
  assert_eq!(delivery.deliver("d1".into(), |id| format!("m-{id}"), 0).unwrap().expect("sent").delivery_id, 1);
  assert_eq!(delivery.deliver("d2".into(), |id| format!("m-{id}"), 10).unwrap().expect("sent").delivery_id, 2);
  assert_eq!(
    delivery.deliver("d3".into(), |id| format!("m-{id}"), 20),
    Err(DeliveryError::MaxUnconfirmedExceeded { max_unconfirmed: 2 })
  );
  let tick = delivery.on_redeliver_tick(120);
  assert_eq!((tick.redeliveries.len(), tick.redeliveries[0].delivery_id, tick.warnings.len()), (1, 1, 1));
  assert!(delivery.confirm_delivery(1) && !delivery.confirm_delivery(1));

  let snap = delivery.get_delivery_snapshot();
  let enc = format!("{};{}", snap.current_delivery_id, snap.unconfirmed_deliveries[0].delivery_id);
  let snap_store = InMemorySnapshotStore::new();
  assert!(sync_run(snap_store.save_snapshot(s_rec("alod", 1, enc.as_bytes()))).is_ok());
  let loaded = sync_run(snap_store.load_snapshot("alod", SnapshotSelection::latest())).unwrap().unwrap();
  let (cur, unc) = from_utf8(&loaded.payload).unwrap().split_once(';').unwrap();
  let restored_snap = DeliverySnapshot {
    current_delivery_id: cur.parse().unwrap(),
    unconfirmed_deliveries: vec![UnconfirmedDelivery {
      delivery_id: unc.parse().unwrap(),
      destination: "d2".into(),
      message: "m-2".into(),
    }],
  };
  let mut restored: AtLeastOnceDelivery<String, String> = AtLeastOnceDelivery::new(2, policy);
  restored.set_delivery_snapshot(restored_snap).unwrap();
  assert_eq!(restored.complete_recovery(200).redeliveries.len(), 1);
  assert_eq!((restored.last_delivery_id(), restored.unconfirmed_ids()), (2, vec![2]));
  assert_eq!(restored.deliver("d3".into(), |id| format!("m-{id}"), 210).unwrap().expect("sent").delivery_id, 3);
}
