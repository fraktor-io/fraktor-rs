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

//! Classic persistence behavioral specs against the in-memory plugins covering durable state CAS
//! and at-least-once delivery.

use std::{
  future::Future,
  pin::pin,
  str::from_utf8,
  sync::{
    atomic::{AtomicUsize, Ordering},
    Arc,
  },
  task::{Context, Poll, Wake, Waker},
};

use fraktor_actor_kernel::kernel::drop_one_by_one::DropOneByOne;
use fraktor_persistence_domain::at_least_once_delivery::RedeliveryPolicy;
use fraktor_persistence_kernel::{
  delivery::{AtLeastOnceDelivery, DeliveryError, DeliverySnapshot, UnconfirmedDelivery},
  drive,
  durable_state::{DurableStateCoordinator, DurableStateOutcome},
};
use fraktor_persistence_port::{
  durable_state::{DurableStateRecord, DurableStateStorePort},
  snapshot::{SnapshotRecord, SnapshotSelection, SnapshotStorePort},
  PortFuture,
};
use fraktor_persistence_testkit::{
  fault::WakeGate,
  memory::{InMemoryDurableStateStore, InMemorySnapshotStore},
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

#[test]
fn durable_state_coordinator_and_at_least_once_delivery_work_with_in_memory_stores() {
  let state_store = InMemoryDurableStateStore::new().with_pending_polls(1);
  let mut coord = DurableStateCoordinator::new("cart-1".into());
  let (sig, waker) = waker_pair();
  let wait = || {
    assert!(sig.0.swap(0, Ordering::AcqRel) >= 1);
    Ok::<(), ()>(())
  };
  assert_eq!(coord.execute_get(&state_store, &waker, wait), DurableStateOutcome::Loaded { record: None, revision: 0 });
  assert!(matches!(
    coord.execute_upsert(&state_store, ds_rec("cart-1", 1, "checkout"), &waker, wait),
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
    unconfirmed_deliveries: DropOneByOne(vec![UnconfirmedDelivery {
      delivery_id: unc.parse().unwrap(),
      destination: "d2".into(),
      message: "m-2".into(),
    }]),
  };
  let mut restored: AtLeastOnceDelivery<String, String> = AtLeastOnceDelivery::new(2, policy);
  restored.set_delivery_snapshot(restored_snap);
  assert_eq!(restored.complete_recovery(200).redeliveries.len(), 1);
  assert_eq!((restored.last_delivery_id(), restored.unconfirmed_ids()), (2, vec![2]));
  assert_eq!(restored.deliver("d3".into(), |id| format!("m-{id}"), 210).unwrap().expect("sent").delivery_id, 3);
}
