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

//! A durable state store that answers when the test says so.

use std::{
  cell::Cell,
  collections::VecDeque,
  future::Future,
  marker::PhantomData,
  pin::pin,
  sync::{Arc, Mutex, MutexGuard, PoisonError},
  task::{Context, Poll, Waker},
};

use fraktor_actor_kernel::kernel::{actor::supervision::ActorError, message::Message};
use fraktor_persistence_port::durable_state::{DurableStateError, DurableStateRecord, DurableStateStorePort};
use fraktor_persistence_testkit::{
  fault::{DurableStateFault, WakeGate},
  memory::InMemoryDurableStateStore,
};
use fraktor_persistence_typed_kernel::SnapshotAdapter;

/// A state that is neither `Clone` nor `Sync`.
pub(crate) struct Total(pub(crate) u64, PhantomData<Cell<()>>);

impl Total {
  pub(crate) const fn new(value: u64) -> Self {
    Self(value, PhantomData)
  }
}

/// Stores a [`Total`] as text.
pub(crate) struct AsText;

impl SnapshotAdapter<Total> for AsText {
  fn adapt_to_journal(&self, state: &Total) -> Message {
    Message::new(state.0.to_string())
  }

  fn adapt_from_journal(&self, payload: &Message) -> Result<Total, ActorError> {
    let text = payload.downcast_ref::<String>().ok_or_else(|| ActorError::message("not a string"))?;
    text.parse().map(Total::new).map_err(|_| ActorError::message(format!("not a total: {text}")))
  }
}

/// What the aggregate asked the store for.
#[derive(Clone)]
pub(crate) enum Request {
  Get,
  Upsert(DurableStateRecord),
  Delete(u64),
}

#[derive(Default)]
struct Shared {
  memory: InMemoryDurableStateStore,
  open: Mutex<VecDeque<(Request, WakeGate)>>,
}

/// Holds every call in the order of arrival until [`Self::answer`] or [`Self::fail`].
#[derive(Clone, Default)]
pub(crate) struct HeldStore(Arc<Shared>);

impl HeldStore {
  /// The oldest call that waits for an answer.
  pub(crate) fn open_request(&self) -> Option<Request> {
    self.lock().front().map(|(request, _)| request.clone())
  }

  /// Takes the oldest call away from [`Self::answer`]. The caller releases it.
  pub(crate) fn take(&self) -> (Request, WakeGate) {
    self.lock().pop_front().expect("a store call is waiting")
  }

  /// Lets the oldest call do its work.
  pub(crate) fn answer(&self) {
    self.take().1.release();
  }

  /// Lets the oldest call fail.
  pub(crate) fn fail(&self) {
    let (request, gate) = self.take();
    let error = DurableStateError::IoFailure("disk".into());
    self.0.memory.inject_fault(match request {
      | Request::Get => DurableStateFault::GetFail(error),
      | Request::Upsert(_) => DurableStateFault::UpsertFail(error),
      | Request::Delete(_) => DurableStateFault::DeleteFail(error),
    });
    gate.release();
  }

  /// Another writer stores `value` at the revision that the open write names, and is faster.
  pub(crate) fn conflict(&self, value: u64) {
    let (request, gate) = self.take();
    let Request::Upsert(record) = request else {
      panic!("no state is being written");
    };
    self.write(DurableStateRecord { payload: value.to_string().into_bytes(), ..record });
    gate.release();
  }

  /// Stores `record` at once.
  pub(crate) fn write(&self, record: DurableStateRecord) {
    let _open = self.lock();
    assert_eq!(now(self.0.memory.upsert_object(record)), Ok(()));
  }

  /// The record of `persistence_id`, if there is one, and its revision.
  pub(crate) fn stored(&self, persistence_id: &str) -> (Option<DurableStateRecord>, u64) {
    let _open = self.lock();
    now(self.0.memory.get_object(persistence_id)).expect("no fault is left")
  }

  /// Holds the call that `call` makes. The lock keeps a look at the store by the test from taking the
  /// gate of the aggregate's call.
  fn hold<'a, T>(&'a self, request: Request, call: impl FnOnce(&'a InMemoryDurableStateStore) -> T) -> T {
    let gate = WakeGate::new();
    let mut open = self.lock();
    self.0.memory.arm_gate(gate.clone());
    open.push_back((request, gate));
    call(&self.0.memory)
  }

  fn lock(&self) -> MutexGuard<'_, VecDeque<(Request, WakeGate)>> {
    self.0.open.lock().unwrap_or_else(PoisonError::into_inner)
  }
}

/// The value that `record` holds.
pub(crate) fn value_of(record: &DurableStateRecord) -> u64 {
  String::from_utf8_lossy(&record.payload).parse().expect("a total")
}

pub(crate) fn now<T>(future: impl Future<Output = T>) -> T {
  match pin!(future).poll(&mut Context::from_waker(Waker::noop())) {
    | Poll::Ready(output) => output,
    | Poll::Pending => panic!("the memory answers at once"),
  }
}

impl DurableStateStorePort for HeldStore {
  type DeleteFuture<'a> = <InMemoryDurableStateStore as DurableStateStorePort>::DeleteFuture<'a>;
  type GetFuture<'a> = <InMemoryDurableStateStore as DurableStateStorePort>::GetFuture<'a>;
  type UpsertFuture<'a> = <InMemoryDurableStateStore as DurableStateStorePort>::UpsertFuture<'a>;

  fn get_object<'a>(&'a self, persistence_id: &'a str) -> Self::GetFuture<'a> {
    self.hold(Request::Get, |memory| memory.get_object(persistence_id))
  }

  fn upsert_object(&self, record: DurableStateRecord) -> Self::UpsertFuture<'_> {
    self.hold(Request::Upsert(record.clone()), |memory| memory.upsert_object(record))
  }

  fn delete_object<'a>(&'a self, persistence_id: &'a str, expected_revision: Option<u64>) -> Self::DeleteFuture<'a> {
    self.hold(Request::Delete(expected_revision.expect("a revision")), |memory| {
      memory.delete_object(persistence_id, expected_revision)
    })
  }
}
