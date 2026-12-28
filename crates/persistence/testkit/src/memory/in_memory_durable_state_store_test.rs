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

//! Writes that a clear overtakes.

use std::{
  future::Future,
  pin::pin,
  task::{Context, Poll, Waker},
};

use fraktor_persistence_port::durable_state::{DurableStateRecord, DurableStateStorePort};

use super::InMemoryDurableStateStore;

fn record(persistence_id: &str, revision: u64) -> DurableStateRecord {
  DurableStateRecord {
    persistence_id: persistence_id.to_owned(),
    revision,
    payload: Vec::new(),
    serializer_id: 0,
    manifest: String::new(),
    tag: String::new(),
    timestamp_millis: 0,
  }
}

fn now<T>(future: impl Future<Output = T>) -> T {
  match pin!(future).poll(&mut Context::from_waker(Waker::noop())) {
    | Poll::Ready(output) => output,
    | Poll::Pending => panic!("the memory answers at once"),
  }
}

#[test]
fn a_write_from_before_a_clear_leaves_nothing() {
  let clears: [fn(&InMemoryDurableStateStore); 2] =
    [|store| store.clear_by_persistence_id("a"), InMemoryDurableStateStore::clear_all];
  for clear in clears {
    let store = InMemoryDurableStateStore::new();
    let (upsert, delete) = (store.upsert_object(record("a", 1)), store.delete_object("a", Some(1)));
    clear(&store);
    assert_eq!((now(upsert), now(delete)), (Ok(()), Ok(())));
    assert_eq!(store.stored_revision("a"), 0);

    assert_eq!(now(store.upsert_object(record("a", 1))), Ok(()));
    assert_eq!(store.stored_revision("a"), 1, "a write after the clear is stored");
  }
}

#[test]
fn the_clear_of_one_aggregate_spares_the_open_write_of_another() {
  let store = InMemoryDurableStateStore::new();
  let other = store.upsert_object(record("b", 1));
  store.clear_by_persistence_id("a");
  assert_eq!(now(other), Ok(()));
  assert_eq!(store.stored_revision("b"), 1);
}
