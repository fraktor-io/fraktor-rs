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

//! A journal whose answers to the writes of one actor come when the test says so.

use std::{
  future::{pending, poll_fn, ready},
  sync::{Arc, Mutex},
  task::{Poll, Waker},
};

use fraktor_actor_kernel::kernel::{actor::supervision::ActorError, message::Message};
use fraktor_persistence_kernel::{
  adapter::PersistentRepr,
  journal::{protocol::AtomicWrite, EventJournal, EventJournalFuture, EventRecoveryCallback},
};

use super::{notes::Notes, place::Place};

/// The persistence id whose writes wait for the test.
pub(super) const HELD: &str = "held";
/// The persistence id whose replay never ends. Its two events are values of the user.
pub(super) const ENDLESS: &str = "endless";
/// The persistence id with an event of another writer behind two values of the user. Its number is as low as
/// the one of the first value.
pub(super) const OVERLAPPED: &str = "overlapped";
/// The persistence id with one event, of which an event adapter makes two values of the user.
pub(super) const SPLIT: &str = "split";
/// The persistence id whose events the journal rejects.
pub(super) const REJECTED: &str = "rejected";

type Results = Result<Vec<Result<(), ActorError>>, ActorError>;

enum Write {
  Open(Option<Waker>),
  Answered(Results),
}

/// Clones share the open write.
#[derive(Clone)]
pub(super) struct HeldJournal {
  open: Arc<Mutex<Option<Write>>>,
  notes: Notes,
  /// The call that lets the values of [`OVERLAPPED`] go.
  overlapped: Place,
}

impl HeldJournal {
  pub(super) fn new(notes: &Notes) -> Self {
    Self { open: Arc::default(), notes: notes.clone(), overlapped: Place::RepairedFilter }
  }

  /// The same journal behind a replay filter that fails.
  pub(super) fn with_failing_filter(&self) -> Self {
    Self { overlapped: Place::FailedFilter, ..self.clone() }
  }

  pub(super) fn is_writing(&self) -> bool {
    self.open.lock().expect("the open write").is_some()
  }

  pub(super) fn answer(&self, results: Results) {
    let earlier = self.open.lock().expect("the open write").replace(Write::Answered(results));
    match earlier {
      | Some(Write::Open(Some(waker))) => waker.wake(),
      | _ => panic!("the journal waits for no answer"),
    }
  }

  fn poll(&self, waker: &Waker) -> Poll<Results> {
    let mut open = self.open.lock().expect("the open write");
    match open.take() {
      | Some(Write::Answered(results)) => Poll::Ready(results),
      | _ => {
        *open = Some(Write::Open(Some(waker.clone())));
        Poll::Pending
      },
    }
  }
}

impl EventJournal for HeldJournal {
  fn write_messages(&self, writes: Vec<AtomicWrite>) -> EventJournalFuture<'_, Vec<Result<(), ActorError>>> {
    match writes[0].persistence_id() {
      | HELD => {},
      | REJECTED => {
        return Box::pin(ready(Ok(writes.iter().map(|_| Err(ActorError::message("rejected"))).collect())));
      },
      | _ => return Box::pin(ready(Ok(Vec::new()))),
    }
    *self.open.lock().expect("the open write") = Some(Write::Open(None));
    Box::pin(poll_fn(|context| self.poll(context.waker())))
  }

  fn replay_messages<'a>(
    &'a self,
    persistence_id: &'a str,
    _: u64,
    _: u64,
    _: u64,
    mut recovery_callback: EventRecoveryCallback,
  ) -> EventJournalFuture<'a, ()> {
    Box::pin(async move {
      let value = |place| self.notes.value(place).into_message();
      let events = match persistence_id {
        | SPLIT => vec![(1, "writer", Message::new("event"))],
        | ENDLESS => [1, 2].map(|number| (number, "writer", value(Place::Filtered))).into(),
        | _ => {
          let [first, second] = [1, 2].map(|number| (number, "writer", value(self.overlapped)));
          vec![first, second, (1, "other writer", Message::new("event"))]
        },
      };
      for (sequence_nr, writer, payload) in events {
        recovery_callback(PersistentRepr {
          persistence_id: persistence_id.into(),
          sequence_nr,
          writer_uuid: writer.into(),
          timestamp_millis: 0,
          manifest: Default::default(),
          tags: Vec::new(),
          deleted: false,
          payload,
          sender: None,
        })?;
      }
      if persistence_id == ENDLESS {
        pending::<()>().await;
      }
      Ok(())
    })
  }

  fn delete_messages_to<'a>(&'a self, _: &'a str, _: u64) -> EventJournalFuture<'a, ()> {
    Box::pin(ready(Ok(())))
  }

  fn read_highest_sequence_nr<'a>(&'a self, persistence_id: &'a str, _: u64) -> EventJournalFuture<'a, u64> {
    Box::pin(ready(Ok(match persistence_id {
      | ENDLESS | OVERLAPPED => 2,
      | SPLIT => 1,
      | _ => 0,
    })))
  }
}
