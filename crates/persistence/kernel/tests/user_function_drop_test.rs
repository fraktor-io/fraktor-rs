// SPDX-License-Identifier: Apache-2.0
//
// Copyright 2024-2026 IDEO PLUS LLC
// Copyright 2026 The Fraktor Project Authors
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.

//! Functions of the user that lie next to another value of the user, when every drop panics (#4157).
//!
//! A second panic while the first one unwinds aborts the process. So every case runs in a child
//! process of this binary.

use std::{
  env,
  fmt::Debug,
  future::Ready,
  panic::{catch_unwind, AssertUnwindSafe},
  process::Command,
  sync::atomic::{AtomicBool, AtomicUsize, Ordering},
};

// Links the execution host.
use fraktor_actor as _;
use fraktor_actor_kernel::kernel::actor::{extension::ExtensionError, ActorContext, Props};
use fraktor_persistence_domain::at_least_once_delivery::RedeliveryPolicy;
use fraktor_persistence_kernel::{
  delivery::{AtLeastOnceDelivery, DeliveryError},
  journal::{inmem::InmemJournal, AsyncWriteJournal},
  snapshot::{NoSnapshotStore, SnapshotStore},
};
use fraktor_persistence_port::journal::{JournalError, JournalPort, JournalWriteBatch, RecoveryCallback, WriteResult};

const IN_CHILD: &str = "FRAKTOR_USER_FUNCTION_DROP_CHILD";

/// How many values have been dropped in this process, which runs one case.
static DROPPED: AtomicUsize = AtomicUsize::new(0);

/// Whether the copy of a message panics from now on.
static COPY_FAILS: AtomicBool = AtomicBool::new(false);

fn dropped() -> usize {
  DROPPED.load(Ordering::Relaxed)
}

/// Runs `body` in a child process of this binary, which must come to its end by itself.
fn in_a_child_process(name: &str, body: impl FnOnce()) {
  if env::var_os(IN_CHILD).is_some() {
    return body();
  }
  let output = Command::new(env::current_exe().expect("the path of this test binary"))
    .args(["--exact", name, "--nocapture"])
    .env(IN_CHILD, "1")
    .output()
    .expect("the test binary runs again");
  let (stdout, stderr) = (String::from_utf8_lossy(&output.stdout), String::from_utf8_lossy(&output.stderr));
  assert!(output.status.success(), "{name} ended with {}:\n{stdout}\n{stderr}", output.status);
  assert!(stdout.contains("1 passed"), "the child ran no test:\n{stdout}\n{stderr}");
}

/// A value of the user. Its drop counts and panics.
#[derive(Clone)]
struct Held;

/// Captures the value in the closure that calls this.
const fn keep(_: &Held) {}

impl Drop for Held {
  fn drop(&mut self) {
    DROPPED.fetch_add(1, Ordering::Relaxed);
    panic!("the drop of a value panics (expected)");
  }
}

/// A message, whose copy can fail as well.
struct Text(Held);

impl Clone for Text {
  fn clone(&self) -> Self {
    assert!(!COPY_FAILS.load(Ordering::Relaxed), "the copy of a message fails");
    Self(Held)
  }
}

/// A journal that nobody starts.
struct UnusedJournal;

impl JournalPort for UnusedJournal {
  type DeleteFuture<'a> = Ready<Result<(), JournalError>>;
  type HighestSeqNrFuture<'a> = Ready<Result<u64, JournalError>>;
  type ReplayFuture<'a> = Ready<Result<(), JournalError>>;
  type WriteFuture<'a> = Ready<WriteResult>;

  fn write_messages(&self, _: Vec<JournalWriteBatch>) -> Self::WriteFuture<'_> {
    panic!("nobody starts the journal")
  }

  fn replay_messages<'a>(&'a self, _: &'a str, _: u64, _: u64, _: u64, _: RecoveryCallback) -> Self::ReplayFuture<'a> {
    panic!("nobody starts the journal")
  }

  fn delete_messages_to<'a>(&'a self, _: &'a str, _: u64) -> Self::DeleteFuture<'a> {
    panic!("nobody starts the journal")
  }

  fn read_highest_sequence_nr<'a>(&'a self, _: &'a str, _: u64) -> Self::HighestSeqNrFuture<'a> {
    panic!("nobody starts the journal")
  }
}

/// Nobody starts an actor from the recipe, which owns two functions of the user.
fn drops_both_functions(name: &str, recipe: impl FnOnce(Held, Held) -> Props) {
  in_a_child_process(name, || {
    let recipe = recipe(Held, Held);
    assert_eq!(dropped(), 0, "the recipe keeps both functions");
    drop(recipe);
    assert_eq!(dropped(), 2, "each function goes once");
  });
}

#[test]
fn a_journal_with_its_storage() {
  drops_both_functions("a_journal_with_its_storage", |taken, created| {
    AsyncWriteJournal::props_with_storage(
      move || keep(&taken),
      move |_, ()| {
        keep(&created);
        Ok(UnusedJournal)
      },
    )
  });
}

#[test]
fn a_journal_with_messages_of_its_own() {
  drops_both_functions("a_journal_with_messages_of_its_own", |created, received| {
    let create = move || {
      keep(&created);
      UnusedJournal
    };
    AsyncWriteJournal::props_with_plugin_internal(create, move |_, _, message| {
      keep(&received);
      Ok(Some(message))
    })
  });
}

#[test]
fn a_journal_of_objects() {
  drops_both_functions("a_journal_of_objects", |created, received| {
    let create = move |_: &mut ActorContext<'_>| -> Result<InmemJournal, ExtensionError> {
      keep(&created);
      panic!("nobody starts the journal")
    };
    AsyncWriteJournal::props_for_events(create, move |_, _, message| {
      keep(&received);
      Ok(Some(message))
    })
  });
}

#[test]
fn a_snapshot_store_with_its_storage() {
  drops_both_functions("a_snapshot_store_with_its_storage", |taken, created| {
    SnapshotStore::props_with_storage(
      move || keep(&taken),
      move |_, ()| {
        keep(&created);
        Ok(NoSnapshotStore::new())
      },
    )
  });
}

#[test]
fn a_snapshot_store_with_messages_of_its_own() {
  drops_both_functions("a_snapshot_store_with_messages_of_its_own", |created, received| {
    let create = move || {
      keep(&created);
      NoSnapshotStore::new()
    };
    SnapshotStore::props_with_plugin_internal(create, move |_, _, message| {
      keep(&received);
      Ok(Some(message))
    })
  });
}

type Sender = AtLeastOnceDelivery<Held, Text>;

fn sender(max_unconfirmed: u64) -> Sender {
  AtLeastOnceDelivery::new(max_unconfirmed, RedeliveryPolicy::new(10, 5, 5))
}

/// Runs `body`, in which the copy of a message panics, and checks that this panic comes out.
fn with_a_failing_copy<R: Debug>(body: impl FnOnce() -> R) {
  COPY_FAILS.store(true, Ordering::Relaxed);
  let failure = catch_unwind(AssertUnwindSafe(body)).expect_err("the copy fails");
  COPY_FAILS.store(false, Ordering::Relaxed);
  assert_eq!(failure.downcast_ref::<&str>(), Some(&"the copy of a message fails"));
}

/// The refusal drops the destination and the function that nobody called.
#[test]
fn a_refused_delivery() {
  in_a_child_process("a_refused_delivery", || {
    let mut sender = sender(0);
    let build = Held;
    let refused = sender.deliver(
      Held,
      move |_| {
        keep(&build);
        panic!("a refused delivery has no message")
      },
      0,
    );
    assert!(matches!(refused, Err(DeliveryError::MaxUnconfirmedExceeded { max_unconfirmed: 0 })));
    assert_eq!(dropped(), 2, "the destination and the function go once each");
  });
}

/// The sender keeps the delivery and sends nothing. The confirmation drops what it keeps.
#[test]
fn a_delivery_of_the_recovery() {
  in_a_child_process("a_delivery_of_the_recovery", || {
    let mut sender = sender(1);
    assert!(matches!(sender.deliver(Held, |_| Text(Held), 0), Ok(None)));
    let before = dropped();
    assert!(sender.confirm_delivery(1));
    assert_eq!(dropped() - before, 2, "the destination and the message go once each");
  });
}

/// The copy of the message fails next to the copy of the destination.
#[test]
fn a_delivery_whose_message_cannot_be_copied() {
  in_a_child_process("a_delivery_whose_message_cannot_be_copied", || {
    let mut sender = sender(1);
    assert!(sender.complete_recovery(0).redeliveries.is_empty());
    with_a_failing_copy(|| sender.deliver(Held, |_| Text(Held), 0).map(|sent| sent.is_some()));
    assert_eq!(dropped(), 3, "the destination, its copy and the message go once each");
  });
}

#[test]
fn a_redelivery_whose_message_cannot_be_copied() {
  in_a_child_process("a_redelivery_whose_message_cannot_be_copied", || {
    let mut sender = sender(1);
    assert!(matches!(sender.deliver(Held, |_| Text(Held), 0), Ok(None)));
    let before = dropped();
    with_a_failing_copy(|| sender.on_redeliver_tick(0).redeliveries.len());
    assert_eq!(dropped() - before, 1, "the copy of the destination goes once");
  });
}

#[test]
fn a_snapshot_whose_message_cannot_be_copied() {
  in_a_child_process("a_snapshot_whose_message_cannot_be_copied", || {
    let mut sender = sender(1);
    assert!(matches!(sender.deliver(Held, |_| Text(Held), 0), Ok(None)));
    let before = dropped();
    with_a_failing_copy(|| sender.get_delivery_snapshot().unconfirmed_deliveries.len());
    assert_eq!(dropped() - before, 1, "the copy of the destination goes once");
  });
}
