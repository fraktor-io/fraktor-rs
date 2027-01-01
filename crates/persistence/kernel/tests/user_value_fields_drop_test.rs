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

//! Public fields with several values of the user, changed by the owner of the field (#4092). The drop
//! of each value panics, and a second panic while the first one unwinds would abort the process. So
//! every case runs in a child process.
//!
//! Pekko keeps these values in immutable collections (`AtLeastOnceDelivery.scala:35-37,54`,
//! `JournalProtocol.scala:67-71`), and leaves them to the garbage collector.

use std::{
  env, mem,
  process::Command,
  sync::{
    atomic::{AtomicUsize, Ordering},
    Arc,
  },
};

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_kernel::kernel::{
  actor::{actor_path::ActorPath, actor_system::ActorSystem},
  message::Message,
};
use fraktor_persistence_kernel::{
  classic::UnconfirmedWarning,
  delivery::{DeliverySnapshot, RedeliveryTick, UnconfirmedDelivery},
  journal::protocol::{NonPersistentRepr, PersistentEnvelope, WriteMessages},
};

const IN_CHILD: &str = "FRAKTOR_USER_VALUE_FIELDS_DROP_CHILD";

/// How many values have been dropped in this process, which runs one case.
static DROPPED: AtomicUsize = AtomicUsize::new(0);

fn dropped() -> usize {
  DROPPED.load(Ordering::Relaxed)
}

/// Runs `body` in a child process of this binary, which must come to its end by itself.
fn in_a_child_process(name: &str, body: fn()) {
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
struct Held;

impl Drop for Held {
  fn drop(&mut self) {
    DROPPED.fetch_add(1, Ordering::Relaxed);
    panic!("the drop of a value panics (expected)");
  }
}

fn delivery<D, M>(destination: D, message: M) -> UnconfirmedDelivery<D, M> {
  UnconfirmedDelivery { delivery_id: 1, destination, message }
}

fn snapshot() -> DeliverySnapshot<(), Held> {
  let mut snapshot = DeliverySnapshot { current_delivery_id: 2, unconfirmed_deliveries: Default::default() };
  snapshot.unconfirmed_deliveries.extend([(); 2].map(|()| delivery((), Held)));
  snapshot
}

fn tick_that_sends() -> RedeliveryTick<(), Held> {
  let mut tick = RedeliveryTick { redeliveries: Default::default(), warnings: Default::default() };
  tick.redeliveries.extend([(); 2].map(|()| delivery((), Held)));
  tick
}

fn tick_that_warns() -> RedeliveryTick<(), Held> {
  let mut tick = RedeliveryTick { redeliveries: Default::default(), warnings: Default::default() };
  tick.warnings.extend([(); 2].map(|()| delivery((), Held)));
  tick
}

fn warning() -> UnconfirmedWarning {
  let path = ActorPath::from_string("fraktor://fields/user/destination").expect("a path");
  let mut warning = UnconfirmedWarning { unconfirmed_deliveries: Default::default() };
  warning.unconfirmed_deliveries.extend([(); 2].map(|()| delivery(path.clone(), Message::new(Held))));
  warning
}

fn request() -> WriteMessages {
  let system = ActorSystem::new("UserValueFieldsDrop", Arc::new(ChannelBoundary::new()));
  let deferred = [(); 2].map(|()| NonPersistentRepr { payload: Message::new(Held), sender: None });
  WriteMessages::new(deferred.map(PersistentEnvelope::NonPersistent).into(), system.dead_letters(), 1)
}

macro_rules! field_tests {
  ($($name:ident: $owner:ident, $field:ident;)*) => {
    $(
      mod $name {
        use super::*;

        #[test]
        fn cleared() {
          in_a_child_process(concat!(stringify!($name), "::cleared"), || {
            let mut owner = $owner();
            assert_eq!((owner.$field.len(), dropped()), (2, 0), "the values wait");
            owner.$field.clear();
            assert_eq!((owner.$field.len(), dropped()), (0, 2), "each value goes once");
          });
        }

        #[test]
        fn assigned() {
          in_a_child_process(concat!(stringify!($name), "::assigned"), || {
            let mut owner = $owner();
            assert_eq!((owner.$field.len(), dropped()), (2, 0), "the values wait");
            owner.$field = Default::default();
            assert_eq!((owner.$field.len(), dropped()), (0, 2), "each value goes once");
          });
        }

        #[test]
        fn taken() {
          in_a_child_process(concat!(stringify!($name), "::taken"), || {
            let mut owner = $owner();
            let taken = mem::take(&mut owner.$field);
            assert_eq!((owner.$field.len(), taken.len(), dropped()), (0, 2, 0), "the values wait");
            drop(taken);
            assert_eq!(dropped(), 2, "each value goes once");
          });
        }

        #[test]
        fn dropped_with_its_owner() {
          in_a_child_process(concat!(stringify!($name), "::dropped_with_its_owner"), || {
            let owner = $owner();
            assert_eq!((owner.$field.len(), dropped()), (2, 0), "the values wait");
            drop(owner);
            assert_eq!(dropped(), 2, "each value goes once");
          });
        }
      }
    )*
  };
}

field_tests! {
  deliveries_of_a_snapshot: snapshot, unconfirmed_deliveries;
  redeliveries_of_a_tick: tick_that_sends, redeliveries;
  warnings_of_a_tick: tick_that_warns, warnings;
  deliveries_of_a_warning: warning, unconfirmed_deliveries;
  messages_of_a_write_request: request, messages;
}
