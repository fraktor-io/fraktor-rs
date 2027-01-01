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

//! Values of the kernel that hold several values of the user, dropped or changed by their owner.

use std::{
  mem,
  panic::{catch_unwind, AssertUnwindSafe},
};

use fraktor_actor_kernel::kernel::{
  actor::{actor_path::ActorPath, actor_ref::ActorRef},
  message::Message,
  sync::Arc,
};
use fraktor_persistence_domain::at_least_once_delivery::RedeliveryPolicy;
use fraktor_persistence_kernel::{
  adapter::PersistentRepr,
  classic::UnconfirmedWarning,
  delivery::AtLeastOnceDelivery,
  journal::protocol::{AtomicWrite, NonPersistentRepr, PersistentEnvelope, WriteMessages},
};

use super::{notes::Notes, place::Place};

pub(super) type Unconfirmed = AtLeastOnceDelivery<ActorPath, Message>;

/// What a call works with.
struct Call<'a> {
  place: Place,
  notes: &'a Notes,
  anybody: &'a ActorRef,
  /// Takes a delivery that stays, so that its value does not go before the end of the test.
  kept: &'a mut Vec<Unconfirmed>,
}

/// Makes the call of `place` with values whose `Drop` panics. Returns whether it answers as it should.
pub(super) fn answers(place: Place, notes: &Notes, anybody: &ActorRef, kept: &mut Vec<Unconfirmed>) -> bool {
  catch_unwind(AssertUnwindSafe(|| Call { place, notes, anybody, kept }.answers())).unwrap_or(false)
}

impl Call<'_> {
  fn message(&self) -> Message {
    self.notes.value(self.place).into_message()
  }

  /// Whether every value still waits.
  fn waits(&self) -> bool {
    self.notes.dropped(self.place) == 0
  }

  /// `count` deliveries that nobody has confirmed, and that the next tick sends again.
  fn unconfirmed(&self, count: usize) -> Unconfirmed {
    let mut deliveries = Unconfirmed::new(9, RedeliveryPolicy::new(1, 9, 1));
    for _ in 0..count {
      let sent = deliveries.deliver(self.anybody.path(), |_| self.message(), 0).expect("within the limit");
      assert!(sent.is_none(), "the actor recovers");
    }
    deliveries
  }

  fn event_of(&self, persistence_id: &str) -> Arc<PersistentRepr> {
    Arc::new(PersistentRepr {
      persistence_id: persistence_id.into(),
      sequence_nr: 1,
      writer_uuid: "writer".into(),
      timestamp_millis: 0,
      manifest: Arc::default(),
      tags: Vec::new(),
      deleted: false,
      payload: self.message(),
      sender: None,
    })
  }

  fn answers(&mut self) -> bool {
    match self.place {
      | Place::DeferredRequest => {
        let deferred = [(); 2].map(|()| NonPersistentRepr { payload: self.message(), sender: None });
        let request =
          WriteMessages::new(deferred.map(PersistentEnvelope::NonPersistent).into(), self.anybody.clone(), 1);
        self.waits() && self.goes(request)
      },
      | Place::MixedAtomicWrite => AtomicWrite::new(vec![self.event_of("one"), self.event_of("two")]).is_err(),
      | Place::Redeliveries => {
        let mut deliveries = self.unconfirmed(2);
        let tick = deliveries.complete_recovery(1);
        drop(deliveries);
        self.waits() && (tick.redeliveries.len(), tick.warnings.len()) == (2, 0) && self.goes(tick)
      },
      | Place::TickWarnings => {
        let mut deliveries = self.unconfirmed(2);
        drop(deliveries.complete_recovery(1));
        let mut tick = deliveries.on_redeliver_tick(2);
        drop(deliveries);
        tick.redeliveries.clear();
        self.waits() && tick.warnings.len() == 2 && self.goes(tick)
      },
      | Place::WarningMessage => {
        let mut snapshot = self.unconfirmed(2).get_delivery_snapshot();
        let unconfirmed_deliveries = mem::take(&mut snapshot.unconfirmed_deliveries);
        self.waits() && self.goes(UnconfirmedWarning { unconfirmed_deliveries })
      },
      | Place::Snapshot => {
        let snapshot = self.unconfirmed(2).get_delivery_snapshot();
        self.waits() && self.goes(snapshot)
      },
      | Place::ReplacedDeliveries => {
        let mut deliveries = self.unconfirmed(2);
        deliveries.set_delivery_snapshot(self.unconfirmed(0).get_delivery_snapshot());
        deliveries.number_of_unconfirmed() == 0
      },
      | Place::RepeatedDeliveryId => {
        let mut snapshot = self.unconfirmed(3).get_delivery_snapshot();
        snapshot.unconfirmed_deliveries.iter_mut().for_each(|delivery| delivery.delivery_id = 1);
        let mut deliveries = self.unconfirmed(0);
        deliveries.set_delivery_snapshot(snapshot);
        self.keeps_the_last(deliveries)
      },
      | Place::ConfirmedDelivery => {
        let mut deliveries = self.unconfirmed(2);
        deliveries.confirm_delivery(1) && self.keeps_the_last(deliveries)
      },
      | Place::ReusedDeliveryId => {
        let mut snapshot = self.unconfirmed(1).get_delivery_snapshot();
        snapshot.current_delivery_id = 0;
        let mut deliveries = self.unconfirmed(0);
        deliveries.set_delivery_snapshot(snapshot);
        deliveries.deliver(self.anybody.path(), |_| self.message(), 0).is_ok() && self.keeps_the_last(deliveries)
      },
      | place => panic!("{place:?} needs an actor"),
    }
  }

  /// Drops the owner of all values.
  fn goes<T>(&self, owner: T) -> bool {
    drop(owner);
    self.notes.dropped(self.place) == self.place.values()
  }

  /// One delivery stays.
  fn keeps_the_last(&mut self, deliveries: Unconfirmed) -> bool {
    let kept = deliveries.number_of_unconfirmed() == 1 && self.notes.dropped(self.place) == self.place.values();
    self.kept.push(deliveries);
    kept
  }
}
