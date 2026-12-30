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

//! Which channel has which place at a selector.

use alloc::boxed::Box;
use alloc::vec::Vec;
use core::mem::swap;

use fraktor_actor_domain::io::{ChannelInterest, ChannelSlot};
use fraktor_actor_port::io::ids::{ChannelKey, OperationId, SelectorId};
use fraktor_actor_port::io::requests::Interest;
use fraktor_actor_port::sync::LockFactory;

use crate::kernel::{
  actor::actor_ref::{ActorRef, WeakActorRef},
  sync::LockCell,
};

/// What a worker wants to be run once its channel is closed.
pub(super) type AndThen = Box<dyn FnOnce() + Send>;

/// A place at the selector, and what belongs to the channel that has it.
struct Place {
  slot: ChannelSlot,
  actor: Option<WeakActorRef>,
  and_then: Option<AndThen>,
}

struct Places {
  selector: SelectorId,
  all: Vec<Place>,
  vacant: Vec<usize>,
  is_closed: bool,
}

impl Places {
  /// The place that `key` names, whichever channel has it now.
  fn named(&mut self, key: ChannelKey) -> Option<&mut Place> {
    if key.selector() != self.selector {
      return None;
    }
    self.all.get_mut(key.slot())
  }
}

/// Which channel has which place at a selector.
///
/// The table holds no actor, only a weak handle to it. Everything that it gives out is used and dropped by
/// the caller after the lock is released, because it may call back.
pub(super) struct RegistrationTable {
  places: LockCell<Places>,
}

impl RegistrationTable {
  pub(super) fn new(selector: SelectorId, locks: &dyn LockFactory) -> Self {
    let places = Places { selector, all: Vec::new(), vacant: Vec::new(), is_closed: false };
    Self { places: LockCell::new(locks.new_lock(), "RegistrationTable::places", places) }
  }

  /// Gives a place to a new channel of `actor`, with the number of its first request. `None` once the
  /// table is closed.
  pub(super) fn open(&self, actor: WeakActorRef) -> Option<(ChannelKey, OperationId)> {
    let mut actor = Some(actor);
    self.places.with(|places| {
      if places.is_closed {
        return None;
      }
      let number = places.vacant.pop().unwrap_or_else(|| {
        places.all.push(Place { slot: ChannelSlot::NEW, actor: None, and_then: None });
        places.all.len() - 1
      });
      let place = &mut places.all[number];
      let generation = place.slot.open()?;
      let op = place.slot.request(generation)?;
      place.actor = actor.take();
      Some((ChannelKey::new(places.selector, number, generation), OperationId::new(op)))
    })
  }

  /// Enables `interest`. `Err` when the channel is not open, and `Ok(None)` when it is enabled already.
  pub(super) fn enable(&self, key: ChannelKey, interest: Interest) -> Result<Option<OperationId>, ()> {
    self.places.with(|places| {
      let place = places.named(key).ok_or(())?;
      if !place.slot.is_open(key.generation()) {
        return Err(());
      }
      Ok(place.slot.enable(key.generation(), channel_interest(interest)).map(OperationId::new))
    })
  }

  /// Disables `interest`, and answers whether the host has to be told.
  pub(super) fn disable(&self, key: ChannelKey, interest: Interest) -> bool {
    self.places.with(|places| match places.named(key) {
      | Some(place) => place.slot.disable(key.generation(), channel_interest(interest)),
      | None => false,
    })
  }

  /// Takes a readiness, and answers the actor that is to be told.
  pub(super) fn ready(&self, key: ChannelKey, interest: Interest, op: OperationId) -> Option<ActorRef> {
    let actor = self.places.with(|places| {
      let place = places.named(key)?;
      if !place.slot.ready(key.generation(), channel_interest(interest), op.number()) {
        return None;
      }
      place.actor.clone()
    });
    actor?.upgrade()
  }

  /// The actor of an open channel.
  pub(super) fn actor(&self, key: ChannelKey) -> Option<ActorRef> {
    let actor = self.places.with(|places| {
      let place = places.named(key)?;
      if !place.slot.is_open(key.generation()) {
        return None;
      }
      place.actor.clone()
    });
    actor?.upgrade()
  }

  /// Starts to close a channel, and answers whether the host has to be asked. `and_then` stays in its
  /// place when it does not.
  pub(super) fn begin_close(&self, key: ChannelKey, and_then: &mut Option<AndThen>) -> bool {
    self.places.with(|places| {
      let Some(place) = places.named(key) else {
        return false;
      };
      let begun = place.slot.begin_close(key.generation());
      if begun {
        swap(&mut place.and_then, and_then);
      }
      begun
    })
  }

  /// Makes the place of a closed channel vacant, and answers what is to be run now.
  pub(super) fn vacate(&self, key: ChannelKey) -> Option<AndThen> {
    let (actor, and_then) = self.places.with(|places| {
      let place = places.named(key)?;
      if !place.slot.vacate(key.generation()) {
        return None;
      }
      let left = (place.actor.take(), place.and_then.take());
      if place.slot.generation() < u64::MAX {
        places.vacant.push(key.slot());
      }
      Some(left)
    })?;
    drop(actor);
    and_then
  }

  /// Gives no more places.
  pub(super) fn close(&self) {
    self.places.with(|places| places.is_closed = true);
  }

  /// How many places are not vacant.
  pub(super) fn registrations(&self) -> usize {
    self.places.with(|places| places.all.iter().filter(|place| !place.slot.is_vacant()).count())
  }
}

const fn channel_interest(interest: Interest) -> ChannelInterest {
  match interest {
    | Interest::Read => ChannelInterest::Read,
    | Interest::Write => ChannelInterest::Write,
  }
}
