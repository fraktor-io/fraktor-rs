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

//! The event bus that tests every classifier against the event.

use alloc::boxed::Box;
use alloc::vec::Vec;

use crate::kernel::drop_one_by_one::DropOneByOne;
use crate::kernel::UserValue;

/// The step that decides whether one classifier takes one event.
type Matches<C, E> = Box<dyn Fn(&C, &E) -> bool>;

/// The step that hands one event to one subscriber.
type Deliver<E, S> = Box<dyn Fn(&E, &S)>;

/// A classifier and its subscriber. Each keeps the panic of its drop inside, because they go together.
type Subscription<C, S> = (UserValue<C>, UserValue<S>);

/// An event bus that scans every classifier when it publishes.
///
/// Mirrors `org.apache.pekko.event.ScanningClassification`: the table holds the
/// same classifier-and-subscriber pairs as a lookup bus, and `matches` decides
/// for each pair whether it receives the event. The port scans in insertion
/// order, which is the order the ported cases observe.
pub struct ScanningEventBus<E, C: PartialEq, S: PartialEq> {
  matches: Matches<C, E>,
  publish: Deliver<E, S>,
  subscribers: DropOneByOne<Vec<Subscription<C, S>>>,
}

impl<E, C: PartialEq, S: PartialEq> ScanningEventBus<E, C, S> {
  /// Creates a bus that matches with `matches` and delivers with `publish`.
  pub fn new<F, P>(matches: F, publish: P) -> Self
  where
    F: Fn(&C, &E) -> bool + 'static,
    P: Fn(&E, &S) + 'static,
  {
    Self { matches: Box::new(matches), publish: Box::new(publish), subscribers: DropOneByOne::default() }
  }

  /// Subscribes `subscriber` to `to`.
  ///
  /// Mirrors `EventBus.subscribe`: a new pair answers `true` and one the table
  /// already holds answers `false`.
  pub fn subscribe(&mut self, subscriber: S, to: C) -> bool {
    let (to, subscriber) = (UserValue::new(to), UserValue::new(subscriber));
    if self.subscribers.iter().any(|(classifier, existing)| **classifier == *to && **existing == *subscriber) {
      return false;
    }
    self.subscribers.push((to, subscriber));
    true
  }

  /// Removes the subscription of `subscriber` from `from`.
  ///
  /// Mirrors `EventBus.unsubscribe`: a pair the table holds answers `true` and
  /// one it does not hold answers `false`.
  pub fn unsubscribe(&mut self, subscriber: &S, from: &C) -> bool {
    match self.subscribers.iter().position(|(classifier, existing)| **classifier == *from && **existing == *subscriber)
    {
      | Some(index) => {
        self.subscribers.remove(index);
        true
      },
      | None => false,
    }
  }

  /// Publishes `event` to every subscriber whose classifier matches it.
  pub fn publish(&mut self, event: &E) {
    for (classifier, subscriber) in self.subscribers.iter() {
      if (self.matches)(classifier, event) {
        (self.publish)(event, subscriber);
      }
    }
  }
}
