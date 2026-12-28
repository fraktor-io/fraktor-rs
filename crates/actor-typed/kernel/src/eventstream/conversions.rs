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

//! The conversions that turn a published event into the type a subscriber
//! listens to.

use alloc::{boxed::Box, sync::Arc, vec::Vec};
use core::any::{Any, TypeId};

use fraktor_actor_typed_domain::eventstream::SubclassLinks;

use crate::internal::adapter::{carried::CarriedMessage, carried::LentMessage};

type Convert = Arc<dyn Fn(&dyn Any) -> Option<Box<dyn Any + Send>> + Send + Sync>;

/// Lends the event a payload carries to the callback.
type Unwrap = fn(&dyn Any, &mut dyn FnMut(&dyn Any));

/// The declared subclass links of the typed event stream, each route with the
/// conversion from its subclass to its class, and how to read an event out
/// of the envelope the stream publishes it in.
///
/// Pekko reads the class hierarchy from the JVM (`Class.isAssignableFrom`).
/// Rust has none: [`SubclassLinks`] decides which routes a declared link adds,
/// and each route's conversion is composed from its recipe when it is added.
#[derive(Clone, Default)]
pub(crate) struct EventConversions {
  links: SubclassLinks<TypeId>,
  converts: Vec<(TypeId, TypeId, Convert)>,
  unwraps: Vec<(TypeId, Unwrap)>,
}

impl EventConversions {
  /// Records that `Child` converts to `Parent` through `convert`, together
  /// with every route the new link completes.
  pub(crate) fn declare<Child, Parent>(&mut self, convert: fn(&Child) -> Parent)
  where
    Child: 'static,
    Parent: Send + 'static,
  {
    let (child, parent) = (TypeId::of::<Child>(), TypeId::of::<Parent>());
    let direct: Convert =
      Arc::new(move |event: &dyn Any| event.downcast_ref::<Child>().map(|child| Box::new(convert(child)) as _));
    for route in self.links.declare(child, parent) {
      let mut convert = direct.clone();
      if route.continues_below() {
        convert = chain(self.find(route.from(), child), convert);
      }
      if route.continues_above() {
        convert = chain(convert, self.find(parent, route.to()));
      }
      self.converts.push((route.from(), route.to(), convert));
    }
  }

  /// Lets the stream read an `E` out of the envelope a typed publication
  /// carries it in.
  pub(crate) fn carried<E: Send + 'static>(&mut self) {
    let envelope = TypeId::of::<CarriedMessage<E>>();
    if !self.unwraps.iter().any(|(known, _)| *known == envelope) {
      self.unwraps.push((envelope, lend::<E>));
    }
  }

  /// Hands `f` the event `payload` stands for: the event inside a typed
  /// publication's envelope, or the payload itself.
  pub(crate) fn with_event(&self, payload: &dyn Any, f: &mut dyn FnMut(&dyn Any)) {
    match self.unwraps.iter().find(|(envelope, _)| *envelope == payload.type_id()) {
      | Some((_, unwrap)) => unwrap(payload, f),
      | None => f(payload),
    }
  }

  /// Converts `event` into `E` along a declared route, or returns `None` when
  /// no route leads from the event's type to `E`.
  pub(crate) fn convert<E: 'static>(&self, event: &dyn Any) -> Option<E> {
    let (from, to) = (event.type_id(), TypeId::of::<E>());
    let (_, _, convert) = self.converts.iter().find(|(f, t, _)| *f == from && *t == to)?;
    convert(event)?.downcast::<E>().ok().map(|boxed| *boxed)
  }

  /// The conversion of a route the links already hold.
  fn find(&self, from: TypeId, to: TypeId) -> Convert {
    let (_, _, convert) =
      self.converts.iter().find(|(f, t, _)| *f == from && *t == to).expect("a recipe names existing routes");
    convert.clone()
  }
}

fn lend<E: 'static>(payload: &dyn Any, f: &mut dyn FnMut(&dyn Any)) {
  if let Some(envelope) = payload.downcast_ref::<CarriedMessage<E>>() {
    let lent = LentMessage::lend(envelope);
    if let Some(event) = lent.message() {
      f(event);
    }
  }
}

fn chain(first: Convert, second: Convert) -> Convert {
  Arc::new(move |event: &dyn Any| {
    let middle = first(event)?;
    second(&*middle)
  })
}
