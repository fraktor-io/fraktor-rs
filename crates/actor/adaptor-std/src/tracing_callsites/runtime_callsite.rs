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

//! A callsite made while the program runs, and the table of those made.

use std::collections::HashMap;
use std::sync::atomic::{AtomicU8, Ordering};
use std::sync::{Mutex, OnceLock, PoisonError};

use tracing_core::callsite::{self, Callsite};
use tracing_core::dispatcher;
use tracing_core::event::Event;
use tracing_core::field::{FieldSet, Value};
use tracing_core::identify_callsite;
use tracing_core::metadata::{Kind, Level, LevelFilter, Metadata};
use tracing_core::subscriber::Interest;

#[cfg(test)]
#[path = "runtime_callsite_test.rs"]
mod tests;

/// The number of callsites the logger leaks at most.
///
/// Each distinct level, target and list of field names leaks one callsite, its
/// target and its field names. The targets are the type names of the actors
/// that log and the log sources of events without one, and the field names are
/// the logger's own and the keys of each event's diagnostic context, which the
/// application chooses. An application that makes new keys or sources without
/// end would grow the table without end, so it stops at this many entries. With
/// [`MAX_SHAPE_BYTES`] that bounds the leaked names to 1 MiB, plus the
/// callsites and their name lists. An event of a new shape after that goes out
/// through the [`fallback`] callsite of its level.
const MAX_CALLSITES: usize = 1024;

/// The bytes of target and field names one leaked shape may hold at most.
///
/// A shape with longer names, a long log source or many context keys, is not
/// leaked; its events go out through the [`fallback`] callsite of their level.
const MAX_SHAPE_BYTES: usize = 1024;

/// The target of the fallback callsites: the module of the logger in
/// `fraktor-actor`, which subscribers name in their filters.
const FALLBACK_TARGET: &str = "fraktor_actor::adaptor::tracing_logger";

/// The fields of the fallback callsites, in the order of their values.
pub const FALLBACK_FIELDS: [&str; 3] = ["message", "logger", "attributes"];

const NEVER: u8 = 0;
const SOMETIMES: u8 = 1;
const ALWAYS: u8 = 2;

/// A callsite whose metadata is made while the program runs.
pub struct RuntimeCallsite {
  interest: AtomicU8,
  metadata: OnceLock<Metadata<'static>>,
}

impl Callsite for RuntimeCallsite {
  fn set_interest(&self, interest: Interest) {
    let interest = if interest.is_never() {
      NEVER
    } else if interest.is_always() {
      ALWAYS
    } else {
      SOMETIMES
    };
    self.interest.store(interest, Ordering::Release);
  }

  fn metadata(&self) -> &Metadata<'_> {
    self.metadata.get().expect("a runtime callsite is published only after its metadata is set")
  }
}

impl RuntimeCallsite {
  /// Sends one event with `values`, one for each field of the callsite, to
  /// the current subscriber, when the subscriber wants events of this callsite.
  ///
  /// `values` must be as many as the fields the callsite was made with, in the
  /// same order. `tracing` panics on another number in debug builds and leaves
  /// the result unspecified in release builds.
  ///
  /// # Panics
  ///
  /// Panics when the metadata of the callsite is not set, which cannot happen
  /// for a callsite that [`callsite()`] returned. In debug builds, `tracing` also
  /// panics when the number of `values` differs from the number of fields.
  pub fn dispatch(&'static self, values: &[&str]) {
    let metadata: &'static Metadata<'static> =
      self.metadata.get().expect("a runtime callsite is published only after its metadata is set");
    if *metadata.level() > LevelFilter::current() {
      return;
    }
    let interest = self.interest.load(Ordering::Acquire);
    if interest == NEVER {
      return;
    }
    let values: Vec<Option<&dyn Value>> = values.iter().map(|value| Some(value as &dyn Value)).collect();
    let values = metadata.fields().value_set_all(&values);
    dispatcher::get_default(|current| {
      if interest == ALWAYS || current.enabled(metadata) {
        current.event(&Event::new(metadata, &values));
      }
    });
  }
}

#[derive(Clone, PartialEq, Eq, Hash)]
struct Shape {
  level: Level,
  target: String,
  fields: Vec<String>,
}

fn table() -> &'static Mutex<HashMap<Shape, &'static RuntimeCallsite>> {
  static TABLE: OnceLock<Mutex<HashMap<Shape, &'static RuntimeCallsite>>> = OnceLock::new();
  TABLE.get_or_init(|| Mutex::new(HashMap::new()))
}

/// Returns the callsite for events of `level` with `target` and `fields`, or
/// `None` when their names exceed `MAX_SHAPE_BYTES` or the table already
/// holds `MAX_CALLSITES` other shapes.
pub fn callsite(level: Level, target: &str, fields: &[&str]) -> Option<&'static RuntimeCallsite> {
  if target.len() + fields.iter().map(|name| name.len()).sum::<usize>() > MAX_SHAPE_BYTES {
    return None;
  }
  let shape = Shape { level, target: target.into(), fields: fields.iter().map(|&name| name.into()).collect() };
  let made = {
    let mut table = table().lock().unwrap_or_else(PoisonError::into_inner);
    if let Some(&callsite) = table.get(&shape) {
      return Some(callsite);
    }
    if table.len() >= MAX_CALLSITES {
      return None;
    }
    let made = leak(level, target, fields);
    table.insert(shape, made);
    made
  };
  callsite::register(made);
  Some(made)
}

/// Returns the callsite of `level` that carries the logger name and the other
/// attributes as text, for events past `MAX_CALLSITES`.
pub fn fallback(level: Level) -> &'static RuntimeCallsite {
  static FALLBACKS: OnceLock<Fallbacks> = OnceLock::new();
  let index = [Level::ERROR, Level::WARN, Level::INFO, Level::DEBUG].iter().position(|known| *known == level);
  fallbacks_in(&FALLBACKS)[index.unwrap_or(4)]
}

/// The fallback callsites from the most severe level to the least.
type Fallbacks = [&'static RuntimeCallsite; 5];

/// Returns the callsites in `cell`, or makes and registers them.
///
/// Registering runs the subscriber's code, so it comes after `cell` is filled,
/// when nobody waits for it. Until then the callsites ask the subscriber about
/// each event, as every new one does.
fn fallbacks_in(cell: &OnceLock<Fallbacks>) -> Fallbacks {
  let mut made = None;
  let fallbacks = *cell.get_or_init(|| {
    *made.insert(
      [Level::ERROR, Level::WARN, Level::INFO, Level::DEBUG, Level::TRACE]
        .map(|level| leak(level, FALLBACK_TARGET, &FALLBACK_FIELDS)),
    )
  });
  for callsite in made.into_iter().flatten() {
    callsite::register(callsite);
  }
  fallbacks
}

fn leak(level: Level, target: &str, fields: &[&str]) -> &'static RuntimeCallsite {
  let callsite: &'static RuntimeCallsite =
    Box::leak(Box::new(RuntimeCallsite { interest: AtomicU8::new(SOMETIMES), metadata: OnceLock::new() }));
  let target: &'static str = Box::leak(Box::from(target));
  let names: Vec<&'static str> = fields.iter().map(|&name| &*Box::leak(Box::<str>::from(name))).collect();
  let names: &'static [&'static str] = Box::leak(names.into_boxed_slice());
  let metadata = Metadata::new(
    "log event",
    target,
    level,
    None,
    None,
    None,
    FieldSet::new(names, identify_callsite!(callsite)),
    Kind::EVENT,
  );
  callsite.metadata.set(metadata).unwrap_or(());
  callsite
}
