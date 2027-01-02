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

//! The predicate that a test uses to mute an expected log event.

mod cause_hierarchy;
mod event_filter_impl;
mod event_filter_listener;
mod event_sink_registry;

pub use cause_hierarchy::CauseHierarchy;
pub(crate) use event_filter_listener::{install_listener, EventFilterListenerScope};
pub use event_sink_registry::EventSinkRegistry;

use std::{slice, sync::Arc};

use fraktor_actor_kernel::kernel::actor::actor_system::ActorSystem;
use fraktor_actor_kernel::kernel::actor::logging::LogLevel;
use fraktor_actor_kernel::kernel::drop_one_by_one::DropOneByOne;
use fraktor_actor_kernel::kernel::UserValue;

use self::event_filter_impl::{CauseType, EventFilterText, FilterCause};
use crate::test_kit_extension::TestKitSettings;

#[cfg(test)]
#[path = "event_filter_test.rs"]
mod tests;

/// Decides whether a log event is one that a test expects.
///
/// Mirrors `org.apache.pekko.testkit.EventFilter`. Pekko builds a filter from
/// the kind of the event, an optional source, an optional text, and the
/// number of occurrences the test expects, and its `intercept` mutes the
/// matching events while the test body runs. The port keeps those parts:
/// the level, for an error the cause (by its name, or by the concrete
/// type of its value), the source compared whole, one
/// text restriction, and the expected count, which defaults to
/// `usize::MAX` and so is not checked; [`with_occurrences`](Self::with_occurrences)
/// narrows it to an exact count.
#[derive(Clone, Debug)]
pub struct EventFilter {
  level: LogLevel,
  cause: Option<FilterCause>,
  cause_type: Option<CauseType>,
  source: Option<String>,
  text: EventFilterText,
  occurrences: usize,
}

impl EventFilter {
  /// Runs `body` while muting the events this filter matches, and
  /// leaves the number of matched events unasserted.
  ///
  /// Mirrors `EventFilter.intercept` called for its side of muting
  /// alone: the port cannot keep `intercept`'s own name for a second
  /// meaning, so it carries the `any` suffix of `expectMsgType`'s
  /// sibling `expectMsgAnyOf`. The matched events are discarded, as
  /// `intercept` discards them after counting.
  ///
  /// # Panics
  ///
  /// Panics when the system has no event sink.
  pub fn intercept_any<R>(&self, system: &mut ActorSystem, body: impl FnOnce() -> R) -> R {
    self.clone().with_occurrences(usize::MAX).intercept(system, body)
  }

  /// Runs `body` while muting the events this filter matches, then checks
  /// the number the listener received from the event stream.
  ///
  /// Mirrors `EventFilter.intercept`, which installs the filter on the event
  /// stream, runs the body, and fails when the number of matching events differs
  /// from the expected count. The expected count is the filter's
  /// `occurrences`, which defaults to `usize::MAX` and so checks no count;
  /// [`with_occurrences`](Self::with_occurrences) narrows it to an exact
  /// number. The port ensures the system's listener is subscribed, arms its
  /// registry, drives the system to idle, and waits at most the filter leeway
  /// for the events that other threads are publishing. Then it checks the
  /// count and disarms the filter.
  ///
  /// # Panics
  ///
  /// Panics when the system has no event sink, or when the number of matching
  /// events after the body differs from a finite filter's occurrences.
  pub fn intercept<R>(&self, system: &mut ActorSystem, body: impl FnOnce() -> R) -> R {
    let body = UserValue::new(body);
    let registry = registry_of(system).expect("the actor system has no event sink to intercept");
    let settings = TestKitSettings::from_system(system);
    let leeway = settings.dilated(settings.test_event_filter_leeway());
    let _listener = EventFilterListenerScope::enter(system, &registry);
    registry.with_filters(slice::from_ref(self), system.uid(), leeway, || {
      // The outcome belongs to this call until it returns.
      let mut outcome = DropOneByOne(Some(body.into_inner()()));
      system.run_until_idle();
      outcome.take().expect("nobody else takes the outcome")
    })
  }
}

/// Returns the registry the system publishes to, if any.
fn registry_of(system: &ActorSystem) -> Option<Arc<EventSinkRegistry>> {
  let sink = system.event_sink()?;
  sink.as_any().downcast_ref::<EventSinkRegistry>().cloned().map(Arc::new)
}
