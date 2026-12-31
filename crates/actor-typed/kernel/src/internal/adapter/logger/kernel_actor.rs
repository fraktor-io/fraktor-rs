// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2017-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Thin `ActorMdc`-attaching [`ActorLogger`] delegating to Classic
//! [`LogPublisher`].

use alloc::{
  borrow::ToOwned,
  collections::BTreeMap,
  string::{String, ToString},
  vec::Vec,
};
use core::cell::RefCell;

use fraktor_actor_kernel::kernel::actor::{
  actor_system::WeakActorSystem,
  address::AddressDisplay,
  logging::{event_origin::EventThread, LogClass, LogLevel as ClassicLogLevel, LogMarker, LogPublisher, Mdc, MdcValue},
  supervision::{ActorError, FailureCause},
  ActorContext as ClassicActorContext,
};
use fraktor_actor_kernel::kernel::drop_one_by_one::{DropOneByOne, FailureChain};

use crate::logging::{ActorLogger, LogLevel, TraceLogEvent};

const PEKKO_SOURCE_KEY: &str = "pekkoSource";
const SOURCE_ACTOR_SYSTEM_KEY: &str = "sourceActorSystem";
const PEKKO_ADDRESS_KEY: &str = "pekkoAddress";
const PEKKO_TAGS_KEY: &str = "pekkoTags";
const SOURCE_THREAD_KEY: &str = "sourceThread";

/// Real-system [`ActorLogger`] backed by Classic [`LogPublisher`].
///
/// Attaches `ActorMdc` fields (`pekkoSource`, `sourceActorSystem`,
/// `pekkoAddress`, `pekkoTags`, `sourceThread`, and dynamic per-message MDC)
/// and delegates classic 4-level log dispatch and filter checks directly to
/// [`LogPublisher`]. `sourceThread` is the name of the thread, or the tag
/// `ctx-<id>` of the execution context on a host that cannot name it. Typed
/// `Trace` logs publish [`TraceLogEvent`] through the
/// same publisher.
pub(crate) struct KernelActorLogger {
  publisher: Option<LogPublisher>,
  system: WeakActorSystem,
  /// Entries that stay the same for the life of the actor.
  fixed_mdc: Mdc,
  extra_mdc: RefCell<BTreeMap<String, String>>,
}

impl KernelActorLogger {
  /// Builds a logger bound to the classic context of a typed actor.
  pub(crate) fn from_classic(classic: &ClassicActorContext<'_>) -> Self {
    let self_ref = classic.self_ref();
    let path = self_ref.path();
    let address = path.root().address();
    let tags = classic.actor_tags().into_iter().collect::<Vec<_>>().join(",");
    let log_source = path.to_string();
    let mut fixed_mdc = Mdc::new();
    fixed_mdc.insert(PEKKO_SOURCE_KEY.to_owned(), MdcValue::from(log_source.clone()));
    fixed_mdc.insert(SOURCE_ACTOR_SYSTEM_KEY.to_owned(), MdcValue::from(address.system().to_owned()));
    fixed_mdc.insert(PEKKO_ADDRESS_KEY.to_owned(), MdcValue::from(AddressDisplay::new(address).to_string()));
    if !tags.is_empty() {
      fixed_mdc.insert(PEKKO_TAGS_KEY.to_owned(), MdcValue::from(tags));
    }
    let publisher = classic.event_stream().map(|stream| {
      LogPublisher::with_filter(&stream, &log_source, LogClass::ACTOR, stream.logging_filter())
        .with_actor_log_class(classic.actor_log_class())
    });
    Self { publisher, system: classic.system(), fixed_mdc, extra_mdc: RefCell::new(BTreeMap::new()) }
  }

  /// Replaces the logger name reported on subsequent events from this actor.
  pub(crate) fn set_logger_name(&mut self, name: &str) {
    if let Some(publisher) = &mut self.publisher {
      publisher.set_logger_name(name);
    }
  }

  fn current_mdc(&self) -> Mdc {
    let mut mdc = self.fixed_mdc.clone();
    if let Some(thread) = EventThread::current() {
      mdc.insert(SOURCE_THREAD_KEY.to_owned(), MdcValue::from(thread.into_label()));
    }
    for (key, value) in self.extra_mdc.borrow().iter() {
      mdc.insert(key.clone(), MdcValue::from(value.clone()));
    }
    mdc
  }
}

impl ActorLogger for KernelActorLogger {
  fn log(&self, level: LogLevel, message: &str, cause: Option<FailureCause>, marker: Option<&str>) {
    // The last clone may go here, and its drop must not meet a panic of the logger.
    let causes = DropOneByOne(FailureChain::new(cause));
    let cause = causes.outermost();
    let Some(publisher) = &self.publisher else {
      return;
    };
    let log_marker = marker.map(LogMarker::new);
    match level.to_classic() {
      | Some(classic_level) => {
        publisher.publish_event(classic_level, message, cause, log_marker, || Some(self.current_mdc()));
      },
      | None => {
        if !publisher.is_enabled_with_marker(ClassicLogLevel::Debug, log_marker.as_ref()) {
          return;
        }
        let mut event = match cause {
          | Some(cause) => TraceLogEvent::with_failure_cause(cause, publisher.log_source().to_owned(), message),
          | None => TraceLogEvent::new(publisher.log_source().to_owned(), message),
        }
        .with_diagnostics(self.current_mdc(), publisher.actor_log_class());
        if let Some(marker) = log_marker {
          event = event.with_marker(marker);
        }
        if let Some(name) = publisher.logger_name() {
          event = event.with_logger_name(name.to_owned());
        }
        publisher.publish_custom(event);
      },
    }
  }

  fn describe_failure(&self, error: &ActorError) -> Option<ActorError> {
    self.system.describe_failure(error)
  }

  fn set_mdc(&self, mdc: &BTreeMap<String, String>) {
    // Mirrors `MDC.put` in `WithMdcBehaviorInterceptor.setMdcValues`: the
    // entries are added to the ones already set, and a repeated key takes the
    // new value.
    self.extra_mdc.borrow_mut().extend(mdc.iter().map(|(key, value)| (key.clone(), value.clone())));
  }

  fn clear_mdc(&self) {
    self.extra_mdc.borrow_mut().clear();
  }

  fn is_enabled(&self, level: LogLevel) -> bool {
    self
      .publisher
      .as_ref()
      .is_some_and(|publisher| publisher.is_enabled(level.to_classic().unwrap_or(ClassicLogLevel::Debug)))
  }
}
