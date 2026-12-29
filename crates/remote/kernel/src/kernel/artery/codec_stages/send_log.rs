// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2016-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! The debug entry for each sent message (`Codecs.scala:69, 120-124, 166-171`).

use core::{
  any::{type_name, Any},
  fmt::{from_fn, Display},
  sync::atomic::{AtomicBool, Ordering},
};

use alloc::{format, string::String};

use fraktor_actor_kernel::kernel::{
  actor::{
    actor_system::WeakActorSystem,
    logging::{LogClass, LogLevel, LogPublisher},
  },
  message::Message,
  sync::Arc,
};

use super::encode_failure_log::LOG_SOURCE;
use crate::kernel::envelope::OutboundEnvelope;

/// Tells of sent messages if the setting and debug logging were both on when the stage started.
#[derive(Clone)]
pub(super) struct SendLog {
  log: Option<LogPublisher>,
  is_on: Arc<AtomicBool>,
}

impl SendLog {
  pub(super) fn new(system: &WeakActorSystem) -> Self {
    let log = system
      .event_stream()
      .map(|events| LogPublisher::with_filter(&events, LOG_SOURCE, LogClass::new(0), events.logging_filter()));
    Self { log, is_on: Arc::new(AtomicBool::new(false)) }
  }

  /// Decides for the life of the stage, in its `preStart`. `is_asked_for` is `log-sent-messages`.
  pub(super) fn start(&self, is_asked_for: bool) {
    let is_on = is_asked_for && self.log.as_ref().is_some_and(LogPublisher::is_debug_enabled);
    self.is_on.store(is_on, Ordering::Relaxed);
  }

  /// Tells of `envelope`. The text of the message is made only for an entry that is written.
  pub(super) fn sent<M: Any>(&self, envelope: &OutboundEnvelope<M>) {
    if !self.is_on.load(Ordering::Relaxed) {
      return;
    }
    let Some(log) = &self.log else { return };
    let reference = |path: Option<&str>| path.map(|path| format!("Actor[{path}]")).unwrap_or_default();
    let message = from_fn(|formatter| formatter.write_str(&message_text(envelope.message())));
    log.log::<&dyn Display>(
      LogLevel::Debug,
      "sending remote message [{}] to [{}] from [{}]",
      &[&message, &reference(envelope.recipient()), &reference(envelope.sender())],
    );
  }
}

fn message_text<M: Any>(message: &M) -> String {
  (message as &dyn Any).downcast_ref::<Message>().map_or_else(|| String::from(type_name::<M>()), Message::display_text)
}
