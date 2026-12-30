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

//! Hands what a selector reports to the actors of its channels.

use fraktor_actor_port::io::requests::Interest;
use fraktor_actor_port::io::{IoEvent, IoEventSink};

use super::registration_table::RegistrationTable;
use super::{ChannelReadable, ChannelWritable};
use crate::kernel::sync::Arc;

/// Hands what a selector reports to the actors of its channels.
///
/// An event of a channel that is not open any more reaches nobody. The sink knows neither the selector nor
/// its registry, so none of them keeps another alive in a circle.
pub(super) struct RegistrationSink {
  table: Arc<RegistrationTable>,
}

impl RegistrationSink {
  pub(super) const fn new(table: Arc<RegistrationTable>) -> Self {
    Self { table }
  }
}

impl IoEventSink for RegistrationSink {
  fn post(&self, event: IoEvent) {
    match event {
      | IoEvent::Ready { key, op, interest } => {
        let Some(actor) = self.table.ready(key, interest, op) else {
          return;
        };
        match interest {
          | Interest::Read => actor.tell(ChannelReadable, actor.no_sender()),
          | Interest::Write => actor.tell(ChannelWritable, actor.no_sender()),
        }
      },
      | IoEvent::Closed { key } => {
        if let Some(and_then) = self.table.vacate(key) {
          and_then();
        }
      },
      | completion => {
        if let Some(actor) = self.table.actor(completion.key()) {
          actor.tell(completion, actor.no_sender());
        }
      },
    }
  }
}
