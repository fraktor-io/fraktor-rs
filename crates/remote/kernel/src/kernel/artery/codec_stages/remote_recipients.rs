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

//! Recipients that the decoder looks up, and the one it waits for (Codecs.scala:524-575,605-627).

use alloc::{
  collections::BTreeSet,
  string::{String, ToString},
};
use core::time::Duration;

use fraktor_actor_kernel::kernel::actor::actor_ref::ActorRef;
use fraktor_remote_domain::artery_codec_stage::{
  forgets_banned_recipients, on_decoded_recipient, on_retried_recipient, RecipientRetryAction,
  RECIPIENT_RETRY_INTERVAL_MILLIS,
};
use fraktor_stream_kernel::kernel::{
  async_time::{StageTimers, TimerKey},
  error::StreamError,
};

use crate::kernel::{
  envelope::{HeaderRef, LaneEnvelope, PooledFrame},
  serialization::ActorRefResolveCache,
};

pub(super) const RETRY: TimerKey = TimerKey::new(0);

/// The references of one decoder. It accepts no frame while an envelope waits.
pub(super) struct RemoteRecipients {
  cache: ActorRefResolveCache,
  timers: StageTimers,
  banned: BTreeSet<String>,
  waiting: Option<(u32, LaneEnvelope<PooledFrame>)>,
}

impl RemoteRecipients {
  pub(super) const fn new(cache: ActorRefResolveCache, timers: StageTimers) -> Self {
    Self { cache, timers, banned: BTreeSet::new(), waiting: None }
  }

  pub(super) fn resolve(&mut self, reference: &Option<HeaderRef>) -> Option<ActorRef> {
    Self::path(reference).map(|path| self.cache.resolve(path.to_string()))
  }

  /// Returns `envelope` if it can go on now, and keeps it otherwise.
  pub(super) fn admit(
    &mut self,
    envelope: LaneEnvelope<PooledFrame>,
    unresolved: bool,
  ) -> Result<Option<LaneEnvelope<PooledFrame>>, StreamError> {
    let banned = unresolved && Self::path(&envelope.header.recipient).is_some_and(|path| self.banned.contains(path));
    self.settle(on_decoded_recipient(unresolved, banned), envelope)
  }

  /// Looks the recipient of the waiting envelope up again.
  pub(super) fn retry(&mut self) -> Result<Option<LaneEnvelope<PooledFrame>>, StreamError> {
    let Some((attempts_left, mut envelope)) = self.waiting.take() else {
      return Ok(None);
    };
    envelope.recipient = self.resolve(&envelope.header.recipient);
    let unresolved = envelope.recipient.as_ref().is_some_and(ActorRefResolveCache::is_unresolved_remote);
    self.settle(on_retried_recipient(unresolved, attempts_left), envelope)
  }

  fn settle(
    &mut self,
    action: RecipientRetryAction,
    envelope: LaneEnvelope<PooledFrame>,
  ) -> Result<Option<LaneEnvelope<PooledFrame>>, StreamError> {
    match action {
      | RecipientRetryAction::Forward => {},
      | RecipientRetryAction::Wait { attempts_left } => {
        self.waiting = Some((attempts_left, envelope));
        self
          .timers
          .schedule_once(RETRY, Duration::from_millis(RECIPIENT_RETRY_INTERVAL_MILLIS))
          .map_err(StreamError::from_error)?;
        return Ok(None);
      },
      | RecipientRetryAction::Ban => {
        if forgets_banned_recipients(self.banned.len()) {
          self.banned.clear();
        }
        self.banned.extend(Self::path(&envelope.header.recipient).map(ToString::to_string));
      },
    }
    Ok(Some(envelope))
  }

  fn path(reference: &Option<HeaderRef>) -> Option<&str> {
    match reference {
      | Some(HeaderRef::Literal(path)) => Some(path),
      | _ => None,
    }
  }
}
