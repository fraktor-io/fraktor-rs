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

//! The messages in the envelopes of the transport (`RemoteActorRefProvider.scala:116-152`).

use fraktor_actor_kernel::kernel::{
  actor::{actor_ref::ActorRef, actor_ref_provider::DeadLetterUnwrapper, dead_letter::DeadLetter},
  message::Message,
  sync::Weak,
};

use super::provider_internals::ProviderInternals;
use crate::kernel::{envelope::OutboundEnvelope, system_message::SystemMessageEnvelope};

/// Names the message of an envelope among the dead letters, and not the envelope.
///
/// Mirrors `RemoteDeadLetterActorRef`. Its cases for `EndpointManager.Send` belong to classic remoting.
pub(super) struct RemoteDeadLetterUnwrapper(Weak<ProviderInternals>);

impl RemoteDeadLetterUnwrapper {
  pub(super) const fn new(provider: Weak<ProviderInternals>) -> Self {
    Self(provider)
  }

  fn reference(&self, path: Option<&str>, dead_letters: &ActorRef) -> ActorRef {
    let resolved = path.and_then(|path| self.0.upgrade().map(|provider| provider.resolve_text(path)));
    resolved.unwrap_or_else(|| dead_letters.clone())
  }
}

impl DeadLetterUnwrapper for RemoteDeadLetterUnwrapper {
  fn unwrap(&self, message: &Message, dead_letters: &ActorRef) -> Option<DeadLetter> {
    let envelope = message.downcast_ref::<OutboundEnvelope<Message>>()?;
    let inner = envelope.message();
    let inner = inner.downcast_ref::<SystemMessageEnvelope<Message>>().map_or(inner, SystemMessageEnvelope::payload);
    Some(DeadLetter::from_message(
      inner.clone(),
      self.reference(envelope.sender(), dead_letters),
      self.reference(envelope.recipient(), dead_letters),
    ))
  }
}
