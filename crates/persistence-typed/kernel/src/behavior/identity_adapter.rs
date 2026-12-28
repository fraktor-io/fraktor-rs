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

//! Default event representation.

use crate::EventAdapter;
use alloc::{vec, vec::Vec};
use fraktor_actor_kernel::kernel::{actor::supervision::ActorError, message::Message};

pub(super) struct IdentityAdapter;

impl<E: Clone + Send + Sync + 'static> EventAdapter<E> for IdentityAdapter {
  fn adapt_to_journal(&self, event: &E) -> Message {
    Message::new(event.clone())
  }
  fn adapt_from_journal(&self, payload: &Message, _manifest: &str) -> Result<Vec<E>, ActorError> {
    payload
      .downcast_ref::<E>()
      .map(|event| vec![event.clone()])
      .ok_or_else(|| ActorError::message("Unexpected journal event type"))
  }
}
