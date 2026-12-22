// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
// Copyright (C) 2009-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! The stored payloads for one actor incarnation and service key.

use super::Membership;

#[derive(Clone)]
pub(super) struct RegistryEntry<A, S, U> {
  pub(super) actor: A,
  pub(super) instance: Option<S>,
  pub(super) subscriber: Option<U>,
}

impl<A, S, U> RegistryEntry<A, S, U> {
  pub(super) fn membership(&self) -> Membership {
    Membership { registered: self.instance.is_some(), subscribed: self.subscriber.is_some() }
  }

  pub(super) fn update(&mut self, incoming: Self, membership: Membership) {
    self.instance = self.instance.take().or(incoming.instance).filter(|_| membership.registered);
    self.subscriber = self.subscriber.take().or(incoming.subscriber).filter(|_| membership.subscribed);
  }
}
