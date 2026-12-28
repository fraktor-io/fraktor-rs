// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2009-2023 Lightbend Inc. <https://www.lightbend.com>
//
// Copyright (C) 2017-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

/// The API and execution context of a caller registering or looking up an extension.
#[derive(Clone, Copy)]
pub enum ExtensionCaller {
  /// Registration or lookup through the classic system, with a context ID if known.
  Classic(Option<usize>),
  /// Registration through a weak system reference, with a context ID if known.
  Weak(Option<usize>),
}

impl ExtensionCaller {
  /// Reports whether this caller already owns the factory's reservation.
  ///
  /// When both sides know their execution context ID, matching IDs establish
  /// re-entry across classic and weak paths. When neither classic side has a
  /// context ID, exclusive classic access still identifies re-entry.
  #[must_use]
  pub const fn reenters(self, owner: Self) -> bool {
    match (self, owner) {
      | (Self::Classic(None), Self::Classic(None)) => true,
      | (
        Self::Classic(Some(caller)) | Self::Weak(Some(caller)),
        Self::Classic(Some(owner)) | Self::Weak(Some(owner)),
      ) => caller == owner,
      | _ => false,
    }
  }

  /// A typed registration may wait only when the waiting and owning contexts
  /// have distinct identities. Anonymous contexts cannot rule out re-entry.
  #[must_use]
  pub const fn may_wait_for_typed_owner(self, owner: Self) -> bool {
    match (self, owner) {
      | (Self::Weak(Some(caller)), Self::Classic(Some(owner)) | Self::Weak(Some(owner))) => caller != owner,
      | _ => false,
    }
  }
}
