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

//! Whether a peer belongs to the same cluster by its certificate (`SessionVerifier.scala:53-79`).

use super::ExactBytes;

/// What `PeerSubjectVerifier` answers about a session.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PeerSubjectVerdict {
  /// Both certificates have a subject name in common.
  Accepted,
  /// None of the subject names of the peer is a local one.
  NoSharedName,
  /// The peer showed no certificate.
  NoCertificate,
}

impl PeerSubjectVerdict {
  /// Judges the subject names in the certificate of the peer by those in the certificate of this node, all
  /// in UTF-8. `peer` is `None` when the peer showed no certificate.
  #[must_use]
  pub fn of<N: AsRef<[u8]>>(own: &[N], peer: Option<&[N]>) -> Self {
    let Some(peer) = peer else {
      return Self::NoCertificate;
    };
    let mut index = 0;
    while index < own.len() {
      if ExactBytes::new(own[index].as_ref()).is_among(peer) {
        return Self::Accepted;
      }
      index += 1;
    }
    Self::NoSharedName
  }
}
