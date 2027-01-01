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

//! The session check of `rotating-keys-engine` (`SessionVerifier.scala:47-81`).

#[cfg(test)]
#[path = "peer_subject_verifier_test.rs"]
mod tests;

use fraktor_remote_domain::tls::PeerSubjectVerdict;
use fraktor_remote_port::tls::{TlsError, TlsSession};
use rustls::pki_types::CertificateDer;

use super::x509_readers::get_all_subject_names;

/// Accepts a peer whose certificate has a subject name in common with the certificate of this node, and so allows
/// mutual authentication where the nodes of a cluster share a name.
///
/// The subject names are the common name and the DNS names among the subject alternative names. They have to be equal,
/// also in case, and a wildcard is only itself. Give one for each side of the node to
/// [`RustlsEngineProvider::with_peer_subject_verifiers`](super::RustlsEngineProvider::with_peer_subject_verifiers).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PeerSubjectVerifier {
  own_names: Vec<String>,
}

impl PeerSubjectVerifier {
  /// Compares the peers with `certificate`, the one that this node shows to them.
  ///
  /// # Errors
  ///
  /// Returns [`TlsError::Failed`] when the certificate cannot be read.
  pub fn new(certificate: &CertificateDer<'_>) -> Result<Self, TlsError> {
    Ok(Self { own_names: get_all_subject_names(certificate)?.into_iter().collect() })
  }

  /// Verifies the session of an outbound or an inbound connection (`verifyPeerCertificates`).
  ///
  /// # Errors
  ///
  /// Returns [`TlsError::SessionRefused`] when the peer shares no subject name with this node, and
  /// [`TlsError::Failed`] when it showed no certificate or one that cannot be read.
  pub fn verify(&self, session: &TlsSession) -> Result<(), TlsError> {
    let peer = session.peer_certificates().first().map(|certificate| get_all_subject_names(certificate));
    let peer: Option<Vec<String>> = peer.transpose()?.map(|names| names.into_iter().collect());
    match PeerSubjectVerdict::of(&self.own_names, peer.as_deref()) {
      | PeerSubjectVerdict::Accepted => Ok(()),
      // Pekko drops its refusal and throws at the first certificate (`SessionVerifier.scala:61-64`).
      | PeerSubjectVerdict::NoCertificate => Err(TlsError::Failed("No peer certificates".to_owned())),
      | PeerSubjectVerdict::NoSharedName => {
        let (peer, own) = (peer.unwrap_or_default().join(", "), self.own_names.join(", "));
        let reason = format!("None of the peer subject names [{peer}] were in local subject names [{own}]");
        Err(TlsError::SessionRefused(reason))
      },
    }
  }
}
