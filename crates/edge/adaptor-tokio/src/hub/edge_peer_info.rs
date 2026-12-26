// SPDX-License-Identifier: Apache-2.0

//! Transport-level peer metadata inspected during device authentication.

use std::net::SocketAddr;

/// Metadata of an accepted edge connection, provided to a hub's authenticator.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct EdgePeerInfo {
  peer_addr: SocketAddr,
  local_addr: SocketAddr,
  tls: bool,
  server_name: Option<String>,
  peer_certificates: Vec<Vec<u8>>,
}

impl EdgePeerInfo {
  pub(crate) const fn new(
    peer_addr: SocketAddr,
    local_addr: SocketAddr,
    tls: bool,
    server_name: Option<String>,
    peer_certificates: Vec<Vec<u8>>,
  ) -> Self {
    Self { peer_addr, local_addr, tls, server_name, peer_certificates }
  }

  /// Returns the remote socket address of the edge device.
  #[must_use]
  pub const fn peer_addr(&self) -> SocketAddr {
    self.peer_addr
  }

  /// Returns the local listener socket address that accepted the connection.
  #[must_use]
  pub const fn local_addr(&self) -> SocketAddr {
    self.local_addr
  }

  /// Tells whether the connection was terminated with TLS.
  #[must_use]
  pub const fn is_tls(&self) -> bool {
    self.tls
  }

  /// Returns the TLS Server Name Indication (SNI) hostname, if the peer supplied one.
  #[must_use]
  pub fn server_name(&self) -> Option<&str> {
    self.server_name.as_deref()
  }

  /// Returns the DER-encoded client certificates presented during mutual TLS, if any.
  #[must_use]
  pub fn peer_certificates(&self) -> &[Vec<u8>] {
    &self.peer_certificates
  }
}
