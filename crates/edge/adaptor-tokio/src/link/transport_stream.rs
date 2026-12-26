// SPDX-License-Identifier: Apache-2.0

//! Raw TCP, TLS-terminated, or WebSocket transport stream of an accepted edge connection.

use std::{
  io,
  pin::Pin,
  task::{Context, Poll},
};

use tokio::{
  io::{AsyncRead, AsyncWrite, ReadBuf},
  net::TcpStream,
};
use tokio_rustls::server::TlsStream;

use super::websocket_bytes::WebSocketBytes;
use crate::hub::EdgePeerInfo;

/// Transport stream behind an accepted connection: plain TCP, `rustls` TLS, or WebSocket over either.
pub(crate) enum TransportStream {
  Plain(TcpStream),
  Tls(Box<TlsStream<TcpStream>>),
  WebSocket(Box<WebSocketBytes>),
}

impl TransportStream {
  /// Resets the underlying TCP socket immediately on drop.
  pub(crate) fn set_zero_linger(&self) {
    match self {
      | Self::Plain(tcp) => tcp.set_zero_linger().unwrap_or_default(),
      | Self::Tls(tls) => tls.get_ref().0.set_zero_linger().unwrap_or_default(),
      | Self::WebSocket(websocket) => websocket.transport().set_zero_linger(),
    }
  }

  /// Tells whether the peer can end its sending side and still receive. A WebSocket peer cannot.
  pub(crate) const fn half_closes(&self) -> bool {
    match self {
      | Self::Plain(_) | Self::Tls(_) => true,
      | Self::WebSocket(_) => false,
    }
  }

  /// Extracts transport metadata used by multi-device authenticators.
  pub(crate) fn peer_info(&self) -> io::Result<EdgePeerInfo> {
    match self {
      | Self::Plain(tcp) => Ok(EdgePeerInfo::new(tcp.peer_addr()?, tcp.local_addr()?, false, None, Vec::new())),
      | Self::Tls(tls) => {
        let (tcp, session) = tls.get_ref();
        let server_name = session.server_name().map(str::to_owned);
        let certs = session
          .peer_certificates()
          .map(|list| list.iter().map(|cert| cert.as_ref().to_vec()).collect())
          .unwrap_or_default();
        Ok(EdgePeerInfo::new(tcp.peer_addr()?, tcp.local_addr()?, true, server_name, certs))
      },
      | Self::WebSocket(websocket) => websocket.transport().peer_info(),
    }
  }
}

impl AsyncRead for TransportStream {
  fn poll_read(self: Pin<&mut Self>, cx: &mut Context<'_>, buf: &mut ReadBuf<'_>) -> Poll<io::Result<()>> {
    match self.get_mut() {
      | Self::Plain(tcp) => Pin::new(tcp).poll_read(cx, buf),
      | Self::Tls(tls) => Pin::new(tls.as_mut()).poll_read(cx, buf),
      | Self::WebSocket(websocket) => Pin::new(websocket.as_mut()).poll_read(cx, buf),
    }
  }
}

impl AsyncWrite for TransportStream {
  fn poll_write(self: Pin<&mut Self>, cx: &mut Context<'_>, buf: &[u8]) -> Poll<io::Result<usize>> {
    match self.get_mut() {
      | Self::Plain(tcp) => Pin::new(tcp).poll_write(cx, buf),
      | Self::Tls(tls) => Pin::new(tls.as_mut()).poll_write(cx, buf),
      | Self::WebSocket(websocket) => Pin::new(websocket.as_mut()).poll_write(cx, buf),
    }
  }

  fn poll_flush(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
    match self.get_mut() {
      | Self::Plain(tcp) => Pin::new(tcp).poll_flush(cx),
      | Self::Tls(tls) => Pin::new(tls.as_mut()).poll_flush(cx),
      | Self::WebSocket(websocket) => Pin::new(websocket.as_mut()).poll_flush(cx),
    }
  }

  fn poll_shutdown(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
    match self.get_mut() {
      | Self::Plain(tcp) => Pin::new(tcp).poll_shutdown(cx),
      | Self::Tls(tls) => Pin::new(tls.as_mut()).poll_shutdown(cx),
      | Self::WebSocket(websocket) => Pin::new(websocket.as_mut()).poll_shutdown(cx),
    }
  }
}
