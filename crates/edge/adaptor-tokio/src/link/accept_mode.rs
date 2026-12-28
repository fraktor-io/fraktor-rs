// SPDX-License-Identifier: Apache-2.0

//! What a listener negotiates with a device before the first frame.

use std::io;

use fraktor_edge_kernel_domain::EdgeProfile;
use tokio::net::TcpStream;
use tokio_rustls::TlsAcceptor;

use super::{transport_stream::TransportStream, websocket_bytes::WebSocketBytes};

/// Layers between the TCP connection and the frames. The default is none, which is raw TCP.
#[derive(Clone, Default)]
pub(crate) struct AcceptMode {
  tls: Option<TlsAcceptor>,
  websocket: bool,
}

impl AcceptMode {
  /// Terminates TLS below everything else.
  pub(crate) fn with_tls(mut self, acceptor: TlsAcceptor) -> Self {
    self.tls = Some(acceptor);
    self
  }

  /// Carries the frames in WebSocket messages.
  pub(crate) const fn with_websocket(mut self) -> Self {
    self.websocket = true;
    self
  }

  /// Completes the handshakes of all layers. The caller bounds the time.
  pub(super) async fn accept(&self, stream: TcpStream, profile: EdgeProfile) -> io::Result<TransportStream> {
    let transport = match &self.tls {
      | Some(acceptor) => TransportStream::Tls(Box::new(acceptor.accept(stream).await?)),
      | None => TransportStream::Plain(stream),
    };
    if self.websocket {
      Ok(TransportStream::WebSocket(Box::new(WebSocketBytes::accept(transport, profile).await?)))
    } else {
      Ok(transport)
    }
  }
}
