// SPDX-License-Identifier: Apache-2.0

//! WebSocket connection of an edge device, read and written as the bytes of its frames.

#[cfg(test)]
#[path = "websocket_bytes_test.rs"]
mod tests;

use std::{
  io,
  pin::Pin,
  task::{ready, Context, Poll},
};

use fraktor_edge_kernel_domain::EdgeProfile;
use futures_util::{Sink, Stream};
use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};
use tokio_tungstenite::{
  accept_async_with_config,
  tungstenite::{
    error::{Error, ProtocolError},
    protocol::WebSocketConfig,
    Bytes, Message,
  },
  WebSocketStream,
};

use super::transport_stream::TransportStream;

/// Smallest limit on the size of a message, so that a device may put several short frames in one.
const MIN_MESSAGE_LIMIT: usize = 4096;
/// Room for everything of a frame that is not its payload.
const FRAME_OVERHEAD: usize = 64;
const READ_BUFFER_BYTES: usize = 4096;

/// Server side of a WebSocket connection.
///
/// Each write becomes one binary message, and the connection task writes one frame at a time. The
/// borders of the messages from the device carry no meaning. Pings are answered while the
/// connection is read.
///
/// A close message from the device reads as the end of the stream. WebSocket has no half-closed
/// state, so later writes fail.
pub(crate) struct WebSocketBytes {
  socket: WebSocketStream<TransportStream>,
  /// Rest of the last message, which did not fit the buffer of the reader.
  unread: Bytes,
  ended: bool,
}

impl WebSocketBytes {
  /// Answers the upgrade request of the device.
  pub(super) async fn accept(transport: TransportStream, profile: EdgeProfile) -> io::Result<Self> {
    let limit = Some(MIN_MESSAGE_LIMIT.max(usize::from(profile.max_frame_bytes()) + FRAME_OVERHEAD));
    let config = WebSocketConfig::default()
      .read_buffer_size(READ_BUFFER_BYTES)
      .write_buffer_size(0)
      .max_message_size(limit)
      .max_frame_size(limit);
    let socket = accept_async_with_config(transport, Some(config)).await.map_err(io_error)?;
    Ok(Self { socket, unread: Bytes::new(), ended: false })
  }

  pub(super) fn transport(&self) -> &TransportStream {
    self.socket.get_ref()
  }
}

/// `InvalidData` tells the connection task that the device does not speak the protocol.
fn io_error(error: Error) -> io::Error {
  let kind = match error {
    | Error::Io(error) => return error,
    | Error::ConnectionClosed | Error::AlreadyClosed | Error::Protocol(ProtocolError::SendAfterClosing) => {
      io::ErrorKind::ConnectionAborted
    },
    | Error::Protocol(ProtocolError::ResetWithoutClosingHandshake) => io::ErrorKind::ConnectionReset,
    | _ => io::ErrorKind::InvalidData,
  };
  io::Error::new(kind, error)
}

impl AsyncRead for WebSocketBytes {
  fn poll_read(self: Pin<&mut Self>, cx: &mut Context<'_>, buf: &mut ReadBuf<'_>) -> Poll<io::Result<()>> {
    let this = self.get_mut();
    // An empty message must not look like the end of the stream.
    while this.unread.is_empty() && !this.ended {
      match ready!(Pin::new(&mut this.socket).poll_next(cx)) {
        | Some(Ok(Message::Binary(bytes))) => this.unread = bytes,
        | Some(Ok(Message::Ping(_) | Message::Pong(_))) => {},
        | Some(Ok(Message::Close(_))) | None => this.ended = true,
        | Some(Ok(Message::Text(_) | Message::Frame(_))) => {
          return Poll::Ready(Err(io::Error::new(io::ErrorKind::InvalidData, "not a binary message")));
        },
        | Some(Err(error)) => return Poll::Ready(Err(io_error(error))),
      }
    }
    let count = this.unread.len().min(buf.remaining());
    buf.put_slice(&this.unread.split_to(count));
    Poll::Ready(Ok(()))
  }
}

impl AsyncWrite for WebSocketBytes {
  fn poll_write(self: Pin<&mut Self>, cx: &mut Context<'_>, buf: &[u8]) -> Poll<io::Result<usize>> {
    let mut socket = Pin::new(&mut self.get_mut().socket);
    ready!(socket.as_mut().poll_ready(cx)).map_err(io_error)?;
    socket.start_send(Message::Binary(Bytes::copy_from_slice(buf))).map_err(io_error)?;
    Poll::Ready(Ok(buf.len()))
  }

  fn poll_flush(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
    Pin::new(&mut self.get_mut().socket).poll_flush(cx).map_err(io_error)
  }

  /// Sends the close message, or the answer to that of the device, and ends the transport below.
  fn poll_shutdown(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
    let this = self.get_mut();
    ready!(Pin::new(&mut this.socket).poll_close(cx)).map_err(io_error)?;
    Pin::new(this.socket.get_mut()).poll_shutdown(cx)
  }
}
