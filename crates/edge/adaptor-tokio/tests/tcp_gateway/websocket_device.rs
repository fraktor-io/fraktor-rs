// SPDX-License-Identifier: Apache-2.0

//! Edge device that speaks WebSocket, as a browser or an edge worker does.

use std::net::SocketAddr;

use fraktor_edge_kernel::{
  message::{EdgeActorId, EdgeMessage},
  wire::{EdgeFrameDecoder, EdgeWireCodec},
};
use fraktor_edge_kernel_domain::EdgeProfile;
use fraktor_edge_port::{
  frame::{EdgeFrame, EdgeFrameKind},
  EdgeCodecPort,
};
use futures_util::{SinkExt, StreamExt};
use tokio::{
  io::{AsyncRead, AsyncWrite},
  net::TcpStream,
};
use tokio_tungstenite::{
  client_async,
  tungstenite::{Error, Message},
  WebSocketStream,
};

use crate::test_time::within_deadline;

const PROFILE: EdgeProfile = EdgeProfile::constrained();

pub(crate) struct WebSocketDevice<S> {
  socket: WebSocketStream<S>,
  seq: u32,
}

impl WebSocketDevice<TcpStream> {
  pub(crate) async fn connect(address: SocketAddr) -> Self {
    let tcp = within_deadline("tcp connect", TcpStream::connect(address)).await.expect("tcp connect");
    Self::upgrade(tcp).await
  }
}

impl<S: AsyncRead + AsyncWrite + Unpin> WebSocketDevice<S> {
  pub(crate) async fn upgrade(stream: S) -> Self {
    let upgrade = client_async("ws://localhost/edge", stream);
    let (socket, _response) = within_deadline("the upgrade", upgrade).await.expect("the gateway upgrades");
    Self { socket, seq: 0 }
  }

  /// Greets the gateway with room for `credit` messages, or for 8 if it grants fewer at first.
  pub(crate) async fn greet(&mut self, credit: u8) {
    let greeting = self.encode(EdgeFrameKind::Handshake, &[0, credit.max(8), 0, credit]);
    self.send(Message::binary(greeting)).await;
    let answer = self.next_frame().await.map(|frame| frame.kind());
    assert_eq!(answer, Some(EdgeFrameKind::HandshakeAck), "the gateway accepts the device");
  }

  pub(crate) async fn send_message(&mut self, target: u32, payload: &[u8]) {
    let bytes = self.encode_message(target, payload);
    self.send(Message::binary(bytes)).await;
  }

  /// Grants the gateway credit for `count` more messages, and waits until it has taken the grant. No
  /// message may be on its way to the device.
  pub(crate) async fn grant(&mut self, count: u8) {
    let grant = [self.encode(EdgeFrameKind::CreditGrant, &[0, count]), self.encode(EdgeFrameKind::Ping, &[])].concat();
    self.send(Message::binary(grant)).await;
    let answer = self.next_frame().await.map(|frame| frame.kind());
    assert_eq!(answer, Some(EdgeFrameKind::Pong), "the gateway goes on");
  }

  pub(crate) fn transport(&self) -> &S {
    self.socket.get_ref()
  }

  /// Returns the bytes of the next frame, which the caller must send.
  pub(crate) fn encode_message(&mut self, target: u32, payload: &[u8]) -> Vec<u8> {
    self.encode(EdgeFrameKind::Data, &[&target.to_be_bytes(), payload].concat())
  }

  fn encode(&mut self, kind: EdgeFrameKind, payload: &[u8]) -> Vec<u8> {
    self.seq += 1;
    let mut bytes = Vec::new();
    let frame = EdgeFrame::new(self.seq, kind, payload.to_vec());
    EdgeWireCodec::new(PROFILE).encode(&frame, &mut bytes).expect("a frame within the limits");
    bytes
  }

  pub(crate) async fn send(&mut self, message: Message) {
    within_deadline("the gateway to read", self.socket.send(message)).await.expect("send");
  }

  /// Returns the next WebSocket message, or `None` once the connection has ended.
  pub(crate) async fn next(&mut self) -> Option<Result<Message, Error>> {
    within_deadline("a message from the gateway", self.socket.next()).await
  }

  /// Returns the frame of the next binary message, which must hold exactly one, or `None` at the end.
  pub(crate) async fn next_frame(&mut self) -> Option<EdgeFrame> {
    match self.next().await {
      | Some(Ok(Message::Binary(bytes))) => {
        let mut decoder = EdgeFrameDecoder::new(PROFILE);
        decoder.push(&bytes);
        let frame = decoder.next_frame().expect("a valid frame").expect("a complete frame");
        assert!(decoder.is_empty(), "one message carries one frame");
        Some(frame)
      },
      | Some(Ok(other)) => panic!("the gateway sends frames only, but sent {other:?}"),
      | Some(Err(_)) | None => None,
    }
  }

  pub(crate) async fn next_data_message(&mut self) -> EdgeMessage {
    loop {
      let frame = self.next_frame().await.expect("the gateway keeps the connection");
      if frame.kind() == EdgeFrameKind::Data {
        let (target, payload) = frame.payload().split_first_chunk::<4>().expect("a target");
        return EdgeMessage::new(EdgeActorId::new(u32::from_be_bytes(*target)), payload.to_vec());
      }
    }
  }

  /// Closes the connection, and waits until the gateway has answered and ended it.
  pub(crate) async fn close(&mut self) {
    self.send(Message::Close(None)).await;
    let mut answered = false;
    while let Some(message) = self.next().await {
      answered |= matches!(message.expect("an orderly end"), Message::Close(_));
    }
    assert!(answered, "the gateway answers the close message");
  }
}
