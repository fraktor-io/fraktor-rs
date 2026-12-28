// SPDX-License-Identifier: Apache-2.0

//! Edge side that sends any frame, whether the protocol allows it or not.

use std::{io::ErrorKind, iter};

use fraktor_edge_kernel::wire::{EdgeFrameDecoder, EdgeWireCodec};
use fraktor_edge_kernel_domain::EdgeProfile;
use fraktor_edge_port::{
  frame::{EdgeFrame, EdgeFrameKind},
  EdgeCodecPort,
};
use tokio::{
  io::{AsyncReadExt, AsyncWriteExt},
  net::TcpStream,
};

use crate::test_time::within_deadline;

const PROFILE: EdgeProfile = EdgeProfile::constrained();
/// Number of the first frame of a connection.
const FIRST: u32 = 1;
/// Payload that a `Pong` brings back. No other frame of the gateway has it.
const MARKER: [u8; 3] = *b"end";

pub(crate) struct RawDevice {
  stream: TcpStream,
  decoder: EdgeFrameDecoder,
  seq: u32,
}

impl RawDevice {
  pub(crate) fn new(stream: TcpStream) -> Self {
    Self { stream, decoder: EdgeFrameDecoder::new(PROFILE), seq: 0 }
  }

  /// Sends the next frame.
  pub(crate) async fn send(&mut self, kind: EdgeFrameKind, payload: &[u8]) {
    self.seq += 1;
    self.write(self.seq, kind, payload).await;
  }

  /// Sends a message under the number of the first frame.
  pub(crate) async fn repeat_a_number(&mut self, payload: &[u8]) {
    self.write(FIRST, EdgeFrameKind::Data, payload).await;
  }

  /// Announces a message above the size limit.
  pub(crate) async fn send_oversized(&mut self) {
    self.write_bytes(&[4, 0, 0, 0, 0, 0xff, 0xff]).await;
  }

  /// Greets the gateway, grants it `credit`, and waits for its acknowledgement.
  pub(crate) async fn greet(&mut self, credit: u8) {
    self.send(EdgeFrameKind::Handshake, &[0, 8, 0, credit]).await;
    let answer = self.next().await.map(|frame| frame.kind());
    assert_eq!(answer, Some(EdgeFrameKind::HandshakeAck), "the gateway accepts the device");
  }

  /// Waits for the answer to a greeting, and tells whether the gateway accepts the device.
  pub(crate) async fn is_acknowledged(&mut self) -> bool {
    self.next().await.is_some_and(|frame| frame.kind() == EdgeFrameKind::HandshakeAck)
  }

  /// Greets the gateway without credit, sends `messages`, and ends the sending side, all at once.
  pub(crate) async fn greet_and_leave(&mut self, messages: &[[u8; 5]]) {
    let greeting = EdgeFrame::new(FIRST, EdgeFrameKind::Handshake, vec![0, 8, 0, 0]);
    let messages = messages.iter().map(|payload| (EdgeFrameKind::Data, payload.to_vec()));
    let frames = (FIRST + 1..).zip(messages).map(|(seq, (kind, payload))| EdgeFrame::new(seq, kind, payload));
    let mut bytes = Vec::new();
    for frame in iter::once(greeting).chain(frames) {
      EdgeWireCodec::new(PROFILE).encode(&frame, &mut bytes).expect("a frame within the limits");
    }
    self.write_bytes(&bytes).await;
    self.leave().await;
  }

  /// Waits until the gateway has handled all earlier frames, and returns what it sent before.
  pub(crate) async fn settle(&mut self) -> Vec<EdgeFrame> {
    self.send(EdgeFrameKind::Ping, &MARKER).await;
    let mut before = Vec::new();
    loop {
      let frame = self.next().await.expect("the gateway keeps the connection");
      if frame.payload() == MARKER {
        return before;
      }
      before.push(frame);
    }
  }

  /// Waits for the next message, and returns its payload with the target in front.
  pub(crate) async fn next_message(&mut self) -> Vec<u8> {
    loop {
      let frame = self.next().await.expect("the gateway keeps the connection");
      if frame.kind() == EdgeFrameKind::Data {
        return frame.payload().to_vec();
      }
    }
  }

  /// Returns the frames that arrive until the gateway closes the connection.
  pub(crate) async fn read_to_end(&mut self) -> Vec<EdgeFrame> {
    let mut frames = Vec::new();
    while let Some(frame) = self.next().await {
      frames.push(frame);
    }
    frames
  }

  /// Waits until the gateway aborts the connection.
  pub(crate) async fn expect_reset(&mut self) {
    let end = within_deadline("the end of the connection", self.stream.read(&mut [0])).await;
    assert_eq!(end.map_err(|error| error.kind()), Err(ErrorKind::ConnectionReset));
  }

  /// Ends the connection from this side. Frames may still arrive.
  pub(crate) async fn leave(&mut self) {
    self.stream.shutdown().await.expect("close the sending side");
  }

  async fn next(&mut self) -> Option<EdgeFrame> {
    loop {
      if let Some(frame) = self.decoder.next_frame().expect("the gateway sends valid frames") {
        return Some(frame);
      }
      let mut bytes = [0; 1024];
      match within_deadline("bytes from the gateway", self.stream.read(&mut bytes)).await {
        | Ok(0) => return None,
        | Ok(count) => self.decoder.push(&bytes[..count]),
        // The gateway closed the connection before it had read everything.
        | Err(error) if error.kind() == ErrorKind::ConnectionReset => return None,
        | Err(error) => panic!("the connection failed: {error}"),
      }
    }
  }

  async fn write(&mut self, seq: u32, kind: EdgeFrameKind, payload: &[u8]) {
    let mut bytes = Vec::new();
    let frame = EdgeFrame::new(seq, kind, payload.to_vec());
    EdgeWireCodec::new(PROFILE).encode(&frame, &mut bytes).expect("a frame within the limits");
    self.write_bytes(&bytes).await;
  }

  async fn write_bytes(&mut self, bytes: &[u8]) {
    within_deadline("the gateway to read", self.stream.write_all(bytes)).await.expect("write");
  }
}
