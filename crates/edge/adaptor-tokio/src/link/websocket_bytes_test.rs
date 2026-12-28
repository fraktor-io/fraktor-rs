// SPDX-License-Identifier: Apache-2.0

use std::io::ErrorKind;

use fraktor_edge_kernel_domain::EdgeProfile;
use futures_util::{SinkExt, StreamExt};
use tokio::{
  io::{AsyncReadExt, AsyncWriteExt},
  net::{TcpListener, TcpStream},
};
use tokio_tungstenite::{client_async, tungstenite::Message, WebSocketStream};

use super::{super::transport_stream::TransportStream, WebSocketBytes, FRAME_OVERHEAD, MIN_MESSAGE_LIMIT};

const PROFILE: EdgeProfile = EdgeProfile::constrained();

async fn connected() -> (WebSocketStream<TcpStream>, WebSocketBytes) {
  let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
  let device = TcpStream::connect(listener.local_addr().expect("address")).await.expect("connect");
  let (gateway, _) = listener.accept().await.expect("accept");
  let (device, gateway) = tokio::join!(
    client_async("ws://localhost/", device),
    WebSocketBytes::accept(TransportStream::Plain(gateway), PROFILE)
  );
  (device.expect("the upgrade of the device").0, gateway.expect("the upgrade of the gateway"))
}

#[tokio::test]
async fn a_message_longer_than_the_buffer_is_read_in_parts_and_an_empty_one_is_skipped() {
  let (mut device, mut gateway) = connected().await;
  device.send(Message::binary(Vec::new())).await.expect("send");
  device.send(Message::binary(b"abcde".to_vec())).await.expect("send");
  device.send(Message::binary(b"f".to_vec())).await.expect("send");
  let mut parts = Vec::new();
  for _ in 0..4 {
    let mut buffer = [0; 2];
    let count = gateway.read(&mut buffer).await.expect("read");
    parts.push(buffer[..count].to_vec());
  }
  assert_eq!(parts, [&b"ab"[..], b"cd", b"e", b"f"]);
}

#[tokio::test]
async fn a_close_message_ends_both_directions_and_is_answered() {
  let (mut device, mut gateway) = connected().await;
  device.send(Message::Close(None)).await.expect("send");
  assert_eq!(gateway.read(&mut [0; 2]).await.expect("an orderly end"), 0);
  let refused = gateway.write_all(b"late").await.map_err(|error| error.kind());
  assert_eq!(refused, Err(ErrorKind::ConnectionAborted));
  gateway.shutdown().await.expect("shutdown");
  assert!(matches!(device.next().await, Some(Ok(Message::Close(_)))));
  assert!(device.next().await.is_none());
}

#[tokio::test]
async fn an_end_without_a_close_message_is_an_error() {
  let (device, mut gateway) = connected().await;
  drop(device);
  let end = gateway.read(&mut [0; 2]).await.map_err(|error| error.kind());
  assert_eq!(end, Err(ErrorKind::ConnectionReset));
}

#[tokio::test]
async fn a_message_above_the_limit_is_refused_before_it_arrives() {
  let limit = MIN_MESSAGE_LIMIT.max(usize::from(PROFILE.max_frame_bytes()) + FRAME_OVERHEAD);
  for (length, expected) in [(limit, Ok(1)), (limit + 1, Err(ErrorKind::InvalidData))] {
    let (mut device, mut gateway) = connected().await;
    device.send(Message::binary(vec![7; length])).await.expect("send");
    assert_eq!(gateway.read(&mut [0; 1]).await.map_err(|error| error.kind()), expected, "{length} bytes");
  }
}
