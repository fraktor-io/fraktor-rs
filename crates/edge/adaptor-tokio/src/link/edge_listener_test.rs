// SPDX-License-Identifier: Apache-2.0

use std::{
  future::{poll_fn, Future},
  net::{SocketAddr, TcpListener as StdListener},
  pin::pin,
  task::Poll,
};

use tokio::net::{TcpListener, TcpStream};

use super::EdgeListener;

async fn listen() -> (EdgeListener, SocketAddr) {
  let socket = TcpListener::bind("127.0.0.1:0").await.expect("bind");
  let address = socket.local_addr().expect("address");
  (EdgeListener::new(socket), address)
}

/// Polls `future` once.
async fn first_turn<F: Future>(future: F) -> Poll<F::Output> {
  let mut future = pin!(future);
  poll_fn(|context| Poll::Ready(future.as_mut().poll(context))).await
}

#[tokio::test]
async fn closing_frees_the_address_while_a_task_still_holds_a_lease() {
  let (listener, address) = listen().await;
  let lease = listener.lend().expect("an open listener");
  assert!(first_turn(lease.accept()).await.is_pending());
  assert!(StdListener::bind(address).is_err(), "the lease keeps the listener open");

  listener.close();
  assert!(StdListener::bind(address).is_ok());
  assert!(matches!(first_turn(lease.accept()).await, Poll::Ready(None)));
  assert!(listener.lend().is_none(), "a closed listener stays closed");
}

/// The socket wakes only the task that has tried last, so the earlier one must not try again.
#[tokio::test]
async fn a_new_lease_ends_the_earlier_one() {
  let (listener, address) = listen().await;
  let earlier = listener.lend().expect("an open listener");
  assert!(first_turn(earlier.accept()).await.is_pending());

  let current = listener.lend().expect("an open listener");
  let mut accepting = pin!(current.accept());
  assert!(first_turn(accepting.as_mut()).await.is_pending());
  assert!(matches!(first_turn(earlier.accept()).await, Poll::Ready(None)));

  let device = TcpStream::connect(address).await.expect("connect");
  let accepted = accepting.await.expect("the lease goes on").expect("a connection");
  assert_eq!(accepted.peer_addr().ok(), device.local_addr().ok());
}
