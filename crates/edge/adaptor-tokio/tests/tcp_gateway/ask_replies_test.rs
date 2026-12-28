// SPDX-License-Identifier: Apache-2.0

//! Which ask gets an answer of the device, both at the gateway and at the proxy of a hub.

use fraktor_edge_kernel::message::{EdgeActorId, EdgeMessage};
use fraktor_edge_kernel_domain::{offline::EdgeOfflinePolicy, EdgeProfile};
use fraktor_edge_port::frame::EdgeFrameKind;

use crate::{host::Host, raw_device::RawDevice};

const PROFILE: EdgeProfile = EdgeProfile::constrained();
/// Actor on the device that is asked.
const ASKED: u8 = 7;

fn message(target: u8, content: u8) -> EdgeMessage {
  EdgeMessage::new(EdgeActorId::new(target.into()), vec![content])
}

/// Starts a gateway and a hub, each with a device that has granted `credit`.
async fn connected(name: &str, policy: EdgeOfflinePolicy, credit: u8) -> [(Host, RawDevice); 2] {
  let gateway = Host::start(&format!("{name}-gateway"), policy).await;
  let mut at_gateway = RawDevice::new(gateway.raw_connection().await);
  at_gateway.greet(credit).await;
  let mut hub = Host::start_hub(&format!("{name}-hub"), policy).await;
  let mut at_hub = RawDevice::new(hub.raw_connection().await);
  at_hub.greet(credit).await;
  hub.use_proxy().await;
  [(gateway, at_gateway), (hub, at_hub)]
}

#[tokio::test]
async fn an_evicted_ask_leaves_the_answer_to_the_ask_that_is_sent() {
  for (mut host, mut device) in connected("evicted-ask", EdgeOfflinePolicy::DropOldest, 0).await {
    let _evicted = host.ask(message(ASKED, 1));
    for content in 1..PROFILE.max_offline_queue() {
      host.tell(message(5, content.try_into().expect("a small queue")));
    }
    let kept = host.ask(message(ASKED, 2));
    assert_eq!(host.dead_letter().await, message(ASKED, 1), "the queue was full");

    device.send(EdgeFrameKind::CreditGrant, &[0, 8]).await;
    while device.next_message().await != [0, 0, 0, ASKED, 2] {}
    device.send(EdgeFrameKind::Data, &[0, 0, 0, ASKED, 20]).await;
    assert_eq!(kept.await, message(ASKED, 20));
    host.shutdown().await;
  }
}

#[tokio::test]
async fn an_evicted_tell_leaves_the_asks_alone() {
  for (mut host, mut device) in connected("evicted-tell", EdgeOfflinePolicy::DropOldest, 0).await {
    host.tell(message(ASKED, 1));
    let first = host.ask(message(ASKED, 2));
    for content in 1..PROFILE.max_offline_queue() {
      host.tell(message(5, content.try_into().expect("a small queue")));
    }
    assert_eq!(host.dead_letter().await, message(ASKED, 1), "the queue was full");

    device.send(EdgeFrameKind::CreditGrant, &[0, 8]).await;
    assert_eq!(device.next_message().await, [0, 0, 0, ASKED, 2]);
    device.send(EdgeFrameKind::Data, &[0, 0, 0, ASKED, 20]).await;
    assert_eq!(first.await, message(ASKED, 20));
    host.shutdown().await;
  }
}

#[tokio::test]
async fn every_ask_gets_its_answer_however_many_wait() {
  // One more than the device has credit for and the queue holds.
  let count = u8::try_from(PROFILE.initial_credits() + PROFILE.max_offline_queue() + 1).expect("a small profile");
  for (mut host, mut device) in connected("many-asks", EdgeOfflinePolicy::DropNewest, 8).await {
    let mut asks = Vec::new();
    for number in 0..count {
      asks.push(host.ask(message(ASKED, number)));
      assert_eq!(device.next_message().await, [0, 0, 0, ASKED, number]);
      device.send(EdgeFrameKind::CreditGrant, &[0, 1]).await;
    }
    for number in 0..count {
      device.send(EdgeFrameKind::Data, &[0, 0, 0, ASKED, 100 + number]).await;
      // The gateway has given back the credit of the answer by then.
      device.settle().await;
    }
    for (number, reply) in (0..count).zip(asks) {
      assert_eq!(reply.await, message(ASKED, 100 + number), "ask {number}");
    }
    assert_eq!(host.settle().await, (0, 0), "no answer goes astray");
    host.shutdown().await;
  }
}

#[tokio::test]
async fn a_message_does_not_answer_an_ask_that_still_waits_to_be_sent() {
  for (mut host, mut device) in connected("queued-ask", EdgeOfflinePolicy::DropNewest, 0).await {
    let reply = host.ask(message(ASKED, 1));
    assert_eq!(host.settle().await, (0, 0), "the ask waits for credit");
    device.send(EdgeFrameKind::Data, &[0, 0, 0, ASKED, 10]).await;
    assert_eq!(host.received().await, message(ASKED, 10));

    device.send(EdgeFrameKind::CreditGrant, &[0, 1]).await;
    assert_eq!(device.next_message().await, [0, 0, 0, ASKED, 1]);
    device.send(EdgeFrameKind::Data, &[0, 0, 0, ASKED, 20]).await;
    assert_eq!(reply.await, message(ASKED, 20));
    host.shutdown().await;
  }
}

#[tokio::test]
async fn a_late_answer_does_not_go_to_the_next_ask() {
  for (mut host, mut device) in connected("late-answer", EdgeOfflinePolicy::DropNewest, 8).await {
    host.ask_in_vain(message(ASKED, 1)).await;
    let second = host.ask(message(ASKED, 2));
    assert_eq!(device.next_message().await, [0, 0, 0, ASKED, 1]);
    assert_eq!(device.next_message().await, [0, 0, 0, ASKED, 2]);

    device.send(EdgeFrameKind::Data, &[0, 0, 0, ASKED, 10]).await;
    device.send(EdgeFrameKind::Data, &[0, 0, 0, ASKED, 20]).await;
    assert_eq!(second.await, message(ASKED, 20), "the first answer belongs to the ask that has timed out");
    assert_eq!(host.dead_letter().await, message(ASKED, 10));
    assert_eq!(host.settle().await, (0, 0), "the receiver gets neither answer");
    host.shutdown().await;
  }
}

#[tokio::test]
async fn an_ask_that_times_out_before_it_is_sent_still_gets_its_own_answer() {
  for (mut host, mut device) in connected("late-send", EdgeOfflinePolicy::DropNewest, 0).await {
    host.ask_in_vain(message(ASKED, 1)).await;
    let second = host.ask(message(ASKED, 2));
    device.send(EdgeFrameKind::CreditGrant, &[0, 2]).await;
    assert_eq!(device.next_message().await, [0, 0, 0, ASKED, 1]);
    assert_eq!(device.next_message().await, [0, 0, 0, ASKED, 2]);

    device.send(EdgeFrameKind::Data, &[0, 0, 0, ASKED, 10]).await;
    device.send(EdgeFrameKind::Data, &[0, 0, 0, ASKED, 20]).await;
    assert_eq!(second.await, message(ASKED, 20));
    assert_eq!(host.dead_letter().await, message(ASKED, 10));
    host.shutdown().await;
  }
}

#[tokio::test]
async fn a_new_connection_owes_no_answer_to_an_ask_that_has_timed_out() {
  for (host, mut device) in connected("lost-answer", EdgeOfflinePolicy::DropNewest, 8).await {
    host.ask_in_vain(message(ASKED, 1)).await;
    assert_eq!(device.next_message().await, [0, 0, 0, ASKED, 1]);

    // The device has restarted, so it knows nothing of the first ask.
    let mut device = RawDevice::new(host.raw_connection().await);
    device.greet(8).await;
    let second = host.ask(message(ASKED, 2));
    assert_eq!(device.next_message().await, [0, 0, 0, ASKED, 2]);
    device.send(EdgeFrameKind::Data, &[0, 0, 0, ASKED, 20]).await;
    assert_eq!(second.await, message(ASKED, 20));
    host.shutdown().await;
  }
}

#[tokio::test]
async fn an_ask_that_outlives_its_connection_can_be_answered_over_the_next_one() {
  for (host, mut device) in connected("flap", EdgeOfflinePolicy::DropNewest, 8).await {
    let reply = host.ask(message(ASKED, 1));
    assert_eq!(device.next_message().await, [0, 0, 0, ASKED, 1]);

    let mut device = RawDevice::new(host.raw_connection().await);
    device.greet(8).await;
    device.send(EdgeFrameKind::Data, &[0, 0, 0, ASKED, 10]).await;
    assert_eq!(reply.await, message(ASKED, 10));
    host.shutdown().await;
  }
}
