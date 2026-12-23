// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;

// Links the execution host that the actor kernel needs.
use fraktor_actor as _;
use fraktor_actor_kernel::kernel::actor::actor_ref::ActorRef;
use fraktor_edge_domain::{offline::EdgeOfflinePolicy, EdgeProfile};
use fraktor_edge_kernel::{
  message::{EdgeActorId, EdgeMessage, EdgeTellOutcome},
  EdgeGatewayProxy, EdgeGatewaySession,
};
use fraktor_edge_port::{
  frame::{EdgeFrame, EdgeFrameKind},
  EdgeLinkError, EdgeLinkPort,
};
use tokio::sync::{mpsc::channel, oneshot};

use super::{
  super::{probe_test::Probe, LinkEvent},
  LinkWaker, OutboundQueue, TokioEdgeLink,
};

#[test]
fn control_frames_that_wait_leave_room_for_every_message_with_credit() {
  let profile = EdgeProfile::constrained();
  let (outbound, _unread) = OutboundQueue::new(profile);
  let (_inbound, received) = channel(1);
  let waker = Arc::new(LinkWaker::new(ActorRef::ignore().downgrade()));
  let mut link = TokioEdgeLink::new(Arc::new(outbound), received, oneshot::channel().0, waker);
  let mut proxy = EdgeGatewayProxy::new(profile, EdgeOfflinePolicy::DropNewest);

  proxy.on_inbound(&EdgeFrame::new(1, EdgeFrameKind::Handshake, vec![0, 8, 0, 8]), &mut link).expect("accept");
  let mut ping = |seq: u16| {
    let frame = EdgeFrame::new(seq.into(), EdgeFrameKind::Ping, Vec::new());
    proxy.on_inbound(&frame, &mut link)
  };
  for seq in 2..=profile.max_outbound_queue() {
    assert_eq!(ping(seq), Ok(()), "answer to frame {seq}");
  }
  assert_eq!(ping(profile.max_outbound_queue() + 1), Err(EdgeLinkError::Backpressure));

  let message = EdgeMessage::new(EdgeActorId::new(1), vec![1]);
  for number in 0..profile.initial_credits() {
    assert_eq!(proxy.tell(&message, &mut link), Ok(EdgeTellOutcome::Sent), "message {number}");
  }
  assert_eq!(proxy.tell(&message, &mut link), Ok(EdgeTellOutcome::Queued), "the credit is spent");
}

#[tokio::test]
async fn a_turn_that_leaves_the_end_of_the_connection_unread_asks_for_another() {
  const FRAMES: usize = 2;
  let mut probe = Probe::start("full-turn");
  let (outbound, _unread) = OutboundQueue::new(EdgeProfile::constrained());
  let (inbound, received) = channel(FRAMES);
  let mut link = TokioEdgeLink::new(Arc::new(outbound), received, oneshot::channel().0, Arc::new(probe.waker()));
  let frame = EdgeFrame::new(1, EdgeFrameKind::Ping, Vec::new());
  for _ in 0..FRAMES {
    inbound.send(frame.clone()).await.expect("room for the frame");
  }
  drop(inbound);

  link.start_turn();
  for _ in 0..FRAMES {
    assert_eq!(link.try_recv_frame(), Ok(Some(frame.clone())));
  }
  assert_eq!(link.try_recv_frame(), Ok(None), "the turn is over");
  assert!(matches!(probe.events_so_far().await[..], [LinkEvent::Ready]));

  link.start_turn();
  assert_eq!(link.try_recv_frame(), Err(EdgeLinkError::Closed));
  probe.stop().await;
}

#[test]
fn a_new_link_gets_every_message_out_of_the_old_one_although_the_turn_is_over() {
  const FRAMES: usize = 3;
  let profile = EdgeProfile::constrained();
  let waker = Arc::new(LinkWaker::new(ActorRef::ignore().downgrade()));
  let greeted = || {
    let (outbound, unread) = OutboundQueue::new(profile);
    let (inbound, received) = channel(FRAMES);
    let mut link = TokioEdgeLink::new(Arc::new(outbound), received, oneshot::channel().0, Arc::clone(&waker));
    link.start_turn();
    inbound.try_send(EdgeFrame::new(1, EdgeFrameKind::Handshake, vec![0, 8, 0, 8])).expect("room");
    (inbound, link, unread)
  };
  let mut session = EdgeGatewaySession::new(profile, EdgeOfflinePolicy::DropNewest);
  let (inbound, link, _unread) = greeted();
  assert_eq!(session.open(link), []);
  let arrive = |seq| {
    let message = EdgeFrame::new(seq, EdgeFrameKind::Data, vec![0, 0, 0, 1, 7]);
    inbound.try_send(message).expect("room for the frame");
  };
  (2..5).for_each(arrive);
  assert_eq!(session.exchange().len(), FRAMES - 1, "the handshake was the first frame of the turn");
  (5..7).for_each(arrive);

  let (_inbound, link, _unread) = greeted();
  assert_eq!(session.open(link).len(), FRAMES);
}
