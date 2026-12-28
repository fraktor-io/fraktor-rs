// SPDX-License-Identifier: Apache-2.0

//! Tests of the errors that end a connection of `EdgeGatewaySession`.

use fraktor_edge_kernel::{
  message::{EdgeActorId, EdgeMessage, EdgeTellOutcome},
  EdgeGatewaySession,
};
use fraktor_edge_kernel_domain::{offline::EdgeOfflinePolicy, session::EdgeSessionState, EdgeProfile};
use fraktor_edge_port::{
  frame::{EdgeFrame, EdgeFrameKind},
  EdgeLinkError, EdgeLinkPort,
};

/// Link that delivers a handshake and then reports `failure` once. It answers frames with `refusal`.
struct FailingLink {
  refusal: Option<EdgeLinkError>,
  handshake: Option<EdgeFrame>,
  failure: Option<EdgeLinkError>,
}

impl EdgeLinkPort for FailingLink {
  fn send_frame(&mut self, _frame: &EdgeFrame) -> Result<(), EdgeLinkError> {
    self.refusal.map_or(Ok(()), Err)
  }

  fn try_recv_frame(&mut self) -> Result<Option<EdgeFrame>, EdgeLinkError> {
    match self.handshake.take() {
      | Some(handshake) => Ok(Some(handshake)),
      | None => self.failure.take().map_or(Ok(None), Err),
    }
  }

  fn close(&mut self) {}
}

#[test]
fn only_errors_that_cost_more_than_a_frame_end_the_connection() {
  for (failure, connected) in [
    (EdgeLinkError::Backpressure, true),
    (EdgeLinkError::DuplicateFrame, true),
    (EdgeLinkError::Closed, false),
    (EdgeLinkError::FrameTooLarge, false),
    (EdgeLinkError::MalformedFrame, false),
    (EdgeLinkError::IoFailure, false),
  ] {
    let mut session = EdgeGatewaySession::new(EdgeProfile::constrained(), EdgeOfflinePolicy::DropNewest);
    let handshake = Some(EdgeFrame::new(1, EdgeFrameKind::Handshake, vec![0, 8, 0, 8]));
    assert_eq!(session.open(FailingLink { refusal: None, handshake, failure: Some(failure) }), []);
    assert_eq!(session.exchange(), [], "{failure:?}");
    assert_eq!(session.is_connected(), connected, "{failure:?}");
    let state = if connected { EdgeSessionState::Active } else { EdgeSessionState::Reconnecting };
    assert_eq!(session.state(), state, "{failure:?}");
  }
}

#[test]
fn a_message_waits_when_its_link_fails() {
  for refusal in [EdgeLinkError::Closed, EdgeLinkError::IoFailure] {
    let mut session = EdgeGatewaySession::new(EdgeProfile::constrained(), EdgeOfflinePolicy::DropNewest);
    let handshake = Some(EdgeFrame::new(1, EdgeFrameKind::Handshake, vec![0, 8, 0, 8]));
    assert_eq!(session.open(FailingLink { refusal: None, handshake, failure: None }), []);
    assert_eq!(session.exchange(), []);
    session.link_mut().expect("the session is connected").refusal = Some(refusal);

    let message = EdgeMessage::new(EdgeActorId::new(1), vec![7]);
    assert_eq!(session.tell(&message), Ok(EdgeTellOutcome::Queued), "{refusal:?}");
    assert!(!session.is_connected(), "{refusal:?}");
    assert_eq!(session.stop(), [message], "{refusal:?}");
  }
}

#[test]
fn only_a_valid_handshake_takes_the_place_of_the_current_link() {
  let link = |first| FailingLink { refusal: None, handshake: first, failure: None };
  let frame = |kind, payload: &[u8]| Some(EdgeFrame::new(1, kind, payload.to_vec()));
  for (first, state) in [
    (None, EdgeSessionState::Disconnected),
    (frame(EdgeFrameKind::Data, &[0, 0, 0, 1, 7]), EdgeSessionState::Disconnected),
    (frame(EdgeFrameKind::Handshake, &[0, 8]), EdgeSessionState::Disconnected),
    (frame(EdgeFrameKind::Handshake, &[0, 8, 0, 8]), EdgeSessionState::Active),
  ] {
    let mut session = EdgeGatewaySession::new(EdgeProfile::constrained(), EdgeOfflinePolicy::DropNewest);
    assert_eq!(session.open(link(first.clone())), [], "{first:?}");
    assert_eq!(session.state(), state, "{first:?}");

    assert_eq!(session.open(link(frame(EdgeFrameKind::Handshake, &[0, 8, 0, 3]))), []);
    assert_eq!(session.open(link(first.clone())), [], "{first:?}");
    let credits = if state == EdgeSessionState::Active { 8 } else { 3 };
    assert_eq!(session.credits().available(), credits, "{first:?}");
    assert!(session.is_connected(), "{first:?}");
  }
}

#[test]
fn a_message_waits_while_no_device_is_connected() {
  let mut session = EdgeGatewaySession::<FailingLink>::new(EdgeProfile::constrained(), EdgeOfflinePolicy::DropNewest);
  let message = EdgeMessage::new(EdgeActorId::new(1), vec![7]);
  assert_eq!(session.tell(&message), Ok(EdgeTellOutcome::Queued));
  assert_eq!(session.exchange(), []);
  assert!(session.link_mut().is_none());
  assert_eq!(session.stop(), [message]);
}
