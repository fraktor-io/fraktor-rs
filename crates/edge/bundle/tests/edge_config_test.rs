// SPDX-License-Identifier: Apache-2.0

//! Tests of the `EdgeConfig` entry point.

use fraktor_edge::EdgeConfig;
use fraktor_edge_domain::{offline::EdgeOfflinePolicy, EdgeProfile};

#[test]
fn each_configuration_selects_its_profile_and_keeps_queued_messages() {
  for (config, profile) in
    [(EdgeConfig::constrained(), EdgeProfile::constrained()), (EdgeConfig::standard(), EdgeProfile::standard())]
  {
    assert_eq!(config.profile(), profile);
    assert_eq!(config.offline_policy(), EdgeOfflinePolicy::DropNewest);
    let sensor = config.with_offline_policy(EdgeOfflinePolicy::DropOldest);
    assert_eq!((sensor.profile(), sensor.offline_policy()), (profile, EdgeOfflinePolicy::DropOldest));
  }
}

#[cfg(all(feature = "client", feature = "gateway"))]
mod session {
  use std::collections::VecDeque;

  use fraktor_edge::EdgeConfig;
  use fraktor_edge_domain::{offline::EdgeOfflinePolicy, session::EdgeSessionState};
  use fraktor_edge_kernel::message::{EdgeActorId, EdgeMessage, EdgeTellOutcome};
  use fraktor_edge_port::{frame::EdgeFrame, EdgeClockPort, EdgeLinkError, EdgeLinkPort, EdgeTimerPort};

  /// Frames sent in one direction of a link.
  #[derive(Default)]
  struct Wire(VecDeque<EdgeFrame>);

  impl EdgeLinkPort for Wire {
    fn send_frame(&mut self, frame: &EdgeFrame) -> Result<(), EdgeLinkError> {
      self.0.push_back(frame.clone());
      Ok(())
    }

    fn try_recv_frame(&mut self) -> Result<Option<EdgeFrame>, EdgeLinkError> {
      Ok(self.0.pop_front())
    }

    fn close(&mut self) {
      self.0.clear();
    }
  }

  struct StoppedTime;

  impl EdgeClockPort for StoppedTime {
    fn now_millis(&self) -> u64 {
      0
    }
  }

  impl EdgeTimerPort for StoppedTime {
    fn arm(&mut self, _deadline_millis: u64) {}
  }

  #[test]
  fn both_entry_points_apply_each_configuration_and_talk_to_each_other() {
    let message = |number: u16| EdgeMessage::new(EdgeActorId::new(3), number.to_be_bytes().to_vec());
    for (base, other) in
      [(EdgeConfig::constrained(), EdgeConfig::standard()), (EdgeConfig::standard(), EdgeConfig::constrained())]
    {
      let capacity = base.profile().max_offline_queue();
      for (policy, outcome, oldest) in [
        (EdgeOfflinePolicy::DropNewest, EdgeTellOutcome::Dropped, 0),
        (EdgeOfflinePolicy::DropOldest, EdgeTellOutcome::QueuedAfterEviction(message(0)), 1),
      ] {
        let config = base.with_offline_policy(policy);
        let (mut client, mut proxy) = (config.client_bridge(), config.gateway_proxy());
        let (mut up, mut down) = (Wire::default(), Wire::default());
        for number in 0..capacity {
          assert_eq!(client.tell(&message(number), &mut up), Ok(EdgeTellOutcome::Queued));
          assert_eq!(proxy.tell(&message(number), &mut down), Ok(EdgeTellOutcome::Queued));
        }
        assert_eq!(client.tell(&message(capacity), &mut up), Ok(outcome.clone()));
        assert_eq!(proxy.tell(&message(capacity), &mut down), Ok(outcome));
        assert_eq!(proxy.drain_queued()[0], message(oldest));

        let mut peer = other.gateway_proxy();
        client.connect(&StoppedTime, &mut StoppedTime).expect("connect");
        client.on_link_opened(&mut up).expect("send the handshake");
        let handshake = up.0.pop_front().expect("a handshake frame");
        peer.on_inbound(&handshake, &mut down).expect("accept");
        let ack = down.0.pop_front().expect("an acknowledgement");
        client.on_inbound(&ack, &mut up).expect("open");
        assert_eq!((client.state(), peer.state()), (EdgeSessionState::Active, EdgeSessionState::Active));

        while let Some(frame) = up.0.pop_front() {
          peer.on_inbound(&frame, &mut down).expect("deliver");
        }
        assert_eq!(peer.drain_delivered(), (oldest..oldest + 8).map(message).collect::<Vec<_>>());
      }
    }
  }
}
