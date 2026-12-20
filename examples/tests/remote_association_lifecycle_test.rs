// SPDX-License-Identifier: Apache-2.0

//! Integration tests for Artery TCP association lifecycle, remote death-watch, quarantine
//! enforcement, reincarnation, and coordinated transport shutdown.

use std::{cell::Cell, rc::Rc, time::Duration};

use fraktor_actor_kernel::kernel::actor::address::AddressFromUriString;
use fraktor_remote_kernel::kernel::{
  failure_detector::{
    phi_accrual_failure_detector::{PhiAccrualFailureDetector, PhiAccrualSettings},
    FailureDetectorRegistry,
  },
  quarantine::association::{QuarantineAssociation, QuarantineSendOutcome},
  remote_watcher::{DeathWatchEvent, RemoteActorRefId, RemoteDeathWatch, WatcherEffect},
  shutdown::ArteryTransportShutdown,
};
use fraktor_remote_port::RemoteClockPort;

const CONTROL_STREAM_ID: u8 = 1;

#[derive(Clone)]
struct DeterministicClock(Rc<Cell<u64>>);

impl DeterministicClock {
  fn new() -> Self {
    Self(Rc::new(Cell::new(1_000_000)))
  }

  fn advance_ms(&self, ms: u64) {
    self.0.set(self.0.get() + ms * 1_000_000);
  }
}

impl RemoteClockPort for DeterministicClock {
  fn now_nanos(&self) -> u64 {
    self.0.get()
  }
}

#[test]
fn death_watch_quarantines_unreachable_peer_and_notifies_local_watcher() {
  let clock = DeterministicClock::new();
  let settings = PhiAccrualSettings::default()
    .with_threshold(8.0)
    .and_then(|s| s.with_min_std_deviation(Duration::from_millis(100)))
    .expect("valid settings")
    .with_acceptable_heartbeat_pause(Duration::from_secs(3));
  type Detector = PhiAccrualFailureDetector<DeterministicClock>;
  type Factory = Box<dyn FnMut() -> Detector>;
  let factory_clock = clock.clone();
  let registry = FailureDetectorRegistry::new(Box::new(move || {
    Detector::new(settings, factory_clock.clone()).expect("valid detector")
  }) as Factory);
  let mut dw = RemoteDeathWatch::new(registry);

  let alpha = AddressFromUriString::apply("pekko://alpha@127.0.0.1:2551");
  let beta = AddressFromUriString::apply("pekko://beta@127.0.0.1:2552");
  let watcher = RemoteActorRefId::new(alpha, "/user/observer", 1);
  let watchee = RemoteActorRefId::new(beta.clone(), "/user/worker", 11);

  dw.watch(watchee.clone(), watcher.clone());
  assert!(dw.heartbeat_tick().contains(&WatcherEffect::SendHeartbeat { address: beta.clone() }));
  assert_eq!(dw.receive_heartbeat_rsp(&beta, 202), vec![WatcherEffect::ReWatch { watchee: watchee.clone() }]);
  clock.advance_ms(1_000);
  assert!(dw.receive_heartbeat_rsp(&beta, 202).is_empty());
  assert!(dw.reap_unreachable().is_empty(), "heartbeating peer must remain reachable");

  clock.advance_ms(15_000);
  assert_eq!(
    dw.reap_unreachable(),
    vec![
      DeathWatchEvent::DetectedUnreachable { address: beta.clone() },
      DeathWatchEvent::Quarantine { address: beta, uid: 202 },
      DeathWatchEvent::Terminated { watcher, watchee, existence_confirmed: false, address_terminated: true },
    ]
  );
}

#[test]
fn quarantine_association_and_coordinated_shutdown_converge_cleanly() {
  let mut assoc = QuarantineAssociation::default();
  assert!(assoc.handshake(202));
  assert_eq!(assoc.offer_ordinary(), QuarantineSendOutcome::OrdinarySent(202));
  assert!(assoc.request_quarantine(202, false));
  assert_eq!(assoc.begin_notice(), Some((202, false)));
  assert!(assoc.finish_notice());
  assert!(assoc.stop_idle_lanes());
  assert_eq!(format!("{:?}", assoc.streams()), "Idle");
  assert!(assoc.is_quarantined(202));

  let mut shutdown = ArteryTransportShutdown::new();
  assert!(shutdown.register_inbound_stream(CONTROL_STREAM_ID));
  assert!(shutdown.register_association_stream(202, 0));
  assert!(shutdown.shutdown());
  assert!(!shutdown.shutdown(), "second shutdown call must be idempotent");
  shutdown.on_flush_finished(true);
  shutdown.on_association_stream_completed(202, 0);
  shutdown.on_stream_completed(CONTROL_STREAM_ID);
  shutdown.on_transport_shutdown_finished();
  assert_eq!(shutdown.transport_shutdown_count(), 1);
}
