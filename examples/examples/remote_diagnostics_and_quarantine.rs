// SPDX-License-Identifier: Apache-2.0

//! Observing remoting lifecycle, failure-detector, flight-recorder, and quarantine diagnostics.
//!
//! No Pekko upstream equivalent (fraktor extension).
//!
//! Teaches:
//! - Driving `PhiAccrualFailureDetector` and `RemoteDeathWatch` deterministically with `FakeClock`
//! - Observing `DetectedUnreachable`, `Quarantine`, and `Terminated` events when a peer stops heartbeating
//! - Contrasting hard quarantine vs. harmless quarantine in `QuarantineAssociation` and `InboundQuarantineCheck`
//! - Recording lifecycle and quarantine diagnostics in `RecordingFlightRecorder` and `RollingEventLog`
//!
//! Run:
//! `cargo run -p fraktor-examples --example remote_diagnostics_and_quarantine`

use std::{
  io::{self, Write},
  time::Duration,
};

use fraktor_actor_kernel_domain::actor::Address;
use fraktor_examples::run_example;
use fraktor_remote_adaptor_std::RecordingFlightRecorder;
use fraktor_remote_kernel::kernel::{
  event_log::RollingEventLog,
  failure_detector::{
    phi_accrual_failure_detector::{PhiAccrualFailureDetector, PhiAccrualSettings},
    FailureDetector, FailureDetectorRegistry,
  },
  quarantine::{
    association::{QuarantineAssociation, QuarantineSendOutcome},
    inbound_quarantine_check::{InboundPacket, InboundPacketKind},
  },
  remote_watcher::{DeathWatchEvent, RemoteActorRefId, RemoteDeathWatch},
};
use fraktor_remote_kernel_domain::framing::StreamId;
use fraktor_remote_port::RemoteFlightRecorderPort;
use fraktor_remote_testkit::FakeClock;

const PEER_UID: u64 = 9002;
const HARMLESS_UID: u64 = 9003;

fn record_event_log(log: &mut RollingEventLog, writer_id: u8, sequence: u8) -> io::Result<()> {
  let (_, slot) = log.advance_header();
  if !log.try_mark_dirty(slot) {
    return Err(io::Error::other("rolling event log slot was already dirty"));
  }
  log.write_byte(slot + 1, writer_id);
  log.write_byte(slot + 2, sequence);
  log.write_byte(slot + 3, sequence);
  log.commit(slot);
  Ok(())
}

fn format_address(address: &Address) -> String {
  match (address.host(), address.port()) {
    | (Some(host), Some(port)) => format!("{}://{}@{host}:{port}", address.protocol(), address.system()),
    | _ => format!("{}://{}", address.protocol(), address.system()),
  }
}

fn describe_death_watch_event(event: &DeathWatchEvent) -> String {
  match event {
    | DeathWatchEvent::DetectedUnreachable { address } => {
      format!("DetectedUnreachable({})", format_address(address))
    },
    | DeathWatchEvent::Quarantine { address, uid } => {
      format!("Quarantine({}, uid={uid})", format_address(address))
    },
    | DeathWatchEvent::QuarantineIgnoredUnknownUid { address } => {
      format!("QuarantineIgnoredUnknownUid({})", format_address(address))
    },
    | DeathWatchEvent::Terminated { watcher, watchee, existence_confirmed, address_terminated } => {
      format!(
        "Terminated(watcher={}, watchee={}, existence_confirmed={}, address_terminated={})",
        watcher.path(),
        watchee.path(),
        existence_confirmed,
        address_terminated
      )
    },
    | DeathWatchEvent::ActorIdentity { correlation_id, actor_ref } => {
      format!("ActorIdentity(id={correlation_id}, found={})", actor_ref.is_some())
    },
  }
}

fn run(out: &mut dyn Write) -> io::Result<()> {
  let clock = FakeClock::new(0);
  let recorder = RecordingFlightRecorder::new();
  let mut event_log = RollingEventLog::new(8);

  let local_addr = Address::with_host_port("pekko", "cluster", "127.0.0.1", 2551);
  let peer_addr = Address::with_host_port("pekko", "cluster", "127.0.0.1", 2552);
  let peer_label = format_address(&peer_addr);

  recorder.transport_lifecycle("started", "127.0.0.1:2551");
  recorder.handshake(&peer_label, None);
  recorder.handshake(&peer_label, Some(PEER_UID));
  record_event_log(&mut event_log, 0, 1)?;

  let settings = PhiAccrualSettings::default_settings()
    .with_threshold(8.0)
    .map_err(|err| io::Error::other(format!("invalid phi threshold: {err:?}")))?;
  let mut probe_fd = PhiAccrualFailureDetector::new(settings, clock.clone())
    .map_err(|err| io::Error::other(format!("invalid probe failure detector: {err:?}")))?;
  let clock_for_fd = clock.clone();
  let registry = FailureDetectorRegistry::new(move || {
    PhiAccrualFailureDetector::new(settings, clock_for_fd.clone()).expect("valid settings")
  });
  let mut death_watch = RemoteDeathWatch::new(registry);

  let watcher = RemoteActorRefId::new(local_addr, "/user/supervisor", 1);
  let watchee = RemoteActorRefId::new(peer_addr.clone(), "/user/worker", PEER_UID);
  let _watch_effects = death_watch.watch(watchee, watcher);
  let _triggered = death_watch.trigger_first_heartbeat(&peer_addr);

  // Feed 3 regular heartbeats 1s apart; peer stays available.
  for step in 1..=3_u8 {
    clock.advance(Duration::from_secs(1));
    probe_fd.heartbeat();
    let _rsp_effects = death_watch.receive_heartbeat_rsp(&peer_addr, PEER_UID);
    if step == 3 {
      writeln!(
        out,
        "heartbeat_healthy: t={}ms available={} watched_nodes={}",
        clock.now_nanos() / 1_000_000,
        probe_fd.is_available(),
        death_watch.watcher().stats().watching_nodes()
      )?;
    }
  }

  // Stop heartbeats and advance clock by 15s so phi crosses threshold.
  clock.advance(Duration::from_secs(15));
  let reap_events = death_watch.reap_unreachable();
  writeln!(
    out,
    "after_silence: t={}ms available={} watched_nodes={} reap_events={}",
    clock.now_nanos() / 1_000_000,
    probe_fd.is_available(),
    death_watch.watcher().stats().watching_nodes(),
    reap_events.len()
  )?;
  for event in &reap_events {
    writeln!(out, "death_watch_event: {}", describe_death_watch_event(event))?;
    if let DeathWatchEvent::Quarantine { uid, .. } = event {
      recorder.transport_error(&peer_label, "heartbeat-timeout");
      recorder.quarantine(&peer_label, *uid);
      record_event_log(&mut event_log, 0, 2)?;
    }
  }

  // Apply hard quarantine on QuarantineAssociation and verify outbound gating + inbound reply.
  let mut assoc = QuarantineAssociation::default();
  let _handshaked = assoc.handshake(PEER_UID);
  let before_quarantine = assoc.offer_ordinary();
  let _quarantined = assoc.request_quarantine(PEER_UID, false);
  let notice = assoc.begin_notice();
  let after_quarantine = assoc.offer_ordinary();
  let _finished = assoc.finish_notice();
  let _parked =
    assoc.defer_inbound(InboundPacket::new(PEER_UID, StreamId::Ordinary, InboundPacketKind::Payload, false));
  let hard_decision =
    assoc.check_inbound().ok_or_else(|| io::Error::other("missing hard quarantine inbound decision"))?;
  writeln!(
    out,
    "hard_quarantine: before={:?} after={:?} notice={:?} inbound_delivered={} inbound_replied={}",
    before_quarantine,
    after_quarantine,
    notice,
    hard_decision.delivered(),
    hard_decision.replied()
  )?;

  // Contrast with harmless quarantine (graceful shutdown): dropped without Quarantined reply by default.
  let mut harmless_assoc = QuarantineAssociation::default();
  let _harmless_hs = harmless_assoc.handshake(HARMLESS_UID);
  let _harmless_q = harmless_assoc.request_quarantine(HARMLESS_UID, true);
  let _harmless_notice = harmless_assoc.begin_notice();
  let _harmless_done = harmless_assoc.finish_notice();
  let _harmless_parked = harmless_assoc.defer_inbound(InboundPacket::new(
    HARMLESS_UID,
    StreamId::Ordinary,
    InboundPacketKind::Payload,
    false,
  ));
  let harmless_decision =
    harmless_assoc.check_inbound().ok_or_else(|| io::Error::other("missing harmless quarantine inbound decision"))?;
  writeln!(
    out,
    "harmless_quarantine: quarantined={} harmless={} send={:?} inbound_delivered={} inbound_replied={}",
    harmless_assoc.is_quarantined(HARMLESS_UID),
    harmless_assoc.quarantined_but_harmless(HARMLESS_UID),
    harmless_assoc.offer_ordinary(),
    harmless_decision.delivered(),
    harmless_decision.replied()
  )?;

  let _send_outcome_check = QuarantineSendOutcome::Dropped;
  writeln!(
    out,
    "event_log: no_partial_writes={} committed={} valid_records={}",
    event_log.check_no_partial_writes(),
    event_log.all_records_committed(),
    event_log.check_committed_records(&[2])
  )?;
  for event in recorder.events() {
    writeln!(out, "flight_recorder: {event}")?;
  }
  Ok(())
}

fn main() -> io::Result<()> {
  run_example(run)
}
