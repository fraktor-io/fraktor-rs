// SPDX-License-Identifier: Apache-2.0

//! Regression tests of #3833: a listener whose `accept` keeps failing neither spins nor keeps quiet.

use std::{
  net::{TcpListener, TcpStream},
  os::fd::OwnedFd,
  time::{Duration, Instant},
};

use crate::{
  accept_faults::{Fault, Tries},
  accept_scene::{AcceptScene, Owner},
};

/// How long the gateway rests after a failure.
const REST: Duration = Duration::from_millis(100);

/// Checks that one try has failed, and that `owner` has said so.
async fn assert_reported_once(scene: &mut AcceptScene, when: &str) {
  let outcome = scene.outcome().await;
  assert_eq!(outcome.tries, Tries { accepted: 0, failed: 1 }, "{when}");
  let [report] = &outcome.reports[..] else {
    panic!("one failure has one report {when}, but got {:?}", outcome.reports);
  };
  assert_eq!(report.number, Some(libc::EMFILE), "the cause is the error of the operating system: {report:?}");
  assert!(report.message.contains(&scene.address.to_string()), "the listener has a name: {report:?}");
  assert!(report.source.contains("accept-failure/user/"), "the source is the owner of the listener: {report:?}");
}

async fn assert_quiet(scene: &mut AcceptScene, when: &str) {
  let outcome = scene.outcome().await;
  assert_eq!(outcome.tries, Tries::default(), "{when}");
  assert!(outcome.reports.is_empty(), "{when}: {:?}", outcome.reports);
}

async fn assert_rests_between_failures(owner: Owner) {
  let mut scene = AcceptScene::start(owner).await;
  scene.set_fault(Some(Fault::Exhausted));
  scene.connect().await;
  assert_reported_once(&mut scene, "at the first try").await;
  for round in 0..3 {
    scene.pass(REST * 9 / 10).await;
    assert_quiet(&mut scene, &format!("before the end of rest {round}")).await;
    scene.pass(REST * 2 / 10).await;
    assert_reported_once(&mut scene, &format!("after rest {round}")).await;
  }

  scene.set_fault(None);
  scene.pass(REST * 11 / 10).await;
  let outcome = scene.outcome().await;
  assert_eq!(outcome.tries, Tries { accepted: 1, failed: 0 }, "the device is not lost");
  assert!(outcome.reports.is_empty(), "nothing has failed: {:?}", outcome.reports);
  scene.greet().await;
  scene.shutdown().await;
}

#[tokio::test]
async fn a_gateway_reports_a_persistent_accept_failure_and_rests() {
  assert_rests_between_failures(Owner::Gateway).await;
}

#[tokio::test]
async fn a_hub_reports_a_persistent_accept_failure_and_rests() {
  assert_rests_between_failures(Owner::Hub).await;
}

async fn assert_costs_no_rest(fault: Fault) {
  let mut scene = AcceptScene::start(Owner::Gateway).await;
  scene.set_fault(Some(fault));
  scene.connect().await;
  let outcome = scene.outcome().await;
  assert_eq!(outcome.tries, Tries { accepted: 1, failed: 1 }, "the next connection is accepted without any time");
  assert!(outcome.reports.is_empty(), "the listener has not failed: {:?}", outcome.reports);
  scene.greet().await;
  scene.shutdown().await;
}

#[tokio::test]
async fn a_connection_that_its_device_gave_up_costs_no_rest() {
  assert_costs_no_rest(Fault::NextAborts).await;
}

#[tokio::test]
async fn a_connection_that_its_device_reset_costs_no_rest() {
  assert_costs_no_rest(Fault::NextResets).await;
}

/// The gateway looks at a connection that has greeted before it goes on to accept.
#[tokio::test]
async fn a_greeting_does_not_cut_a_rest_short() {
  let mut scene = AcceptScene::start(Owner::Gateway).await;
  scene.connect().await;
  assert_eq!(scene.outcome().await.tries, Tries { accepted: 1, failed: 0 });
  scene.set_fault(Some(Fault::Exhausted));
  scene.connect().await;
  assert_reported_once(&mut scene, "at the first try").await;
  scene.pass(REST / 2).await;
  scene.greet().await;
  assert_quiet(&mut scene, "after the greeting").await;
  scene.pass(REST * 4 / 10).await;
  assert_quiet(&mut scene, "the rest is as long as without the greeting").await;
  scene.pass(REST * 2 / 10).await;
  assert_reported_once(&mut scene, "after the rest").await;
  scene.shutdown().await;
}

#[tokio::test]
async fn a_gateway_that_stops_in_a_rest_tries_nothing_more() {
  let mut scene = AcceptScene::start(Owner::Gateway).await;
  scene.set_fault(Some(Fault::Exhausted));
  scene.connect().await;
  assert_reported_once(&mut scene, "at the first try").await;
  scene.stop_owner().await;
  scene.pass(REST * 3).await;
  assert_quiet(&mut scene, "after the end").await;
  scene.shutdown().await;
}

/// The operating system itself refuses here, on the real clock: a connected socket does not listen, so `accept`
/// fails on it for ever. It becomes readable, and thus ready for Tokio, once its peer has gone.
#[tokio::test]
async fn a_socket_that_does_not_listen_is_reported_at_a_bounded_rate() {
  const REPORTS: u32 = 4;
  let peers = TcpListener::bind("127.0.0.1:0").expect("bind");
  let connected = TcpStream::connect(peers.local_addr().expect("address")).expect("connect");
  drop(peers.accept().expect("accept"));
  let mut scene = AcceptScene::start_on(Owner::Gateway, TcpListener::from(OwnedFd::from(connected)));
  let start = Instant::now();
  for _ in 0..REPORTS {
    let report = scene.next_report().await;
    assert_eq!(report.number, Some(libc::EINVAL), "{report:?}");
  }
  // Reports come from tries, and all tries but the first follow a rest.
  let elapsed = start.elapsed();
  let failed = scene.outcome().await.tries.failed;
  assert!(elapsed >= REST * (REPORTS - 1), "{REPORTS} reports came within {elapsed:?}");
  let most = elapsed.as_millis() / REST.as_millis() + 1;
  assert!(failed as u128 <= most, "{failed} tries within {elapsed:?}");
  scene.shutdown().await;
}
