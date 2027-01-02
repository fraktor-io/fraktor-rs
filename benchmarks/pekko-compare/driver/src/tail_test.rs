// SPDX-License-Identifier: Apache-2.0

use super::*;

const NAMES: [&str; 2] = ["tail_steady", "tail_alloc_heavy"];
const REQUESTS: usize = 500;

fn record(load: Load, answer: Answer) -> Recording {
  let service = Service::start(load, answer);
  let (recording, _) = service.run(REQUESTS, Duration::from_micros(20));
  service.shutdown();
  recording
}

#[test]
fn every_request_is_answered_once_in_every_run() {
  for name in NAMES {
    let load = Load::named(name).expect("a load");
    let service = Service::start(load, answer);
    for _ in 0..3 {
      let latencies = service.run(REQUESTS, Duration::from_micros(20)).0.check(load, name).expect("a full recording");
      assert_eq!(latencies.len(), REQUESTS);
    }
    service.shutdown();
  }
}

#[test]
fn a_lost_request_is_reported() {
  let load = Load::named("tail_steady").expect("a load");
  let recording = record(load, |request| if request.index == 123 { None } else { answer(request) });
  assert_eq!(recording.check(load, "tail_steady"), Err("tail_steady: 499 responses instead of 500".into()));
}

#[test]
fn a_response_that_the_handler_did_not_compute_is_reported() {
  let load = Load::named("tail_alloc_heavy").expect("a load");
  let copied = record(load, |request| Some(Arc::clone(&request.payload)));
  let expected = load.checksum(REQUESTS);
  let missing = (REQUESTS * load.words) as u64;
  let reason = format!("tail_alloc_heavy: checksum {} instead of {expected}", expected - missing);
  assert_eq!(copied.check(load, "tail_alloc_heavy"), Err(reason));
}

#[test]
fn a_request_that_another_one_replaced_is_reported() {
  let load = Load::named("tail_steady").expect("a load");
  let recording = Recording { latencies: vec![5, MISSING, 7], count: 3, checksum: 3 };
  assert_eq!(recording.check(load, "tail_steady"), Err("tail_steady: no response to request 1".into()));
}

#[test]
fn a_pause_delays_every_request_that_was_due_in_it() {
  let pause = Duration::from_millis(50);
  let load = Load::named("tail_steady").expect("a load");
  let recording = record(load, |request| {
    if request.index == 0 {
      std::thread::sleep(Duration::from_millis(50));
    }
    answer(request)
  });
  let latencies = recording.check(load, "tail_steady").expect("a full recording");
  // The last request is due after 10 ms, and waits for the rest of the pause.
  let due = Duration::from_micros(20) * REQUESTS as u32;
  assert!(latencies.iter().all(|latency| *latency >= (pause - due).as_nanos() as u64), "{latencies:?}");
}

#[test]
fn every_request_has_a_payload_of_its_own() {
  let load = Load::named("tail_alloc_heavy").expect("a load");
  let (first, second) = (load.payload(7), load.payload(7));
  assert_eq!((first.len(), first[0], first[511]), (512, 7, 518));
  assert!(!Arc::ptr_eq(&first, &second));
  let request = Request { index: 7, due: Instant::now(), payload: first };
  let response = answer(&request).expect("a response");
  assert_eq!((response.len(), response[0]), (512, 8));
  assert!(!Arc::ptr_eq(&request.payload, &response));
}

#[test]
fn the_checksum_is_the_sum_of_all_responses() {
  for load in [Load { words: 0, retained: 0 }, Load { words: 3, retained: 1 }] {
    let sum: u64 =
      (0..5).map(|index| index as u64 + load.payload(index).iter().map(|word| word + 1).sum::<u64>()).sum();
    assert_eq!(load.checksum(5), sum);
  }
}

#[test]
fn the_histogram_keeps_eight_bits_of_every_latency() {
  assert_eq!(histogram(&[1_001, 255, 0, 256, 257, 255]), [(0, 1), (255, 2), (256, 2), (1_000, 1)]);
  let latency = (1 << 30) - 1;
  let [(shown, 1)] = histogram(&[latency])[..] else { panic!("one latency") };
  assert!(shown <= latency && (latency - shown) as f64 / (latency as f64) < 0.008);
}
