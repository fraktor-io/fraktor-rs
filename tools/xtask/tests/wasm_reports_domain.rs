// SPDX-License-Identifier: Apache-2.0
// The root package runs this test, so the Workflow replays step of CI covers the domain (#1718).
use wasm_reports_domain::{same_counts, verdict, Generation, Pair, Report, Verdict};

fn report(bits: u8) -> Report {
  Report {
    complete:      bits & 1 == 1,
    ok:            bits & 2 == 2,
    timers_closed: bits & 4 == 4,
    pumps_drained: bits & 8 == 8,
  }
}

fn pair(bits: u16) -> Pair {
  Pair {
    node:          report((bits & 15) as u8),
    browser_run:   bits & 1024 == 1024,
    browser:       report(((bits >> 4) & 15) as u8),
    same_artifact: bits & 256 == 256,
    same_counts:   bits & 512 == 512,
  }
}

#[test]
fn agrees_only_when_every_fact_holds() {
  for bits in 0..2048 {
    let p = pair(bits);
    let clean = |r: Report| r.complete && r.ok && r.timers_closed && r.pumps_drained;
    let all = p.browser_run && clean(p.node) && clean(p.browser) && p.same_artifact && p.same_counts;
    assert_eq!(verdict(p) == Verdict::Agree, all, "{p:?}");
  }
}

#[test]
fn names_the_first_missing_fact() {
  let clean = Report { complete: true, ok: true, timers_closed: true, pumps_drained: true };
  let base =
    Pair { node: clean, browser_run: true, browser: clean, same_artifact: true, same_counts: true };
  let cases = [
    (Pair { browser: Report { complete: false, ok: false, ..clean }, ..base }, Verdict::Incomplete),
    (Pair { node: Report { ok: false, ..clean }, same_artifact: false, ..base }, Verdict::Failed),
    (Pair { same_artifact: false, same_counts: false, ..base }, Verdict::DigestMismatch),
    (Pair { node: Report { timers_closed: false, pumps_drained: false, ..clean }, ..base }, Verdict::OpenTimers),
    (Pair { browser: Report { pumps_drained: false, ..clean }, ..base }, Verdict::PendingPumps),
    (Pair { same_counts: false, ..base }, Verdict::CountMismatch),
    (base, Verdict::Agree),
    (Pair { browser_run: false, ..base }, Verdict::BrowserNotRun),
    (Pair { browser_run: false, node: Report { ok: false, ..clean }, ..base }, Verdict::Failed),
  ];
  for (p, expected) in cases {
    assert_eq!(verdict(p), expected, "{p:?}");
  }
}

/// Without Chrome the Node report alone decides: it names what Node lacks first, and never agrees,
/// whatever the unread browser facts say.
#[test]
fn without_chrome_node_alone_decides() {
  for bits in 0..1024 {
    let p = Pair { browser_run: false, ..pair(bits) };
    let n = p.node;
    let clean = n.complete && n.ok && n.timers_closed && n.pumps_drained;
    assert_ne!(verdict(p), Verdict::Agree, "{p:?}");
    assert_eq!(verdict(p) == Verdict::BrowserNotRun, clean, "{p:?}");
  }
}

#[test]
fn compares_every_generation_in_order() {
  let one = Generation { pongs: 5, ticks: 1 };
  let two = Generation { pongs: 0, ticks: 0 };
  assert!(same_counts(&[one, two], &[one, two]));
  assert!(!same_counts(&[one, two], &[two, one]));
  assert!(!same_counts(&[one, two], &[one]));
  assert!(!same_counts(&[one], &[Generation { pongs: 5, ticks: 2 }]));
}
