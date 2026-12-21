// SPDX-License-Identifier: Apache-2.0
// The root package runs this test, so the Workflow replays step of CI covers the domain (#1718).
use wasm_report_domain::{check_reports, same_bytes, same_generations, GenerationCounts, RuntimeReport, Verdict};

fn passing_report() -> RuntimeReport {
  RuntimeReport {
    artifact_sha256: b"e618a4b29752ee8f4908fe61c33ae87c717003bfbee435c71e9c43a42e49e6ec".to_vec(),
    ok:              true,
    open_timers:     0,
    pending_pumps:   0,
    generations:     vec![
      GenerationCounts { generation: 1, pongs: 5, ticks: 1 },
      GenerationCounts { generation: 2, pongs: 0, ticks: 0 },
      GenerationCounts { generation: 3, pongs: 5, ticks: 1 },
    ],
  }
}

#[test]
fn matching_reports_pass() {
  let node = passing_report();
  let browser = passing_report();
  assert_eq!(check_reports(&node, &browser), Verdict::Pass);
}

#[test]
fn not_ok_fails() {
  let mut node = passing_report();
  let browser = passing_report();
  node.ok = false;
  assert_eq!(check_reports(&node, &browser), Verdict::NodeNotOk);

  let node = passing_report();
  let mut browser = passing_report();
  browser.ok = false;
  assert_eq!(check_reports(&node, &browser), Verdict::BrowserNotOk);
}

#[test]
fn digest_mismatch_and_empty_digest_fail() {
  let node = passing_report();
  let mut browser = passing_report();
  browser.artifact_sha256 = b"0000000000000000000000000000000000000000000000000000000000000000".to_vec();
  assert_eq!(check_reports(&node, &browser), Verdict::ArtifactDigestMismatch);

  let mut empty_node = passing_report();
  empty_node.artifact_sha256.clear();
  let mut empty_browser = passing_report();
  empty_browser.artifact_sha256.clear();
  assert_eq!(check_reports(&empty_node, &empty_browser), Verdict::EmptyArtifactDigest);
}

#[test]
fn open_timers_and_pending_pumps_fail() {
  let mut node = passing_report();
  let browser = passing_report();
  node.open_timers = 1;
  assert_eq!(check_reports(&node, &browser), Verdict::OpenTimersRemaining);

  let node = passing_report();
  let mut browser = passing_report();
  browser.pending_pumps = 2;
  assert_eq!(check_reports(&node, &browser), Verdict::PendingPumpsRemaining);
}

#[test]
fn generation_counts_mismatch_and_empty_generations_fail() {
  let node = passing_report();
  let mut browser = passing_report();
  browser.generations[0].pongs = 4;
  assert_eq!(check_reports(&node, &browser), Verdict::GenerationCountsMismatch);

  let mut browser = passing_report();
  browser.generations[2].ticks = 0;
  assert_eq!(check_reports(&node, &browser), Verdict::GenerationCountsMismatch);

  let mut browser = passing_report();
  browser.generations.pop();
  assert_eq!(check_reports(&node, &browser), Verdict::GenerationCountsMismatch);

  let mut empty_node = passing_report();
  empty_node.generations.clear();
  let mut empty_browser = passing_report();
  empty_browser.generations.clear();
  assert_eq!(check_reports(&empty_node, &empty_browser), Verdict::EmptyGenerations);
}

#[test]
fn helpers_match_slice_equality() {
  assert!(same_bytes(b"abc", b"abc"));
  assert!(!same_bytes(b"abc", b"abd"));
  assert!(!same_bytes(b"abc", b"ab"));

  let g1 = [GenerationCounts { generation: 1, pongs: 5, ticks: 1 }];
  let g2 = [GenerationCounts { generation: 1, pongs: 5, ticks: 1 }];
  let g3 = [GenerationCounts { generation: 1, pongs: 5, ticks: 2 }];
  assert!(same_generations(&g1, &g2));
  assert!(!same_generations(&g1, &g3));
}
