// SPDX-License-Identifier: Apache-2.0
use super::*;

fn judge(path: &str, name: &str, pinned: &[PinnedName]) -> Judged {
  judged(judge_crate(path.as_bytes(), Some(name.as_bytes()), pinned, &[]))
}

#[test]
fn the_expected_name_in_a_report_is_accepted() {
  let pinned = [PinnedName { path: b"crates/actor-testkit/bundle".to_vec(), name: b"fraktor-testkit".to_vec() }];
  for (path, expected) in [
    ("crates/actor-testkit/bundle", "fraktor-testkit"),
    ("crates/distributed-data/bundle", "fraktor-distributed-data"),
    ("crates/actor/adaptor-tokio", "fraktor-actor-adaptor-tokio"),
  ] {
    let refused = judge(path, "other", &pinned);
    assert_eq!(refused, Judged { code: Some("package-name-mismatch"), expected: Some(expected.into()) });
    assert_eq!(judge(path, expected, &pinned), Judged { code: None, expected: None });
  }
}

#[test]
fn a_request_with_an_unknown_field_is_refused() {
  let error = serde_json::from_str::<Request>(r#"{"crates":[],"present":[],"pinned":[],"frozen":[],"allowed":[]}"#)
    .err()
    .expect("the script and the command must agree on the fields");
  assert!(error.to_string().contains("unknown field `allowed`"), "{error}");
}
