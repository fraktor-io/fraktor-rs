// SPDX-License-Identifier: Apache-2.0
use serde_json::{json, Value};

use super::{parse, validate};

const GROUP: &str = "pr-a-signal-${{ github.event.pull_request.number }}-${{ github.run_id }}";

fn guarded(on: &str, cancel: &str) -> String {
  format!("on: {on}\nconcurrency:\n  group: {GROUP}\n  cancel-in-progress: {cancel}\n")
}

#[test]
fn accepts_named_signal_with_isolated_group_and_no_cancel() {
  for cancel in ["false", "False", "FALSE", "!custom false"] {
    assert!(validate("pr-a-signal", guarded("pull_request", cancel).as_bytes()).is_ok(), "{cancel}");
  }
}

#[test]
fn rejects_named_signal_unless_cancel_is_the_boolean_false() {
  for cancel in ["true", "'false'", "no", "off", "0", "~", "[false]"] {
    assert!(validate("pr-a-signal", guarded("pull_request", cancel).as_bytes()).is_err(), "{cancel}");
  }
  assert!(validate("pr-a-signal", b"on: pull_request\nconcurrency:\n  cancel-in-progress: false\n").is_err());
  assert!(validate("pr-a-signal", format!("on: push\nconcurrency: {GROUP}\n").as_bytes()).is_err());
}

#[test]
fn reads_review_events_from_scalar_sequence_and_mapping_triggers() {
  for on in [
    "pull_request_review",
    "'pull_request_review_comment'",
    "[push, pull_request_review]",
    "{push: {}, pull_request_review_comment: null}",
    "[!custom pull_request_review]",
  ] {
    let unguarded = format!("on: {on}\n");
    assert!(validate("ci", unguarded.as_bytes()).is_err(), "{on}");
    assert!(validate("ci", guarded(on, "false").replace("pr-a-signal", "ci").as_bytes()).is_ok(), "{on}");
  }
}

#[test]
fn ignores_non_review_triggers_and_merge_keys() {
  for on in ["push", "1", "true", "[[pull_request_review]]", "{<<: {pull_request_review: {}}}"] {
    assert!(validate("ci", format!("on: {on}\n").as_bytes()).is_ok(), "{on}");
  }
}

#[test]
fn resolves_aliases() {
  assert!(validate("ci", b"event: &e pull_request_review\non: *e\n").is_err());
}

#[test]
fn treats_empty_and_non_mapping_documents_as_untriggered() {
  for yaml in ["", "---\n", "~\n", "42\n", "- pull_request_review\n"] {
    assert!(validate("ci", yaml.as_bytes()).is_ok(), "{yaml:?}");
    assert!(validate("pr-a-signal", yaml.as_bytes()).is_err(), "{yaml:?}");
  }
}

#[test]
fn rejects_unparsable_documents() {
  for yaml in [
    &b"on: ["[..],
    b"on: x\n---\non: y\n",
    b"on: push\non: pull_request\n",
    b"on: *missing\n",
    b"on: !!int push\n",
    b"on: \xff\n",
  ] {
    assert!(validate("ci", yaml).is_err(), "{:?}", String::from_utf8_lossy(yaml));
  }
}

#[test]
fn parses_yaml_1_2_scalars_into_json_values() {
  let doc: Value = parse(b"a: no\nb: 014\nc: .inf\nd: {<<: {e: 1}}\nf: True\n").unwrap();
  assert_eq!(doc, json!({"a": "no", "b": "014", "c": null, "d": {"<<": {"e": 1}}, "f": true}));
}
