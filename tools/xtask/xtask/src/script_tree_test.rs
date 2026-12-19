// SPDX-License-Identifier: Apache-2.0
use std::{io::Error, process::Stdio};

use super::{frame, git, read_batch};

const OBJECT: &str = "1111111111111111111111111111111111111111";

#[test]
fn a_missing_blob_preserves_the_next_frame() {
  let response = format!("{OBJECT} missing\n{OBJECT} blob 3\nabc\n");
  let mut input = response.as_bytes();
  assert_eq!(frame(&mut input, OBJECT, "blob").unwrap(), None);
  assert_eq!(frame(&mut input, OBJECT, "blob").unwrap(), Some(Vec::new()));
  assert!(input.is_empty());
}

#[test]
fn a_partial_blob_is_an_error() {
  for body in ["ab", "abc"] {
    let response = format!("{OBJECT} blob 3\n{body}");
    let error = frame(&mut response.as_bytes(), OBJECT, "blob").unwrap_err();
    assert_eq!(error.to_string(), format!("truncated blob {OBJECT}"));
  }
}

#[test]
fn missing_pipes_report_the_error_and_reap_git() {
  for (stdin, stdout, pipe) in [(Stdio::null(), Stdio::piped(), "stdin"), (Stdio::piped(), Stdio::null(), "stdout")] {
    let mut child = git().args(["cat-file", "--batch"]).stdin(stdin).stdout(stdout).spawn().unwrap();
    let error = read_batch::<()>(&mut child, |_| panic!("missing {pipe} must prevent the read")).unwrap_err();
    assert_eq!(error.to_string(), format!("git cat-file {pipe} unavailable"));
    assert!(child.try_wait().unwrap().is_some(), "git cat-file still running after missing {pipe}");
  }
}

#[test]
fn a_read_error_still_reaps_git() {
  let mut child = git().args(["cat-file", "--batch"]).stdin(Stdio::piped()).stdout(Stdio::piped()).spawn().unwrap();
  let error = read_batch(&mut child, |_| Err::<(), _>(Error::other("batch read failed"))).unwrap_err();
  assert_eq!(error.to_string(), "batch read failed");
  assert!(child.try_wait().unwrap().is_some(), "git cat-file still running after read error");
}
