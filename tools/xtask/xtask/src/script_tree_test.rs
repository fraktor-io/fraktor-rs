// SPDX-License-Identifier: Apache-2.0
use super::frame;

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
