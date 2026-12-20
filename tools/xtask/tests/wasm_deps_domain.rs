// SPDX-License-Identifier: Apache-2.0
// The root package runs this test, so the Workflow replays step of CI covers the domain (#1718).
use wasm_deps_domain::{first, for_target, listed, outcome, rlib, same, Outcome};

#[test]
fn rlib_is_a_suffix() {
  assert!(rlib(b".rlib"));
  assert!(rlib(b"/a/libspin-aa.rlib"));
  assert!(!rlib(b"rlib"));
  assert!(!rlib(b""));
  assert!(!rlib(b"/a/libspin-aa.rmeta"));
  assert!(!rlib(b"/a/libspin-aa.rlib.d"));
  assert!(!rlib(b"/a/libspin-aa.rlibx"));
}

#[test]
fn target_is_a_whole_component() {
  let t = b"wasm32-unknown-unknown";
  assert!(for_target(b"/wasm32-unknown-unknown/", t));
  assert!(for_target(b"/r/target/wasm32-unknown-unknown/debug/x.rlib", t));
  assert!(!for_target(b"/r/target/debug/x.rlib", t));
  assert!(!for_target(b"/r/target/wasm32-unknown-unknown-extra/debug/x.rlib", t));
  assert!(!for_target(b"/r/target/xwasm32-unknown-unknown/debug/x.rlib", t));
  assert!(!for_target(b"wasm32-unknown-unknown/x.rlib", t));
  assert!(!for_target(b"/r/wasm32-unknown-unknown", t));
  assert!(!for_target(b"/", t));
  assert!(!for_target(b"", t));
  assert!(for_target(b"//", b""));
}

#[test]
fn only_artifact_rlibs_for_the_target_are_listed() {
  let t = b"wasm32-unknown-unknown";
  let path = b"/r/target/wasm32-unknown-unknown/debug/build/spin/out/libspin.rlib";
  assert!(listed(true, path, t));
  assert!(!listed(false, path, t));
  assert!(!listed(true, b"/r/target/debug/build/syn/out/libsyn.rlib", t));
  assert!(!listed(true, b"/r/target/wasm32-unknown-unknown/debug/build/spin/out/libspin.rmeta", t));
}

#[test]
fn only_the_first_of_a_directory_is_printed() {
  assert!(same(b"abc", b"abc"));
  assert!(!same(b"abc", b"abd"));
  assert!(!same(b"abc", b"ab"));
  let dirs = vec![b"b".to_vec(), b"a".to_vec(), b"b".to_vec(), b"a".to_vec(), b"c".to_vec()];
  let printed: Vec<usize> = (0..dirs.len()).filter(|&i| first(&dirs, i)).collect();
  assert_eq!(printed, [0, 1, 4]);
}

#[test]
fn the_listing_passes_only_when_it_prints_something() {
  assert_eq!(outcome(true), Outcome::Listed);
  assert_eq!(outcome(false), Outcome::NoRlib);
}
