// SPDX-License-Identifier: Apache-2.0
use super::{frame, parse, profile::Profile, Options};

fn parsed(args: &[&str]) -> Result<Options, String> {
  parse(&args.iter().map(|arg| (*arg).to_owned()).collect::<Vec<_>>())
}

fn shown(frames: &[&str], limit: usize) -> Vec<String> {
  frame::shown(&frames.iter().map(|frame| (*frame).to_owned()).collect::<Vec<_>>(), limit)
}

#[test]
fn reads_the_command_line() {
  let options = Options { top: 5, frames: 6, out_dir: "out".into(), inputs: vec!["a.json".into(), "b".into()] };
  assert_eq!(parsed(&["out", "a.json", "b"]), Ok(options));
  let options = Options { top: 1, frames: 2, out_dir: "out".into(), inputs: vec!["a.json".into()] };
  assert_eq!(parsed(&["--top", "1", "out", "--frames", "2", "a.json"]), Ok(options));
  for (args, reason) in [
    (&["out"][..], "usage: xtask dhat-report"),
    (&["--top", "0", "out", "a.json"], "--top needs a positive number"),
    (&["out", "a.json", "--frames"], "--frames needs a positive number"),
    (&["--fast", "out", "a.json"], "unknown option \"--fast\""),
  ] {
    assert!(parsed(args).unwrap_err().contains(reason), "{args:?}");
  }
}

#[test]
fn starts_a_stack_below_the_allocator() {
  let with_lines = [
    "0x1: alloc (dhat-0.3.3/src/lib.rs:1176:9)",
    "0x2: __rust_alloc (src/bin/dhat_compare.rs:42:15)",
    "0x2: new<core::option::Option<u8>> (alloc/src/boxed.rs:302:19)",
    "0x2: tell<dhat_compare::protocol::Work> (actor/actor_ref/actor_ref_impl.rs:503:23)",
    "0x3: collect (iter/traits/iterator.rs:2086:9)",
    "0x4: main (src/main.rs:1:1)",
  ];
  assert_eq!(shown(&with_lines, 2), [
    "`tell (actor/actor_ref/actor_ref_impl.rs:503:23)`",
    "`collect (iter/traits/iterator.rs:2086:9)`"
  ]);
  let without_lines = [
    "0x1: <dhat::Alloc as core::alloc::global::GlobalAlloc>::alloc (???:0:0)",
    "0x2: <alloc::raw_vec::RawVecInner>::finish_grow (???:0:0)",
    "0x3: <kernel::Queue<u8>>::push (???:0:0)",
    "0x4: kernel::run::<u8> (???:0:0)",
  ];
  assert_eq!(shown(&without_lines, 9), ["`<kernel::Queue<u8>>::push`", "`kernel::run`"]);
}

#[test]
fn shows_a_stack_that_has_only_allocator_frames() {
  assert_eq!(shown(&["0x1: std::rt::init (???:0:0)"], 9), ["`std::rt::init`"]);
  assert!(shown(&[], 9).is_empty());
}

#[test]
fn keeps_a_frame_inside_its_table_cell() {
  assert_eq!(shown(&["0x1: <A|B`>::f (???:0:0)"], 1), ["`<A\\|B'>::f`"]);
  let [cell] = shown(&[&format!("0x1: <{}>", "é".repeat(200))], 1).try_into().unwrap();
  assert_eq!(cell, format!("`<{}…`", "é".repeat(159)));
}

#[test]
fn names_what_is_wrong_with_a_profile() {
  let point = r#"{"tb":1,"tbk":1,"mb":1,"mbk":1,"gb":1,"gbk":1,"eb":0,"ebk":0,"fs":[1]}"#;
  let text = |version: u64, mode: &str, pps: &str| {
    format!(r#"{{"dhatFileVersion":{version},"mode":"{mode}","pps":[{pps}],"ftbl":["[root]"]}}"#)
  };
  for (text, reason) in [
    ("{\"dhatFileVersion\":2,".to_owned(), "not a dhat heap profile: EOF"),
    ("{}".to_owned(), "missing field `dhatFileVersion`"),
    (text(3, "rust-heap", ""), "version 3 in mode \"rust-heap\"; expected version 2"),
    (text(2, "rust-ad-hoc", ""), "in mode \"rust-ad-hoc\""),
    (text(2, "rust-heap", point), "frame 1 is not in ftbl"),
    (text(2, "rust-heap", &point.replace("\"eb\":0", "\"eb\":-1")), "invalid value: integer `-1`"),
    (text(2, "rust-heap", &point.replace("\"eb\":0,", "")), "missing field `eb`"),
  ] {
    let error = Profile::parse("x", &text).unwrap_err();
    assert!(error.contains(reason), "{error}");
  }
}
