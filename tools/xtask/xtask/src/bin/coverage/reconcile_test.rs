// SPDX-License-Identifier: Apache-2.0
use super::*;
use std::{cell::Cell, env, panic, process};

const RAW: &str = "SF:a.rs\nFN:3,outer\nFN:3,inner\nFNF:2\nDA:3,9\nDA:5,0\nLF:3\nLH:1\nend_of_record\n";
const SUMMARY: &str = "SF:a.rs\nLF:3\nLH:1\nend_of_record\n";
const VIEW: &str = "  2| |comment\n  3|1|lock()\n  5|0|unused()\n";
const FUNCTIONS: &str = "outer:\n3|1|lock()\n5|0|unused()\ninner:\n3|0|lock()\n";

#[test]
fn overlapping_function_lines_count_once_and_keep_zero_hits() {
  let output = reconcile(RAW, SUMMARY, |_| Ok((VIEW.into(), FUNCTIONS.into()))).expect("valid coverage");
  assert_eq!(output, RAW.replace("LF:3", "LF:2"));
}

#[test]
fn propagates_view_read_errors() {
  let error = reconcile(RAW, SUMMARY, |_| Err(io::ErrorKind::NotFound.into())).expect_err("missing view");
  assert_eq!(error.kind(), io::ErrorKind::NotFound);
}

#[test]
fn different_sources_are_independent_of_record_order() {
  let raw = format!("{RAW}{}", RAW.replace("a.rs", "b.rs"));
  let summary = format!("{}{SUMMARY}", SUMMARY.replace("a.rs", "b.rs"));
  assert_eq!(
    reconcile(&raw, &summary, |_| Ok((VIEW.into(), FUNCTIONS.into()))).expect("valid coverage"),
    raw.replace("LF:3", "LF:2")
  );
}

#[test]
fn rejects_corrupt_or_incomplete_records() {
  for bad in [
    RAW.replace("LF:3", "LF:2"),
    RAW.replace("LH:1", "LH:2"),
    RAW.replace("LH:1\n", ""),
    RAW.replace("LF:3", "LF:3\nLF:3"),
    RAW.replace("DA:5,0", "DA:3,9"),
    RAW.replace("DA:5,0\n", ""),
    RAW.replace("DA:5,0", "DA:5,2"),
    RAW.replace("DA:5,0", "DA:5,-2"),
    RAW.replace("DA:3,9", "DA:4,9"),
    RAW.replace("end_of_record", ""),
    format!("{RAW}{RAW}"),
  ] {
    assert!(
      panic::catch_unwind(|| reconcile(&bad, SUMMARY, |_| Ok((VIEW.into(), FUNCTIONS.into())))).is_err(),
      "{bad}"
    );
  }
}

#[test]
fn rejects_each_corruption_of_a_record_that_needs_no_correction() {
  let plain = "SF:a.rs\nFN:2,run\nFNF:1\nDA:2,3\nDA:4,0\nLF:2\nLH:1\nend_of_record\n";
  let check = |raw: &str| {
    reconcile(raw, "SF:a.rs\nLF:2\nLH:1\nend_of_record\n", |_| {
      Ok(("  2|1|run()\n  4|0|unused()\n".into(), "run:\n2|3|run()\n4|0|unused()\n".into()))
    })
  };
  assert_eq!(check(plain).expect("valid coverage"), plain);
  for bad in [
    plain.replace("LF:2", "LF:3"),
    plain.replace("LH:1", "LH:2"),
    plain.replace("DA:4,0", "DA:2,4"),
    plain.replace("DA:4,0", "DA:4,-2"),
    plain.replace("end_of_record\n", "end_of_r"),
    plain.repeat(2),
  ] {
    assert!(panic::catch_unwind(|| check(&bad)).is_err(), "{bad}");
  }
}

#[test]
fn rejects_incomplete_or_duplicate_reference_data() {
  for summary in [
    format!("{SUMMARY}{SUMMARY}"),
    SUMMARY.replace("a.rs", "b.rs"),
    format!("{SUMMARY}{}", SUMMARY.replace("a.rs", "b.rs")),
  ] {
    assert!(panic::catch_unwind(|| reconcile(RAW, &summary, |_| Ok((VIEW.into(), FUNCTIONS.into())))).is_err());
  }
  for view in [VIEW.replace("5|0", "5|1"), VIEW.replace("5|0", "5| "), format!("{VIEW}  3|1|duplicate\n")] {
    assert!(panic::catch_unwind(|| reconcile(RAW, SUMMARY, |_| Ok((view.clone(), FUNCTIONS.into())))).is_err());
  }
}

#[test]
#[should_panic(expected = "declared and physical line presence disagree")]
fn rejects_missing_da_and_empty_view() {
  verify(SUMMARY, "", "", (3, 1));
}

#[test]
fn requires_exact_evidence_for_both_totals() {
  for (lf, lh) in [(4, 1), (3, 2), (2, 1), (1, 1), (3, 0)] {
    let raw = RAW.replace("LF:3", &format!("LF:{lf}")).replace("LH:1", &format!("LH:{lh}"));
    assert!(panic::catch_unwind(|| verify(&raw, VIEW, FUNCTIONS, (lf, lh))).is_err());
  }
}

#[test]
fn instantiations_with_different_hits_preserve_the_physical_union() {
  let raw = RAW.replace("FNF:2", "FNF:1").replace("DA:5,0", "DA:5,1").replace("LF:3", "LF:2");
  let functions = "one:\n3|1|a\n5|0|b\ntwo:\n3|0|a\n5|1|b\n";
  assert_eq!(verify(&raw, "3|1|a\n5|1|b\n  | one:\n  | two:\n", functions, (2, 1)), (2, 2));
}

#[test]
fn rejects_views_missing_from_both_lcov_files() {
  let root = env::temp_dir().join(format!("coverage-inventory-{}", process::id()));
  fs::create_dir(&root).unwrap();
  for dir in ["views", "functions"] {
    let coverage = root.join(dir).join("text/coverage");
    fs::create_dir_all(&coverage).unwrap();
    fs::write(coverage.join("a.rs.txt"), VIEW).unwrap();
  }
  let summary = SUMMARY.replace("a.rs", "/a.rs");
  let raw = RAW.replace("a.rs", "/a.rs");
  for dir in ["views", "functions"] {
    let extra = root.join(dir).join("text/coverage/b.rs.txt");
    fs::write(&extra, VIEW).unwrap();
    let error = panic::catch_unwind(|| run(&raw, &summary, &root, &root)).unwrap_err();
    let message = error.downcast_ref::<&str>().copied().unwrap_or_default();
    assert!(message.contains("inventory differs from LCOV"));
    fs::remove_file(extra).unwrap();
  }
  fs::remove_dir_all(root).unwrap();
}
#[test]
fn rejects_matching_declarations_without_function_evidence() {
  for (lf, lh) in [(0, 0), (2, 1), (4, 1), (3, 2)] {
    let change = |s: &str| s.replace("LF:3", &format!("LF:{lf}")).replace("LH:1", &format!("LH:{lh}"));
    assert!(
      panic::catch_unwind(|| reconcile(&change(RAW), &change(SUMMARY), |_| Ok((VIEW.into(), FUNCTIONS.into()))))
        .is_err(),
      "{lf}/{lh}"
    );
  }
}

#[test]
fn rejects_truncated_text_rows() {
  for row in ["3|1", "3", "3|", "3x|1|a", "0| |a", "3| |duplicate", "+3|1|a"] {
    let bad = if row == "3|1" { VIEW.replace("3|1|lock()", row) } else { format!("{VIEW}{row}\n") };
    assert!(panic::catch_unwind(|| reconcile(RAW, SUMMARY, |_| Ok((bad.clone(), FUNCTIONS.into())))).is_err(), "{row}");
  }
}

#[test]
fn rejects_extra_da_fields() {
  for row in ["DA:3,9,", "DA:3,9,extra", "DA:3,9,x,y", "DA:3,+9", "DA:+3,9"] {
    let bad = RAW.replace("DA:3,9", row);
    assert!(
      panic::catch_unwind(|| reconcile(&bad, SUMMARY, |_| Ok((VIEW.into(), FUNCTIONS.into())))).is_err(),
      "{row}"
    );
  }
}

#[test]
fn source_can_contain_pipes_and_skipped_lines_can_be_blank() {
  assert_eq!(physical_lines("a.rs", "1| | \n2| |\n3|1|a || b\n"), Lines::from([(3, true)]));
}
#[test]
fn mixed_instantiations_and_same_line_closures() {
  let raw = "SF:a.rs\nFN:1,g8\nFN:1,g16\nFN:2,a\nFN:2,b\nFNF:3\nDA:1,1\nDA:2,1\nLF:3\nLH:2\n";
  let functions = "g8:\n1|1|g\ng16:\n1|0|g\na:\n2|1|a+b\nb:\n2|0|a+b\n";
  let view = "1|1|g\n  | g8:\n  |    1|1|g\n  | Unexecuted instantiation: g16\n2|1|a+b\n";
  assert_eq!(verify(raw, view, functions, (3, 2)), (2, 2));
}

#[test]
#[should_panic(expected = "a.rs: 3|1|duplicate")]
fn duplicate_line_names_the_file_and_row() {
  verify(RAW, "3|1|a\n3|1|duplicate", FUNCTIONS, (3, 1));
}

#[test]
#[should_panic(expected = "a.rs: 3|oops|lock()")]
fn invalid_function_row_names_the_file_and_row() {
  verify(RAW, VIEW, &FUNCTIONS.replace("3|1", "3|oops"), (3, 1));
}

#[test]
#[should_panic(expected = "a.rs: FNF:1")]
fn matching_lines_alone_do_not_prove_instantiation() {
  let raw = RAW.replace("FNF:2", "FNF:1").replace("LF:3", "LF:2");
  verify(&raw, VIEW, "one:\n3|1|a\n5|0|b\ntwo:\n3|0|a\n5|0|b\n", (2, 1));
}

fn actor_name_record() -> (String, String, String) {
  let mut raw = String::from("SF:actor_name_arg.rs\n");
  let mut view = String::new();
  let mut functions = String::new();
  let mut counts = String::new();
  for (line, receiver, hits) in [
    (38, "&str", &[17074, 334, 27][..]),
    (38, "&alloc::string::String", &[226, 283, 14, 0, 40]),
    (38, "&alloc::boxed::Box<str>", &[1]),
    (38, "&&str", &[1]),
    (38, "&alloc::borrow::Cow<str>", &[1]),
    (44, "core::option::Option<&str>", &[6, 0, 0]),
  ] {
    let name = format!("<{receiver} as actor_name_arg::ActorNameArg>::into_option");
    for (index, &hit) in hits.iter().enumerate() {
      raw.push_str(&format!("FN:{line},{name}.{index}\n"));
      counts.push_str(&format!("FNDA:{hit},{name}.{index}\n"));
      if hit == 0 {
        view.push_str(&format!("  | Unexecuted instantiation: {name}\n"));
      } else {
        view.push_str(&format!("  | {name}:\n"));
      }
      functions.push_str(&format!("{name}:\n"));
      for n in line..line + 3 {
        functions.push_str(&format!("{n}|{}|source\n", u8::from(hit > 0)));
      }
    }
  }
  raw.push_str(&counts);
  raw.push_str("FNF:2\nFNH:2\n");
  for (start, hits) in [(38, 18001), (44, 6)] {
    for n in start..start + 3 {
      raw.push_str(&format!("DA:{n},{hits}\n"));
      view.push_str(&format!("{n}|1|source\n"));
    }
  }
  raw.push_str("LF:6\nLH:6\nend_of_record\n");
  (raw, view, functions)
}

#[test]
fn blanket_receivers_share_one_body_and_option_has_its_own() {
  let (raw, view, functions) = actor_name_record();
  assert_eq!(verify(&raw, &view, &functions, (6, 6)), (6, 6));
}

#[test]
#[should_panic(expected = "actor_name_arg.rs: FNF:6")]
fn rejects_counting_concrete_receivers_as_separate_bodies() {
  let (raw, view, functions) = actor_name_record();
  verify(&raw.replace("FNF:2", "FNF:6"), &view, &functions, (6, 6));
}

fn check_trait_bodies(source: &str, receivers: [&str; 2], groups: usize) {
  let raw = format!("SF:a.rs\nFN:1,a\nFN:1,b\nFN:1,c\nFN:1,d\nFNF:{groups}\nDA:1,1\nLF:{groups}\nLH:1\n");
  let mut view = format!("1|1|{source}\n");
  let mut functions = String::new();
  for (receiver, hit) in receivers.into_iter().zip([1, 0]) {
    for ty in ["u8", "u16"] {
      let name = format!("<{receiver} as x::Tr>::m::<{ty}>");
      view.push_str(&format!("  | {name}:\n"));
      functions.push_str(&format!("{name}:\n1|{hit}|{source}\n"));
    }
  }
  assert_eq!(verify(&raw, &view, &functions, (groups, 1)), (1, 1));
}

#[test]
fn separate_trait_definitions_on_one_line_keep_both_groups() {
  check_trait_bodies("impl Tr for A {fn m<T>() {}} impl Tr for B {fn m<T>() {}}", ["x::A", "x::B"], 2);
}

#[test]
fn comments_and_literals_between_impls_keep_both_groups() {
  for gap in [
    "/* impl Tr for A {fn m<T>() {}} */",
    "/* /* nested */ impl Tr for B {fn m<T>() {}} */",
    r#"const _: &str = "impl Tr for A {fn m<T>() {}}";"#,
    r#"const _: &str = "\" // impl Tr for B {fn m<T>() {}}";"#,
    r##"const _: &str = r#" " // impl Tr for B {fn m<T>() {}}"#;"##,
    r#"const _: char = '/'; const _: char = '"';"#,
  ] {
    let source = format!("impl Tr for A {{fn m<T>() {{}}}} {gap} impl Tr for B {{fn m<T>() {{}}}}");
    check_trait_bodies(&source, ["x::A", "x::B"], 2);
    assert_eq!(method_column(&source, "x::A", "x::Tr", "m"), source.find("fn m"));
    assert_eq!(method_column(&source, "x::B", "x::Tr", "m"), source.rfind("fn m"));
  }
}

#[test]
fn fake_impls_do_not_split_a_blanket_method() {
  for example in [
    "/* impl Tr for A {fn m<T>() {}} */",
    r#"const _: &str = "impl Tr for A {fn m<T>() {}}";"#,
    r##"const _: &str = r#" " impl Tr for A {fn m<T>() {}}"#;"##,
  ] {
    let source = format!("impl<S> Tr for S {{fn m<T>() {{}}}} {example}");
    check_trait_bodies(&source, ["x::A", "x::B"], 1);
  }
}

#[test]
fn generic_impls_on_one_line_keep_their_own_method_columns() {
  check_trait_bodies(
    "impl<S> Tr for A<S> {fn m<T>() {}} impl<S> Tr for B<S> {fn m<T>() {}}",
    ["x::A<u8>", "x::B<u8>"],
    2,
  );
  check_trait_bodies(
    "impl Tr for A<u8> {fn m<T>() {}} impl Tr for A<u16> {fn m<T>() {}}",
    ["x::A<u8>", "x::A<u16>"],
    2,
  );
}

#[test]
#[should_panic(expected = "FNF:1")]
fn rejects_collapsing_separate_trait_definitions() {
  check_trait_bodies("impl Tr for A {fn m<T>() {}} impl Tr for B {fn m<T>() {}}", ["x::A", "x::B"], 1);
}

#[test]
fn one_macro_definition_shares_a_start_column() {
  check_trait_bodies(
    "macro_rules! gen {($t:ty)=>{impl Tr for $t {fn m<T>() {}}}} gen!(A); gen!(B);",
    ["x::A", "x::B"],
    1,
  );
}

#[test]
fn commented_out_impl_does_not_split_a_blanket_method() {
  check_trait_bodies("impl<S> Tr for S {fn m<T>() {}} // impl Tr for A {fn m<T>() {}}", ["x::A", "x::B"], 1);
}

#[test]
fn blanket_method_keeps_different_receiver_shapes_together() {
  for receivers in [["x::A", "x::B"], ["&(A, B)", "[C; 4]"], ["<A as B>::C", "Pair<A, B>"]] {
    check_trait_bodies("impl<S> Tr for S {fn m<T>() {}}", receivers, 1);
  }
}

#[test]
fn trait_and_method_distinguish_same_line_closures() {
  let raw = "SF:a.rs\nFN:1,a\nFN:1,b\nFN:1,c\nFN:1,d\nFNF:2\nDA:1,1\nLF:2\nLH:1\n";
  for other in [("b::Trait", "run"), ("a::Trait", "stop")] {
    let mut view = String::from("1|1|shared\n");
    let mut functions = String::new();
    for ((trait_name, method), hit) in [(("a::Trait", "run"), 1), (other, 0)] {
      for receiver in ["&str", "&String"] {
        let name = format!("<{receiver} as {trait_name}>::{method}::{{closure#0}}");
        view.push_str(&format!("  | {name}:\n"));
        functions.push_str(&format!("{name}:\n1|{hit}|shared\n"));
      }
    }
    assert_eq!(verify(raw, &view, &functions, (2, 1)), (1, 1));
  }
}

#[test]
fn nested_qualifications_and_function_arrows_do_not_split_the_outer_trait() {
  let key = "<Baz>::method";
  assert_eq!(parent_path("<<Foo<A> as Bar>::Assoc as Baz<Q>>::method", "").0, key);
  assert_eq!(parent_path("<fn() -> Result<A, B> as Baz<fn() -> T>>::method", "").0, key);
}

#[test]
fn distinct_generic_parents_keep_their_own_best_instance() {
  let raw = "SF:a.rs\nFN:1,a\nFN:1,b\nFN:1,c\nFN:1,d\nFNF:2\nDA:1,1\nLF:2\nLH:2\n";
  for suffix in ["", "::{closure#0}"] {
    let mut view = String::from("1|1|shared\n");
    let mut functions = String::new();
    for (parent, ty, hit) in [("a", "u8", 1), ("b", "u8", 0), ("a", "Vec<u16>", 0), ("b", "Vec<u16>", 1)] {
      let name = format!("m::{parent}::<{ty}>{suffix}");
      view.push_str(&format!("  | {name}:\n"));
      functions.push_str(&format!("{name}:\n1|{hit}|shared\n"));
    }
    assert_eq!(verify(raw, &view, &functions, (2, 2)), (1, 1));
  }
}

#[test]
#[should_panic(expected = "a.rs: FNF:1")]
fn rejects_collapsed_parents_with_the_same_closure_ordinal() {
  let raw = "SF:a.rs\nFN:1,a\nFN:1,b\nFNF:1\nDA:1,1\nLF:1\nLH:1\n";
  let view = "1|1|shared\n  | a::<u8>::{closure#0}:\n  | b::<u8>::{closure#0}:\n";
  let functions = "a::<u8>::{closure#0}:\n1|1|shared\nb::<u8>::{closure#0}:\n1|1|shared\n";
  verify(raw, view, functions, (1, 1));
}

#[test]
fn unindented_source_rows_ending_in_colons_are_not_headers() {
  let raw = "SF:a.rs\nFN:10000,f\nFNF:1\nDA:10000,1\nDA:10001,0\nLF:2\nLH:1\n";
  let view = "10000|      1|let x:\n10001|      0|let y:\n";
  assert_eq!(verify(raw, view, &format!("f:\n{view}"), (2, 1)), (2, 1));
}

#[test]
fn separate_instantiated_closures_on_the_same_line() {
  let raw = "SF:a.rs\nFN:1,a\nFN:1,b\nFN:1,c\nFN:1,d\nFNF:2\nDA:1,1\nLF:2\nLH:1\n";
  let mut view = String::from("1|1|a+b\n");
  let mut functions = String::new();
  for (ty, id, hit) in [("u8", 0, 1), ("u8", 1, 0), ("u16", 0, 0), ("u16", 1, 0)] {
    let name = format!("g::<{ty}>::{{closure#{id}}}");
    view.push_str(&format!("  | {name}:\n"));
    functions.push_str(&format!("{name}:\n1|{hit}|a+b\n"));
  }
  assert_eq!(verify(raw, &view, &functions, (2, 1)), (1, 1));
}

#[test]
#[should_panic(expected = "a.rs: ghost")]
fn unmatched_subview_names_the_function() {
  verify(RAW, &format!("{VIEW}  | Unexecuted instantiation: ghost\n"), FUNCTIONS, (3, 1));
}

#[test]
#[should_panic(expected = "a.rs: 5|0|unused()")]
fn disagreeing_function_names_the_source_line() {
  verify(RAW, VIEW, &FUNCTIONS.replace("5|0", "5|1"), (3, 1));
}

#[test]
fn macro_lookups_reuse_the_first_parse_of_a_source_file() {
  let file = env::temp_dir().join(format!("coverage-macro-{}.rs", process::id()));
  fs::write(&file, "fn f() {}\nmacro_rules! m {\n  () => {};\n}\n").expect("write source");
  let file = file.to_str().expect("utf-8 temp path");
  assert!(in_macro(file, 3));
  fs::remove_file(file).expect("remove source");
  assert!(in_macro(file, 3), "later objects reuse the parsed tokens");
  assert!(!in_macro(file, 1));
}

#[test]
fn each_source_path_is_parsed_once_and_paths_stay_separate() {
  let parses = Cell::new(0);
  let parse = |text: &'static str| {
    let parses = &parses;
    move |_: &str| {
      parses.set(parses.get() + 1);
      text.parse().ok()
    }
  };
  let one: Vec<_> =
    (0..3).map(|_| source_tokens("/cache/one.rs", parse("fn one() {}")).map(|t| t.to_string())).collect();
  assert_eq!(parses.get(), 1);
  assert!(one.iter().all(|tokens| tokens.as_deref() == Some("fn one () { }")));
  let two = source_tokens("/cache/two.rs", parse("fn two() {}")).map(|t| t.to_string());
  assert_eq!(parses.get(), 2);
  assert_eq!(two.as_deref(), Some("fn two () { }"));
  for _ in 0..2 {
    assert!(source_tokens("/cache/broken.rs", parse("fn (")).is_none());
  }
  assert_eq!(parses.get(), 3, "an unparseable file is also parsed once");
}

// Rows observed for `test_fsm_ref_value.rs` in the `integration` test binary.
// A panic unwinding out of `timer_fsm`'s call to `try_spawn_test_actor` leaves
// that instance's derived counters at -1, printed as `18.4E`. The file view adds
// it to `failing_fsm`'s real hit on line 300 and shows 0.
const UNWOUND_RAW: &str = "SF:test_fsm_ref_value.rs\nFN:297,start_with_timeout<failing_fsm>\n\
  FN:297,start_with_timeout<timer_fsm>\nFN:297,start_with_timeout<sleeping_fsm>\nFNF:1\n\
  DA:297,1\nDA:298,1\nDA:300,0\nLF:3\nLH:2\n";
const UNWOUND_VIEW: &str = "  297|      1|          if StartWaitStep::should_sleep(system.try_run_one()) {
  298|      1|            let remaining = deadline.saturating_duration_since(Instant::now());
  300|      0|          }
  | start_with_timeout<failing_fsm>:
  | start_with_timeout<timer_fsm>:
  | start_with_timeout<sleeping_fsm>:
";

fn unwound_functions(timer: &str) -> String {
  [("failing_fsm", "1", "0", "1"), ("timer_fsm", timer, "0", timer), ("sleeping_fsm", "1", "1", "0")]
    .map(|(name, guard, body, close)| {
      format!(
        "start_with_timeout<{name}>:\n  297|{guard:>7}|          if StartWaitStep::should_sleep(system.try_run_one()) {{\n  \
         298|{body:>7}|            let remaining = deadline.saturating_duration_since(Instant::now());\n  \
         300|{close:>7}|          }}\n"
      )
    })
    .concat()
}

#[test]
fn a_counter_wrapped_by_unwinding_explains_the_cancelled_file_hit() {
  assert_eq!(verify(UNWOUND_RAW, UNWOUND_VIEW, &unwound_functions("18.4E"), (3, 2)), (3, 2));
}

#[test]
#[should_panic(expected = "test_fsm_ref_value.rs: 300|      0|          } (function and file lines disagree)")]
fn an_unwrapped_hit_hidden_by_the_file_view_still_fails() {
  verify(UNWOUND_RAW, UNWOUND_VIEW, &unwound_functions("1"), (3, 2));
}

#[test]
#[should_panic(expected = "(function and file lines disagree)")]
fn a_wrapped_count_does_not_excuse_a_missing_file_line() {
  let raw = UNWOUND_RAW.replace("DA:300,0\nLF:3", "LF:2");
  let view = UNWOUND_VIEW.replace("  300|      0|          }\n", "");
  verify(&raw, &view, &unwound_functions("18.4E"), (2, 2));
}

#[test]
#[should_panic(expected = "(function and file lines disagree)")]
fn a_wrapped_count_on_another_line_does_not_excuse_this_one() {
  let functions = unwound_functions("1").replacen("297|      1", "297|  18.4E", 2);
  verify(UNWOUND_RAW, UNWOUND_VIEW, &functions, (3, 2));
}

#[test]
#[should_panic(expected = "DA mismatch: test_fsm_ref_value.rs:300")]
fn a_wrapped_count_does_not_excuse_a_corrupted_da_count() {
  verify(&UNWOUND_RAW.replace("DA:300,0", "DA:300,1"), UNWOUND_VIEW, &unwound_functions("18.4E"), (3, 2));
}

#[test]
#[should_panic(
  expected = "297|  18.4X|          if StartWaitStep::should_sleep(system.try_run_one()) { (invalid counter)"
)]
fn an_unknown_count_suffix_fails() {
  verify(UNWOUND_RAW, UNWOUND_VIEW, &unwound_functions("18.4X"), (3, 2));
}

#[test]
#[should_panic(expected = "300|  18.4E|          } (invalid counter)")]
fn the_file_view_still_requires_binary_counters() {
  verify(UNWOUND_RAW, &UNWOUND_VIEW.replace("  300|      0", "  300|  18.4E"), &unwound_functions("18.4E"), (3, 2));
}

// Rows printed by LLVM 23.1.5 `llvm-cov show` for a generic function that
// starts on line 9998, its closure on line 10003, and two instances of each.
const WIDE_VIEW: &str = " 9998|      1|pub fn lend<R: Copy>(value: R) -> R {
 9999|      1|  let value = std::convert::identity(value);
10000|      1|  let value = std::convert::identity(value);
10003|      1|  let work = |v: R| v;
  ------------------
  | lend::<u8>::{closure#0}:
  |10003|      1|  let work = |v: R| v;
  ------------------
  | lend::<u16>::{closure#0}:
  |10003|      1|  let work = |v: R| v;
  ------------------
10004|      1|  work(value)
10005|      1|}
  ------------------
  | lend::<u8>:
  | 9998|      1|pub fn lend<R: Copy>(value: R) -> R {
  | 9999|      1|  let value = std::convert::identity(value);
  |10000|      1|  let value = std::convert::identity(value);
  |10003|       |  let work = |v: R| v;
  |10004|      1|  work(value)
  |10005|      1|}
  ------------------
  | Unexecuted instantiation: lend::<u16>
  ------------------
";

#[test]
fn nested_rows_from_line_10000_have_no_space_after_the_gutter() {
  let lines = [9998, 9999, 10000, 10003, 10004, 10005];
  assert_eq!(physical_lines("a.rs", WIDE_VIEW), lines.map(|number| (number, true)).into());
}

#[test]
fn nested_instances_reconcile_across_line_10000() {
  let body = " 9998|      1|fn\n 9999|      1|a\n10000|      1|b\n10004|      1|c\n10005|      1|}\n";
  let mut functions = String::new();
  for ty in ["u8", "u16"] {
    let outer = if ty == "u8" { body.to_owned() } else { body.replace("      1|", "      0|") };
    functions
      .push_str(&format!("lend::<{ty}>:\n{outer}lend::<{ty}>::{{closure#0}}:\n10003|      1|  let work = |v: R| v;\n"));
  }
  let mut raw = String::from("SF:a.rs\nFN:9998,a\nFN:9998,b\nFN:10003,c\nFN:10003,d\nFNF:2\n");
  for number in [9998, 9999, 10000, 10003, 10004, 10005] {
    raw.push_str(&format!("DA:{number},1\n"));
  }
  raw.push_str("LF:6\nLH:6\n");
  assert_eq!(verify(&raw, WIDE_VIEW, &functions, (6, 6)), (6, 6));
}

#[test]
fn deeper_nested_rows_are_skipped_at_every_width() {
  let view =
    "10003|      1|m!()\n  |  | 9999|      1|a\n  |  |10000|      1|b\n  |  |10003|      1|c\n10004|      0|}\n";
  assert_eq!(physical_lines("a.rs", view), Lines::from([(10003, true), (10004, false)]));
}

// LLVM cuts line numbers to their first five digits, so line 100000 is printed
// as 10000. Nested rows are skipped, but a top-level row cannot be trusted.
#[test]
fn nested_rows_cut_from_line_100000_are_skipped() {
  let view = "99999|      1|a\n  |99999|      1|a\n  |10000|      1|b\n  |10000|       |c\n";
  assert_eq!(physical_lines("a.rs", view), Lines::from([(99999, true)]));
}

#[test]
#[should_panic(expected = "a.rs: 10000|      1|b (invalid or unordered line)")]
fn a_top_level_row_cut_from_line_100000_fails() {
  physical_lines("a.rs", "99999|      1|a\n10000|      1|b\n");
}

#[test]
fn malformed_or_unordered_rows_next_to_wide_lines_fail() {
  for row in [
    " 9999|      1|a",
    "10000|      1|a",
    "10003|      1|a",
    "1000x|      1|a",
    "     |      1|a",
    "|10004|      1|a",
    " |10004|      1|a",
    "  |1000|      1|a",
    "  |1000x|      1|a",
    "  |10004",
    "  |100000|      1|a",
    "  ||      1|a",
  ] {
    let view = format!("10003|      1|a\n{row}\n");
    assert!(panic::catch_unwind(|| physical_lines("a.rs", &view)).is_err(), "{row}");
  }
}

// Symbols observed for `read_journal.rs` in the `persistence_query_cursor_mbt_test`
// binary. `query!` implements six traits by one `fn $method`, so LLVM counts one group
// for all of them. The first symbol of a trait is its unused blanket impl, the second
// one an instance.
const QUERIES: [(&str, &str); 6] = [
  ("EventsByPersistenceIdQuery", "events_by_persistence_id"),
  ("CurrentEventsByPersistenceIdQuery", "current_events_by_persistence_id"),
  ("EventsByTagQuery", "events_by_tag"),
  ("CurrentEventsByTagQuery", "current_events_by_tag"),
  ("PersistenceIdsQuery", "persistence_ids"),
  ("CurrentPersistenceIdsQuery", "current_persistence_ids"),
];

fn query_symbols() -> Vec<(String, u8)> {
  let krate = "NtCsihm2bRdrTPP_25fraktor_persistence_query12read_journal";
  let port =
    "INtNtB7_17port_read_journal15PortReadJournalNtCs6Y58FuQqPA5_33persistence_query_cursor_mbt_test4PortE";
  let symbols = QUERIES.iter().zip(1..).flat_map(|((capability, method), n)| {
    let item = format!("NtB5_{}{capability}{}{method}", capability.len(), method.len());
    [(format!("_RNvXINI{krate}s{n}_0pEp{item}B7_"), 0), (format!("_RNvXs{n}_{krate}{port}{item}B1K_"), 1)]
  });
  symbols.collect()
}

/// Reconciles `symbols`, which all start on line 4 of `text`, and 22 plain functions
/// after them, as `read_journal.rs` has them. LLVM reports `groups` for the file.
fn check_macro_site(file: &str, text: &str, symbols: &[(String, u8)], groups: usize) -> (usize, usize) {
  source_tokens(file, |_| text.parse().ok()).expect("valid source");
  let row = text.lines().nth(3).expect("a fourth line");
  let (mut raw, mut view) = (format!("SF:{file}\n"), format!("4|1|{row}\n"));
  let mut functions = String::new();
  for (symbol, hit) in symbols {
    raw.push_str(&format!("FN:4,{symbol}\n"));
    let header = if *hit == 0 { format!("Unexecuted instantiation: {symbol}") } else { format!("{symbol}:") };
    view.push_str(&format!("  | {header}\n"));
    functions.push_str(&format!("{symbol}:\n4|{hit}|{row}\n"));
  }
  raw.push_str("DA:4,1\n");
  for line in 10..32 {
    raw.push_str(&format!("FN:{line},plain{line}\nDA:{line},1\n"));
    view.push_str(&format!("{line}|1|plain\n"));
    functions.push_str(&format!("plain{line}:\n{line}|1|plain\n"));
  }
  raw.push_str(&format!("FNF:{groups}\nLF:{groups}\nLH:{groups}\n"));
  verify(&raw, &view, &functions, (groups, groups))
}

const QUERY_MACRO: &str = "macro_rules! query {
  ($capability:ident, $method:ident) => {
    impl<P: Pages> $capability for P {
      fn $method(&self) -> Source { self.clone() }
    }
  };
}
";

#[test]
fn traits_implemented_by_one_macro_method_share_its_group() {
  assert_eq!(check_macro_site("/macro/read_journal.rs", QUERY_MACRO, &query_symbols(), 23), (23, 23));
}

#[test]
fn query_symbols_are_those_of_the_real_binary() {
  let (blanket, instance): (Vec<_>, Vec<_>) = query_symbols().into_iter().partition(|(_, hit)| *hit == 0);
  assert_eq!(
    blanket[5].0,
    "_RNvXININtCsihm2bRdrTPP_25fraktor_persistence_query12read_journals6_0pEp\
     NtB5_26CurrentPersistenceIdsQuery23current_persistence_idsB7_"
  );
  let method = "fraktor_persistence_query::read_journal::EventsByPersistenceIdQuery>::events_by_persistence_id";
  assert_eq!(format!("{:#}", demangle(&blanket[0].0)), format!("<_ as {method}"));
  assert!(format!("{:#}", demangle(&instance[0].0)).ends_with(&format!(" as {method}")));
}

#[test]
#[should_panic(expected = "/plain/read_journal.rs: FNF:23 (ambiguous function groups near plain31)")]
fn methods_outside_a_macro_keep_a_group_for_each_trait() {
  let text = QUERY_MACRO.replace("macro_rules! query", "mod query");
  check_macro_site("/plain/read_journal.rs", &text, &query_symbols(), 23);
}

fn symbols_of(tails: [&str; 2]) -> Vec<(String, u8)> {
  let instance = |ty: &str, tail: &str| (format!("<x::{ty} as x::{ty}Query>::{tail}"), 1);
  tails.iter().flat_map(|tail| ["A", "B"].map(|ty| instance(ty, tail))).collect()
}

#[test]
#[should_panic(expected = "/macro/two.rs: FNF:23 (ambiguous function groups near plain31)")]
fn two_methods_on_one_macro_line_are_not_one_group() {
  let text = QUERY_MACRO.replace("{ self.clone() }", "{} fn other(&self) {}");
  check_macro_site("/macro/two.rs", &text, &symbols_of(["m", "other"]), 23);
}

#[test]
fn a_closure_on_the_line_of_a_macro_method_has_its_own_group() {
  let text = QUERY_MACRO.replace("self.clone()", "self.map(|x| x)");
  let symbols = symbols_of(["m", "m::{closure#0}"]);
  assert_eq!(check_macro_site("/macro/closure.rs", &text, &symbols, 24), (23, 23));
}
