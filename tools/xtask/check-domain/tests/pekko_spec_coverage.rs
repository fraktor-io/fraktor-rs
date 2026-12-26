// SPDX-License-Identifier: Apache-2.0
use check_domain::{
  pekko_spec_coverage::{citations, resolve, test_cases, CitationForm, ScalaLine},
  pekko_spec_decisions::{closing_line, pick, reaches, Braces, Fit, LineRange, Resolution},
};

const ACTOR: &str = "actor-tests/src/test/scala/org/apache/pekko/actor/TimerSpec.scala";
const TYPED: &str = "actor-typed-tests/src/test/scala/org/apache/pekko/actor/typed/TimerSpec.scala";
const HUB: &str = "stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/HubSpec.scala";
const KNOWN: [&str; 3] = [ACTOR, TYPED, HUB];

type Cited = (String, Vec<(u32, u32)>);

fn cited(text: &str, form: CitationForm) -> Vec<Cited> {
  let lines = |lines: Vec<LineRange>| lines.into_iter().map(|range| (range.first, range.last)).collect();
  citations(text, form).into_iter().map(|citation| (citation.path, lines(citation.lines))).collect()
}

fn lines_of(comment: &str) -> Vec<(u32, u32)> {
  let found = cited(&format!("// {comment}"), CitationForm::AnyComment);
  assert_eq!(found.len(), 1, "{comment}");
  found[0].1.clone()
}

#[test]
fn the_lines_behind_a_path_are_read_as_people_write_them() {
  for (comment, lines) in [
    ("`HubSpec.scala:12`.", vec![(12, 12)]),
    ("HubSpec.scala:12-15 (merge)", vec![(12, 15)]),
    ("HubSpec.scala:39-49,79,90-91`: wiring", vec![(39, 49), (79, 79), (90, 91)]),
    ("HubSpec.scala:398-415, :417-440 and :442", vec![(398, 415), (417, 440), (442, 442)]),
    ("HubSpec.scala:423-472 and 506-563.", vec![(423, 472), (506, 563)]),
    ("HubSpec.scala:12, 3 cases", vec![(12, 12)]),
    ("HubSpec.scala:12 and 2 more", vec![(12, 12)]),
    ("HubSpec.scala: the hub", vec![]),
    ("HubSpec.scala:15-12", vec![]),
    ("HubSpec.scala:0", vec![]),
    ("HubSpec.scala:99999999999", vec![]),
  ] {
    assert_eq!(lines_of(comment), lines, "{comment}");
  }
}

#[test]
fn only_a_comment_cites() {
  let text =
    "val a = \"// ASpec.scala:1\" // BSpec.scala:2, x/CSpec.scala:3\n/* DSpec.scala:4\nESpec.scala:5 */ val f \
              = \"FSpec.scala:6\" /* é */ // GSpec.scala:7";
  let names: Vec<String> = cited(text, CitationForm::AnyComment).into_iter().map(|(path, _)| path).collect();
  assert_eq!(names, ["BSpec.scala", "x/CSpec.scala", "DSpec.scala", "ESpec.scala", "GSpec.scala"]);
  assert_eq!(cited("// Spec.scala:1 HubSpec.scalaz a/Spec.scala Hub.scala:3", CitationForm::AnyComment), []);
}

#[test]
fn a_range_list_goes_on_in_the_next_comment_line() {
  for (text, lines) in [
    ("// HubSpec.scala:12,\n// 20-30, 40-41.", vec![(12, 12), (20, 30), (40, 41)]),
    ("  // `HubSpec.scala:12-15, :17 and\n  // 20-30`: wiring", vec![(12, 15), (17, 17), (20, 30)]),
    ("  // HubSpec.scala:12-15\n  // and 20-30, 3 cases", vec![(12, 15), (20, 30)]),
    ("val a = 1 // HubSpec.scala:12,\n  // 20-30,\n  // :40", vec![(12, 12), (20, 30), (40, 40)]),
    ("/* HubSpec.scala:12,\n * 20-30 */", vec![(12, 12), (20, 30)]),
    // A number alone reads as prose here too, and a list ends with its comment.
    ("// HubSpec.scala:12,\n// 3 cases", vec![(12, 12)]),
    ("// HubSpec.scala:12,\n//\n// 20-30", vec![(12, 12)]),
    ("// HubSpec.scala:12,\n\n// 20-30", vec![(12, 12)]),
    ("// HubSpec.scala:12,\nval a = 1 // 20-30", vec![(12, 12)]),
    ("/* HubSpec.scala:12, */\n// 20-30", vec![(12, 12)]),
  ] {
    assert_eq!(cited(text, CitationForm::AnyComment), [("HubSpec.scala".to_owned(), lines)], "{text}");
  }
}

#[test]
fn a_string_of_several_lines_cites_nothing() {
  let text = "val a = \"one\n// ASpec.scala:1\n\" // BSpec.scala:2\nval b = 1 // CSpec.scala:3";
  assert_eq!(cited(text, CitationForm::AnyComment), [
    ("BSpec.scala".to_owned(), vec![(2, 2)]),
    ("CSpec.scala".to_owned(), vec![(3, 3)])
  ]);
}

/// `quint typecheck` 0.35.0 accepts `"a \"` as a whole string and rejects `"a \" b"`.
#[test]
fn a_backslash_does_not_escape_the_end_of_a_string() {
  let text = r#"val a = "a \" // ASpec.scala:1
val b = "// BSpec.scala:2" // CSpec.scala:3"#;
  assert_eq!(cited(text, CitationForm::AnyComment), [
    ("ASpec.scala".to_owned(), vec![(1, 1)]),
    ("CSpec.scala".to_owned(), vec![(3, 3)])
  ]);
}

#[test]
fn a_0_2_spec_cites_by_its_provenance_lines_alone() {
  let commit = "9fbd2283b1cf701c90a1223bf621942c191db61f";
  let text = format!(
    "// spec: {HUB}:1-2, {ACTOR}:3\n// Differences: unlike OtherSpec.scala:4\n  // Pekko {commit} {TYPED}:5\n  // Pekko \
     9fbd228 {HUB}:6\n  // fraktor-added: not in {HUB}:7\n"
  );
  let expected = [(HUB.to_owned(), vec![(1, 2)]), (ACTOR.to_owned(), vec![(3, 3)]), (TYPED.to_owned(), vec![(5, 5)])];
  assert_eq!(cited(&text, CitationForm::Provenance), expected);
}

#[test]
fn a_short_path_means_the_closest_file_of_its_name() {
  assert_eq!(resolve(HUB, &[], &KNOWN), Resolution::Known(2));
  assert_eq!(resolve(&format!("pekko/{HUB}"), &[], &KNOWN), Resolution::Known(2));
  assert_eq!(resolve("T/HubSpec.scala", &[], &KNOWN), Resolution::Known(2));
  assert_eq!(resolve("typed/TimerSpec.scala", &[], &KNOWN), Resolution::Known(1));
  assert_eq!(resolve("TimerSpec.scala", &[], &KNOWN), Resolution::Ambiguous);
  assert_eq!(resolve("TimerSpec.scala", &[HUB, ACTOR], &KNOWN), Resolution::Known(0));
  assert_eq!(resolve("TimerSpec.scala", &[TYPED, ACTOR], &KNOWN), Resolution::Ambiguous);
}

#[test]
fn a_path_outside_the_ledger_is_unknown() {
  // A complete path in another module is not the known file of the same name.
  assert_eq!(resolve("bench/src/test/scala/HubSpec.scala", &[], &KNOWN), Resolution::Unknown);
  assert_eq!(resolve(&format!("x{HUB}"), &[], &KNOWN), Resolution::Unknown);
  assert_eq!(resolve("MyHubSpec.scala", &[], &KNOWN), Resolution::Unknown);
  assert_eq!(resolve("HubSpec.scala", &[], &[]), Resolution::Unknown);
}

fn line(closes_first: usize, case: Option<&str>, depth_change: i64) -> ScalaLine {
  ScalaLine { braces: Braces { closes_first, depth_change }, case: case.map(str::to_owned) }
}

#[test]
fn a_case_goes_from_its_name_to_its_closing_brace() {
  let file = [
    line(0, None, 1),             // 1 class HubSpec {
    line(0, Some("first"), 1),    // 2 "first" in {
    line(0, None, 1),             // 3   if (x) {
    line(1, None, 1),             // 4   } else {
    line(1, None, 0),             // 5   }
    line(1, None, 0),             // 6 }
    line(0, Some("short"), 0),    // 7 "short" in { ... }
    line(0, None, 0),             // 8
    line(0, Some("trailing"), 1), // 9 "trailing" in {
    line(0, None, -1),            // 10  done() }
    line(0, Some("open"), 1),     // 11 "open" in {
    line(0, None, 0),             // 12
  ];
  let cases: Vec<_> =
    test_cases(&file).into_iter().map(|case| (case.name, case.lines.first, case.lines.last)).collect();
  let expected = [("first", 2, 6), ("short", 7, 7), ("trailing", 9, 10), ("open", 11, 12)];
  assert_eq!(cases, expected.map(|(name, first, last)| (name.to_owned(), first, last)));
}

#[test]
fn ranges_overlap_at_their_ends_too() {
  let range = |first, last| LineRange { first, last };
  assert!(range(1, 3).overlaps(range(3, 5)) && range(3, 5).overlaps(range(1, 3)) && range(1, 9).overlaps(range(4, 4)));
  assert!(!range(1, 3).overlaps(range(4, 5)) && !range(4, 5).overlaps(range(1, 3)));
}

#[test]
fn a_reversed_range_holds_no_line() {
  let range = |first, last| LineRange { first, last };
  assert!(!range(5, 3).overlaps(range(1, 9)) && !range(1, 9).overlaps(range(5, 3)));
  assert!(reaches(&[range(1, 2), range(5, 3), range(9, 9)], range(4, 9)));
  assert!(!reaches(&[range(1, 2), range(5, 3)], range(4, 9)) && !reaches(&[], range(1, 9)));
}

#[test]
fn the_decisions_hold_at_the_limits() {
  let lines = [Braces { closes_first: usize::MAX, depth_change: i64::MAX }; 3];
  assert_eq!((closing_line(&lines, 0), closing_line(&lines, 3), closing_line(&[], usize::MAX)), (1, 3, usize::MAX));
  let open = [Braces { closes_first: 0, depth_change: i64::MAX }; 3];
  assert_eq!(closing_line(&open, 0), 2);
  let fit = |whole, shared, beside| Fit { whole, shared, beside };
  assert_eq!(pick(true, &[fit(false, 9, true), fit(true, 0, false)]), Resolution::Known(1));
  assert_eq!(pick(false, &[fit(true, 0, true)]), Resolution::Unknown);
  assert_eq!(pick(false, &[fit(false, usize::MAX, false), fit(false, 1, true)]), Resolution::Known(0));
}
