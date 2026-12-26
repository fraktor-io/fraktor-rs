// SPDX-License-Identifier: Apache-2.0
use check_domain::pekko_spec_coverage::{
  citations, resolve, test_cases, CitationForm, LineRange, Resolution, ScalaLine,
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
  ScalaLine { closes_first, case: case.map(str::to_owned), depth_change }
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
