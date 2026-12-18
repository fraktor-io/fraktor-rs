// SPDX-License-Identifier: Apache-2.0
//! What each line of a Scala original declares (#1183): its kind, the binding it declares, the
//! blocks it opens and closes, and the first line the reader cannot read.

use ledger_scala_cases_domain::{line_verdicts, LineKind, LineVerdict, Lines, StepsPerCharacter};

fn lines(text: &str) -> Lines {
  line_verdicts(text, StepsPerCharacter::LEDGER)
}

fn plain(closes_first: usize, depth_change: i64) -> LineVerdict {
  LineVerdict { closes_first, kind: LineKind::Plain, binding: None, depth_change }
}

#[test]
fn each_line_says_what_it_opens_declares_and_closes() {
  let source = "class S {\n  val kind = \"K\"\n  \"A \" + kind must {\n    \"x\" in {}\n  }\n}\n";
  let heading = LineKind::Heading { terms: vec!["\"A \"".to_owned(), "kind".to_owned()], keyword: "must" };
  assert_eq!(lines(source), Lines {
    verdicts: vec![
      plain(0, 1),
      LineVerdict { binding: Some(("kind".to_owned(), Some("K".to_owned()))), ..plain(0, 0) },
      LineVerdict { kind: heading, ..plain(0, 1) },
      LineVerdict { kind: LineKind::Case { name: "x".to_owned() }, ..plain(0, 0) },
      plain(1, 0),
      plain(1, 0),
    ],
    unread:   None,
  });
}

#[test]
fn a_triple_quoted_binding_has_no_literal_value() {
  let read = lines("val kind = \"\"\"K\"\"\"\n");
  assert_eq!(read.verdicts[0].binding, Some(("kind".to_owned(), None)));
}

#[test]
fn reading_stops_at_the_first_line_it_cannot_read() {
  let read = lines("class S {\n  \"A\" must {\n    \"x\" in pending\n    \"y\" in {}\n  }\n}\n");
  assert_eq!(read.verdicts.len(), 2);
  assert_eq!(read.unread.as_deref(), Some("line 3: a declaration this parser does not read: \"x\" in pending"));
}

/// Two declaration sites inside what the case matcher reads: only the rule for several sites
/// rejects the line.
#[test]
fn a_case_line_with_two_declaration_sites_is_unread() {
  let read = lines("\"x\" taggedAs T in \"y\" in {\n");
  assert_eq!(
    read.unread.as_deref(),
    Some("line 1: a declaration this parser does not read: \"x\" taggedAs T in \"y\" in {")
  );
}

/// Every matcher of the grammar runs within the bound on the line it reads, so a run of spaces as
/// long as the line is read: once in a body line, and once inside a tagged case.
#[test]
fn growing_runs_of_spaces_are_read_within_the_bound() {
  for n in [10, 100, 1000, 4000] {
    let spaces = " ".repeat(n);
    let body = lines(&format!("foo{spaces}bar\n"));
    assert_eq!((body.verdicts.len(), body.unread), (1, None), "{n} spaces in a body line");
    let tagged = lines(&format!("\"x\" taggedAs{spaces}T in {{}}\n"));
    assert_eq!(tagged.verdicts[0].kind, LineKind::Case { name: "x".to_owned() }, "{n} spaces in a tagged case");
  }
}

/// The grammar's budget is checked where it is spent: a tagged case over 200 `in`s takes more
/// than six examinations per character of the matchers and no more than seven.
#[test]
fn the_reader_reports_a_line_past_its_budget() {
  let source = format!("\"x\" taggedAs{}\n", " in".repeat(200));
  let read_with = |steps| line_verdicts(&source, StepsPerCharacter::new(steps).unwrap()).unread;
  assert_eq!(
    read_with(6).as_deref(),
    Some("line 1: the reader examined more than 6 characters per character of the line")
  );
  assert!(read_with(7).is_some_and(|reason| reason.starts_with("line 1: a declaration this parser")));
}
