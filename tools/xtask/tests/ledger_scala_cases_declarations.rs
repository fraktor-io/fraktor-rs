// SPDX-License-Identifier: Apache-2.0
//! The declaration scan of the ledger's Scala-case reader (#1183): what it counts on a line, the
//! lexer before it, and the work bound it enforces.

use ledger_scala_cases_domain::{LineDeclarations, StepsPerCharacter};
use LineDeclarations::{Counted, Exceeded};

/// The declarations of every line of `text`, read within the ledger's bound.
fn declaration_lines(text: &str) -> Result<Vec<LineDeclarations>, String> {
  ledger_scala_cases_domain::declaration_lines(text, StepsPerCharacter::LEDGER)
}

/// The declarations of a one-line source.
fn count_declarations(line: &str) -> LineDeclarations {
  let lines = declaration_lines(&format!("{line}\n")).unwrap();
  assert_eq!(lines.len(), 1, "{line}");
  lines[0]
}

#[test]
fn each_declaration_shape_is_counted() {
  let table = [
    ("\"\" in {", 1),
    ("\"\" taggedAs T in {", 1),
    ("\"\" in within(3.seconds) {", 1),
    ("it should \"\" in {", 1),
    ("\"\" in pending", 1),
    ("\"\" ignore {}", 1),
    ("\"\" taggedAs LongRunningTest ignore {}", 1),
    ("\"\" in {}; \"\" in {}", 2),
    ("\"\".can {", 1),
    ("\"\" when {", 1),
    ("\"\" + name in {}", 1),
    ("\"\" + suffix() in new Setup {", 1),
    ("\"\".taggedAs(T) in {", 1),
    ("s\"\" in {", 1),
    ("val msg = \"\" + a + b", 0),
    ("\"\" taggedAs LongRunningTest", 0),
    ("x should be(\"\")", 0),
    ("probe.expectMsg(\"\")", 0),
    ("\"\" + b.c(d) + e", 0),
  ];
  for (line, count) in table {
    assert_eq!(count_declarations(line), Counted(count), "{line}");
  }
}

fn terms(n: usize) -> String {
  (0..n).map(|i| format!("term{i}")).collect::<Vec<_>>().join(" + ")
}

/// Lines whose length grows with `n`, each with the declarations it must count. The `taggedAs`
/// lines made the scan walk to the end of the line once per string literal (#1183).
fn growing_lines(n: usize) -> [(String, usize); 6] {
  [
    (format!("\"\" + {}", terms(n)), 0),
    (format!("\"\" + {} + suffix() in pending", terms(n)), 1),
    ("\"\" taggedAs x ".repeat(n), 0),
    ("\"\" .taggedAs(x) ".repeat(n), 0),
    ("\"\" taggedAs x in {} ".repeat(n), n),
    (format!("\"\" taggedAs{}x", " ".repeat(n)), 0),
  ]
}

#[test]
fn growing_lines_are_counted_within_the_bound() {
  for n in [1, 25, 50, 100, 400] {
    for (line, count) in growing_lines(n) {
      assert_eq!(count_declarations(&line), Counted(count), "n = {n}: {line}");
    }
  }
}

/// `"".` packs a string literal and a dot into three characters, so each copy costs the scan more
/// than eight steps per character: three copies fit in the bound, four do not.
#[test]
fn a_line_past_the_bound_is_exceeded() {
  assert_eq!(count_declarations(&"\"\".".repeat(3)), Counted(0));
  assert_eq!(count_declarations(&"\"\".".repeat(4)), Exceeded);
  assert_eq!(count_declarations(&"\"\".".repeat(400)), Exceeded);
}

#[test]
fn an_empty_line_is_counted() {
  assert_eq!(declaration_lines(""), Ok(vec![]));
  assert_eq!(count_declarations(""), Counted(0));
  assert_eq!(count_declarations("\""), Counted(0));
}

#[test]
fn comments_strings_and_triple_quotes_are_removed_before_the_scan() {
  let source = "class S {\n  // \"x\" in {\n  /* \"y\" in {\n  \"z\" in { */ \"a\" in {\n  val q = \"\"\"\n  \"b\" in {\n  \"\"\" + \"c\" in {}\n  x should be(\"\\\"in {\\\"\")\n  val c = '\"'\n}\n";
  assert_eq!(
    declaration_lines(source),
    Ok(vec![
      Counted(0),
      Counted(0),
      Counted(0),
      Counted(1),
      Counted(0),
      Counted(0),
      Counted(1),
      Counted(0),
      Counted(0),
      Counted(0)
    ])
  );
}

#[test]
fn a_triple_quoted_string_the_lexer_cannot_place_is_unreadable() {
  let cases = [
    ("val c = \"\"\"x\n", "line 1: a triple-quoted string that is not closed"),
    ("\"\"\"x\"\"\" in {}\n", "line 1: a case or heading named by a triple-quoted string"),
    ("\"\"\"x\"\"\" /* note */ in {}\n", "line 1: a case or heading named by a triple-quoted string"),
    (
      "val s = s\"\"\"${\n  \"\"\"ignored\n  ignored\"\"\"\n}\"\"\"\n",
      "line 1: a triple-quoted string inside an interpolated expression",
    ),
  ];
  for (source, reason) in cases {
    assert_eq!(declaration_lines(source), Err(reason.to_owned()), "{source}");
  }
}

/// A file whose length grows with the number of triple-quoted strings in it. The lexer counted
/// the line breaks from the start of the file for each of them (#1183).
#[test]
fn growing_files_of_triple_quoted_strings_are_read_within_the_bound() {
  for k in [1, 10, 100, 1000] {
    let source = "val a = \"\"\"a\"\"\"\n".repeat(k);
    assert_eq!(declaration_lines(&source), Ok(vec![Counted(0); k]), "{k} triple-quoted strings");
  }
}

/// A combining mark, a vowel sign or a circled letter is not a word character in Python's `\w`,
/// so it ends a keyword as a space would, and it does not make a triple quote interpolated.
#[test]
fn marks_and_circled_letters_are_not_word_characters() {
  for mark in ['\u{345}', '\u{93E}', '\u{1885}', '\u{24B6}'] {
    let lines = format!("\"\" in{mark} {{\n\"\" taggedAs T in{mark} {{\n");
    assert_eq!(declaration_lines(&lines), Ok(vec![Counted(1), Counted(1)]), "U+{:04X}", mark as u32);
    let interpolation = format!("val s = x{mark}\"\"\"${{ \"\"\" + y\n");
    assert_eq!(declaration_lines(&interpolation), Ok(vec![Counted(0)]), "U+{:04X}", mark as u32);
  }
}

/// Under a bound of one examination per character, a file without a quote is read, and the
/// triple-quote pass stops on a file with one, because it examines a `"` again to tell it from a
/// triple quote.
#[test]
fn a_tighter_bound_stops_the_triple_quote_pass() {
  let tight = StepsPerCharacter::new(1).unwrap();
  let read = |text: &str| ledger_scala_cases_domain::declaration_lines(text, tight);
  assert_eq!(read("val a = 1\n"), Ok(vec![Counted(0)]));
  assert_eq!(
    read("val c = \"\"\"x\"\"\"\n"),
    Err("the lexer examined more than 1 characters per character of the file".to_owned())
  );
}
