// SPDX-License-Identifier: Apache-2.0
//! The declaration scan of the ledger's Scala-case reader (#1183): what it counts on a line, the
//! lexer before it, and the work bound it enforces.

use ledger_scala_cases_domain::{
  count_declarations, declaration_lines, within_bound, LineDeclarations, STEPS_PER_CHARACTER,
};
use LineDeclarations::{Counted, Exceeded};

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

#[test]
fn the_bound_allows_eight_steps_per_character() {
  assert_eq!(STEPS_PER_CHARACTER, 8);
  assert!(within_bound(0, 0) && within_bound(7, 0) && !within_bound(8, 0));
  assert!(within_bound(8 * 217 + 7, 217) && !within_bound(8 * 218, 217));
}

#[test]
fn an_empty_line_is_counted() {
  assert_eq!(count_declarations(""), Counted(0));
  assert_ne!(count_declarations("\""), Exceeded);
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
