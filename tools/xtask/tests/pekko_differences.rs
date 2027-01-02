// SPDX-License-Identifier: Apache-2.0
//! Tests for `xtask pekko-differences` (#1827, #2164): the exit codes and the output of the
//! command, and the functions of `check_domain::pekko_differences` that read texts.

use std::{collections::BTreeSet, fs, path::Path, process::Output};

use check_domain::pekko_differences::{
  code_points, is_closed_status, is_entry_name, is_open_status, is_temporary_category, referenced_issues, sort_key,
  strip, IssueNumber,
};
use tempfile::{tempdir, TempDir};
use workflow_verify::xtask_cli;

const LASTING: [(&str, &str); 2] = [("category", "環境の違い（JVM 固有）"), ("status", "—")];

fn run(dir: &Path, args: &[&str]) -> (Option<i32>, String, String) {
  let Output { status, stdout, stderr } =
    xtask_cli().arg("pekko-differences").args(args).current_dir(dir).output().expect("spawn xtask pekko-differences");
  (status.code(), String::from_utf8(stdout).unwrap(), String::from_utf8(stderr).unwrap())
}

/// An open temporary difference of #311, with other values for some of its keys.
fn entry(changes: &[(&str, &str)]) -> String {
  let fields = [
    ("category", "一時的（原典どおりに戻す）"),
    ("topic", "sender"),
    ("pekko_source", ""),
    ("current_behavior", "current behavior"),
    ("issue", "#311"),
    ("resolution_plan", ""),
    ("status", "open"),
  ];
  let value =
    |(key, own)| changes.iter().find(|(changed, _)| *changed == key).map_or(own, |(_, value): &(&str, &str)| *value);
  fields.into_iter().map(|field| format!("{}: '{}'\n", field.0, value(field))).collect()
}

fn node(id: &str, status: &str, reason: &str) -> String {
  format!("- id: {id}\n  name: name\n  status: {status}\n  triage:\n    kind: pending\n    reason: {reason}\n")
}

struct Tree {
  root: TempDir,
}

impl Tree {
  fn new(files: &[(&str, &str)], nodes: &str) -> Self {
    let tree = Self { root: tempdir().unwrap() };
    fs::create_dir_all(tree.root.path().join("docs/pekko-differences")).unwrap();
    for (name, text) in files {
      tree.write(&format!("docs/pekko-differences/{name}"), text);
    }
    tree.write(
      "ledger/nodes.yaml",
      &if nodes.is_empty() { "nodes: []\n".to_owned() } else { format!("nodes:\n{nodes}") },
    );
    tree
  }

  fn write(&self, path: &str, text: &str) {
    let file = self.root.path().join(path);
    fs::create_dir_all(file.parent().unwrap()).unwrap();
    fs::write(file, text).unwrap();
  }

  fn run(&self) -> (Option<i32>, String, String) {
    run(self.root.path(), &[])
  }

  /// The message of a run that exits 2 and prints nothing else.
  fn error(&self) -> String {
    let (code, stdout, stderr) = self.run();
    assert_eq!((code, stdout.as_str()), (Some(2), ""), "{stderr}");
    stderr.strip_prefix("ERROR ").expect("the message starts with ERROR").trim_end().to_owned()
  }
}

#[test]
fn accepts_this_repository() {
  let repository = Path::new(env!("CARGO_MANIFEST_DIR")).join("../..");
  let (code, stdout, stderr) = run(&repository, &[]);
  assert_eq!((code, stderr.as_str()), (Some(0), ""));
  assert!(stdout.ends_with("食い違い: 0 件\n"), "{stdout}");
  let (code, table, _) = run(&repository, &["--render"]);
  let files = fs::read_dir(repository.join("docs/pekko-differences")).unwrap();
  let entries = files.filter(|file| file.as_ref().unwrap().path().extension().is_some_and(|end| end == "yaml")).count();
  assert_eq!((code, table.lines().count()), (Some(0), entries + 2));
}

#[test]
fn reports_ported_nodes_that_refer_to_an_open_temporary_difference() {
  let other = entry(&[LASTING[0], LASTING[1], ("issue", "#340")]);
  let nodes = [
    node("text", "green", "直すのは #311"),
    node("url", "green", "see https://github.com/fraktor-io/fraktor-rs/issues/311 too"),
    node("adjacent", "green", "直すのは#311"),
    node("\"quoted\"  # comment", "green", "'issues/311'"),
    node("unported", "unported", "'#311'"),
    node("lasting", "green", "'#340'"),
    node("longer", "green", "'#3110 x#311 #1311'"),
  ];
  let tree = Tree::new(&[("311.yaml", &entry(&[])), ("340.yaml", &other), ("README.md", "")], &nodes.concat());
  let (code, stdout, stderr) = tree.run();
  assert_eq!((code, stderr.as_str()), (Some(1), ""));
  let lines: Vec<&str> = stdout.lines().collect();
  assert!(lines[0].starts_with("差の一覧（") && lines[0].ends_with("docs/pekko-differences）の一時的なずれ: 1 件"));
  assert!(lines[1].ends_with("ledger/nodes.yaml）のノード: 7 件（うち移植済み status: green: 6 件）"), "{stdout}");
  assert_eq!(lines[2..7], [
    "食い違い: 4 件（移植済みのノードが一時的なずれの issue を参照している）",
    "  - issue #311（sender）: adjacent",
    "  - issue #311（sender）: quoted",
    "  - issue #311（sender）: text",
    "  - issue #311（sender）: url",
  ]);
  assert!(lines[7].starts_with("  hint: 差異を解消済みなら") && lines[7].contains("-- pekko-differences"), "{stdout}");
  assert_eq!(lines.len(), 8);
}

#[test]
fn reads_the_references_in_comments_and_in_nested_values() {
  let ported = "- id: a\n  status: green\n  # 復元は #311\n- id: b\n  status: green\n  list: [{deep: \"\\x23311\"}]\n";
  let tree = Tree::new(&[("311.yaml", &entry(&[]))], ported);
  let (code, stdout, _) = tree.run();
  assert_eq!(code, Some(1));
  assert!(stdout.contains("）: a\n") && stdout.contains("）: b\n"), "{stdout}");
  let quoted =
    "  - id: \"c\"  # note\n    status: green\n    # 復元は #311\n  - id: 'd'\n    status: green\n    # #311\n";
  let (code, stdout, _) = Tree::new(&[("311.yaml", &entry(&[]))], quoted).run();
  assert_eq!(code, Some(1));
  assert!(stdout.contains("）: c\n") && stdout.contains("）: d\n"), "{stdout}");
  // The comment belongs to the node above it, and a deleted entry releases the issue.
  assert_eq!(Tree::new(&[("README.ja.md", "")], ported).run().0, Some(0));
}

#[test]
fn reads_the_comments_of_a_node_whatever_its_id_is() {
  let ids = [
    ("true", "True"),
    ("no", "False"),
    ("null", "None"),
    ("~", "None"),
    ("", "None"),
    ("0x10 # comment", "0x10"),
    ("1.5", "1.5"),
    ("2026-12-01", "2026-12-01"),
    ("[a]", ""),
    ("{a: b}", ""),
    ("*name", "name"),
    (">-\n    folded\n    id", "folded id"),
    ("'two\n    lines'", "two lines"),
  ];
  let missed: Vec<&str> = ids
    .into_iter()
    .filter(|(id, shown)| {
      let nodes = format!("- &name name\n- id: {id}\n  status: green\n  # see #311\n- id: next\n  status: green\n");
      let (code, stdout, stderr) = Tree::new(&[("311.yaml", &entry(&[]))], &nodes).run();
      assert_eq!(stderr, "", "{id}");
      let conflicts: Vec<&str> = stdout.lines().filter(|line| line.starts_with("  - ")).collect();
      (code, conflicts) != (Some(1), vec![format!("  - issue #311（sender）: {shown}").as_str()])
    })
    .map(|(id, _)| id)
    .collect();
  assert_eq!(missed, [""; 0]);
}

#[test]
fn gives_each_comment_to_the_node_that_it_stands_in() {
  let node = |id: &str, status: &str, comment: &str| format!("- id: {id}\n  status: {status}\n  # {comment}\n");
  let cases = [
    ("the first of two equal ids", node("a", "green", "#311") + &node("a", "green", "none"), 1),
    ("the second of two equal ids", node("a", "green", "none") + &node("a", "green", "#311"), 1),
    ("both of two equal ids", node("a", "green", "#311") + &node("a", "green", "#311"), 2),
    ("an unported node with the same id", node("a", "green", "none") + &node("a", "unported", "#311"), 0),
    ("two lists as ids", node("[a]", "green", "#311") + &node("[b]", "green", "none"), 1),
    ("below a nested list of ids", "- id: a\n  status: green\n  parts:\n  - id: b\n  # #311\n".to_owned(), 1),
    ("an id that is not the first key", "- status: green\n  id: a\n  # #311\n".to_owned(), 1),
    ("no id", "- status: green\n  # #311\n".to_owned(), 1),
    ("after the dash", node("a", "unported", "none") + "- # #311\n\n  id: b\n  status: green\n", 1),
    ("after the dash of an unported node", node("a", "green", "none") + "- # #311\n  id: b\n  status: open\n", 0),
    ("after a tag and an anchor", "- !!map &n # #311\n  id: a\n  status: green\n".to_owned(), 1),
    ("before the dash", node("a", "green", "none") + "# #311\n- id: b\n  status: unported\n", 1),
  ];
  for (place, nodes, expected) in cases {
    let (code, stdout, stderr) = Tree::new(&[("311.yaml", &entry(&[]))], &nodes).run();
    assert_eq!((code, stderr.as_str()), (Some(i32::from(expected > 0)), ""), "{place}: {stdout}");
    assert_eq!(stdout.matches("  - issue #311").count(), expected, "{place}: {stdout}");
  }
}

#[test]
fn rejects_a_single_file_and_a_missing_directory() {
  let tree = Tree::new(&[("311.yaml", &entry(&[]))], "");
  tree.write("docs/pekko-differences.md", "# legacy\n");
  assert!(tree.error().starts_with("旧単一ファイル `"));
  let (code, _, stderr) = run(tree.root.path(), &["--differences", "docs/pekko-differences.md"]);
  assert_eq!(code, Some(2));
  assert!(stderr.starts_with("ERROR 単一ファイル `docs/pekko-differences.md` は使えない"), "{stderr}");
  let (code, _, stderr) = run(tree.root.path(), &["--differences=docs//gone/"]);
  assert_eq!((code, stderr.as_str()), (Some(2), "ERROR 差の一覧ディレクトリが見つからない: docs/gone\n"));
}

#[test]
fn rejects_stray_files() {
  for name in ["notes.md", "README.en.md", "311.yml", "Upper.yaml", "-a.yaml", "a_b.yaml", "a.yaml/x", "README.md/x"] {
    let error = Tree::new(&[(name, "")], "").error();
    assert!(error.starts_with("差の一覧ディレクトリに不正なファイル"), "{name}: {error}");
    assert!(error.contains(name.trim_end_matches("/x")), "{name}: {error}");
  }
}

#[test]
fn rejects_an_entry_that_is_not_usable() {
  let with = |text: &str| format!("{}{text}\n", entry(&[]));
  let without_quotes = |line: &str| entry(&[]).replace("topic: 'sender'", line);
  let cases = [
    ("- a\n".to_owned(), "差エントリが YAML マッピングでない: "),
    (
      "category: a\ntopic: b\n".to_owned(),
      "不足=['current_behavior', 'issue', 'pekko_source', 'resolution_plan', 'status'], 余剰=[]",
    ),
    (with("other: x"), "不足=[], 余剰=['other']"),
    (with("topic: again"), "found duplicate key 'topic'"),
    (with("1: x"), "found non-string key 1"),
    (with("? [a]\n: x"), "found unhashable key"),
    (with("---\na: b"), "expected a single document"),
    (without_quotes("topic: 311"), "差エントリの `topic` は文字列でなければならない（"),
    (without_quotes("topic: 2026-12-01"), "）: date"),
    (without_quotes("topic: 2026-12-01 10:20:30"), "）: datetime"),
    (without_quotes("topic: no"), "）: bool"),
    (without_quotes("topic: 1:30"), "）: int"),
    (without_quotes("topic: 1.5"), "）: float"),
    (without_quotes("topic:"), "）: NoneType"),
    (without_quotes("topic: [a]"), "）: list"),
    (without_quotes("topic: {a: b}"), "）: dict"),
    (without_quotes("topic: a\tb"), "差エントリの YAML を読めない（"),
    (entry(&[("topic", "  ")]), "差エントリの `topic` が空: "),
    (entry(&[("status", "Closed（#385）")]), "解消済み（status='Closed（#385）'）の差エントリは残せない（"),
    (entry(&[LASTING[0], ("status", "closed")]), "該当 YAML ファイルを削除してください"),
    (entry(&[("status", "resolved")]), "状態が `open` でない（311.yaml, 状態='resolved'。"),
    (entry(&[("status", "it''s")]), "状態=\"it's\"。"),
    (entry(&[("issue", "311")]), "issue が `#N` 形式でない（311.yaml）: '311'"),
    (entry(&[("issue", "#311, #312")]), "issue が `#N` 形式でない"),
  ];
  for (text, expected) in cases {
    let error = Tree::new(&[("311.yaml", &text)], "").error();
    assert!(error.contains(expected), "{text}\n{error}");
  }
  // YAML 1.1 reads neither as a boolean or a number.
  assert_eq!(Tree::new(&[("311.yaml", &without_quotes("topic: y"))], "").run().0, Some(0));
  assert_eq!(Tree::new(&[("311.yaml", &without_quotes("topic: 08"))], "").run().0, Some(0));
}

#[test]
fn api_visible_takes_only_false_on_a_lasting_entry() {
  let cases = [(true, "false", Some(0)), (true, "no", Some(0)), (true, "true", Some(2)), (true, "'false'", Some(2))];
  let cases = cases.into_iter().chain([(true, "0", Some(2)), (true, "", Some(2)), (false, "false", Some(2))]);
  for (is_lasting, value, expected) in cases {
    let text = format!("{}api_visible: {value}\n", entry(if is_lasting { &LASTING } else { &[] }));
    let (code, _, stderr) = Tree::new(&[("311.yaml", &text)], "").run();
    assert_eq!(code, expected, "{value}: {stderr}");
    assert_eq!(stderr.contains("差エントリの `api_visible` は、残す差に `false` でだけ"), code == Some(2), "{stderr}");
  }
}

#[test]
fn rejects_two_open_entries_with_the_same_issue_and_topic() {
  let english = entry(&[("category", "Temporary (to be aligned)"), ("issue", "#0311")]);
  let error = Tree::new(&[("311-a.yaml", &entry(&[])), ("311-b.yaml", &english)], "").error();
  assert!(error.contains("同じ issue #311・話題が重複している（311-b.yaml。"), "{error}");
  let other_topic = entry(&[("topic", "other")]);
  assert_eq!(Tree::new(&[("311-a.yaml", &entry(&[])), ("311-b.yaml", &other_topic)], "").run().0, Some(0));
  let lasting = entry(&LASTING);
  assert_eq!(Tree::new(&[("311-a.yaml", &lasting), ("311-b.yaml", &lasting)], "").run().0, Some(0));
}

#[test]
fn rejects_a_ledger_without_nodes() {
  let tree = Tree::new(&[], "");
  for (text, expected) in [("nodes: {}\n", "台帳に nodes の一覧が無い: "), ("nodes: [\n", "台帳を読めない: ")]
  {
    tree.write("ledger/nodes.yaml", text);
    assert!(tree.error().starts_with(expected), "{text}");
  }
  let (code, _, stderr) = run(tree.root.path(), &["--ledger", "gone.yaml"]);
  assert_eq!(code, Some(2));
  assert!(stderr.starts_with("ERROR 台帳を読めない: "), "{stderr}");
}

#[test]
fn renders_the_entries_by_issue_number_and_file_name() {
  let second = entry(&[("issue", "#1511"), ("topic", "second | piped")]);
  let first = entry(&[("issue", "see #336"), LASTING[0], LASTING[1]]);
  let last = entry(&[("issue", "none"), LASTING[0], LASTING[1]]);
  let tree = Tree::new(&[("1511.yaml", &second), ("336.yaml", &first), ("0.yaml", &last)], "");
  let (code, stdout, stderr) = run(tree.root.path(), &["--render"]);
  assert_eq!((code, stderr.as_str()), (Some(0), ""));
  let expected = "\
| 区分 | 話題 | 原典の行（Pekko v2.0.0） | fraktor の今の振る舞い | issue | 戻す段・入る PR | 状態 |
|:---|:---|:---|:---|:---|:---|:---|
| 環境の違い（JVM 固有） | sender |  | current behavior | see #336 |  | — |
| 一時的（原典どおりに戻す） | second \\| piped |  | current behavior | #1511 |  | open |
| 環境の違い（JVM 固有） | sender |  | current behavior | none |  | — |
";
  assert_eq!(stdout, expected);
}

#[test]
fn rejects_wrong_arguments() {
  let usage = "usage: xtask pekko-differences [--differences DIR] [--ledger FILE] [--render]\n".to_owned();
  for args in [&["--ledger"][..], &["--other", "x"], &["extra"], &["--differences", "--render"]] {
    assert_eq!(run(Path::new("."), args), (Some(2), String::new(), usage.clone()), "{args:?}");
  }
}

#[test]
fn words_of_the_fields() {
  for category in
    ["一時的", "一時的でない", "temporary", "TEMPORARY: x", "Temporary (a)", "temporary（a）", "temporary\u{3000}x"]
  {
    assert!(is_temporary_category(&code_points(category)), "{category}");
  }
  for category in ["", "temp", "temporarily", "temporary.", "環境の違い（一時的）", "temporär"] {
    assert!(!is_temporary_category(&code_points(category)), "{category}");
  }
  let is_closed = |status| is_closed_status(&code_points(status));
  assert!(is_closed("CLOSED now") && is_closed("closedness") && !is_closed("not closed") && !is_closed("clos"));
  let is_open = |status| is_open_status(&code_points(status));
  assert!(is_open("open（x）") && !is_open("Open") && !is_open("—"));
  assert!(is_entry_name(b"1511.yaml") && is_entry_name(b"0-.yaml"));
  assert!(!is_entry_name(b".yaml") && !is_entry_name(b"a.b.yaml") && !is_entry_name("é.yaml".as_bytes()));
}

#[test]
fn trims_what_python_takes_for_white_space() {
  for point in '\0'..=char::MAX {
    let is_space = point.is_whitespace() || ('\u{1c}'..='\u{1f}').contains(&point);
    assert_eq!(strip(&format!("{point}a b{point}")) == "a b", is_space, "{point:?}");
  }
}

#[test]
fn numbers_of_issues() {
  let found = |text| {
    let numbers: BTreeSet<IssueNumber> = referenced_issues(&code_points(text)).into_iter().collect();
    numbers.iter().map(IssueNumber::to_string).collect::<Vec<_>>()
  };
  assert_eq!(found("は#12 (#3)issues/4, /issues/005 #３１１"), ["3", "4", "5", "12", "311"]);
  assert_eq!(found("x#1 _#2 3#4 xissues/5 # 6 #x #-7 Issues/8"), [""; 0]);
  assert_eq!(found("##9 #99999999999999999999999"), ["9", "99999999999999999999999"]);
  let exactly = |text| IssueNumber::exactly(&code_points(text)).map(|number| number.to_string());
  assert_eq!([exactly("#0311"), exactly("#311 "), exactly("##311"), exactly("#")], [
    Some("311".to_owned()),
    None,
    None,
    None
  ]);
  let key = |text| sort_key(&code_points(text));
  assert!(key("see #9 and #1") < key("#10") && key("#10") < key("none") && key("# #x #7") == key("#007"));
  assert_eq!(key("none").to_string(), i64::MAX.to_string());
}
