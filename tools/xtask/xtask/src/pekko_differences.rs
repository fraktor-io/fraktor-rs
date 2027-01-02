// SPDX-License-Identifier: Apache-2.0
//! `xtask pekko-differences`: no ported node of the ledger refers to an open temporary difference
//! from Pekko, and every entry of `docs/pekko-differences/` is usable (#1827, #2164).
//! The decisions are `check_domain::pekko_differences`.

use std::{
  collections::BTreeSet,
  fs,
  path::{Component, Path, PathBuf},
  process::ExitCode,
};

use check_domain::pekko_differences::{
  child_verdict, code_points, exit_code, field_fault, is_closed_status, is_conflict, is_entry_name, is_open_status,
  is_temporary_category, place_fault, referenced_issues, run_verdict, sort_key, standing_fault, strip, temporary_fault,
  ApiVisible, ChildVerdict, Field, FieldFault, FieldState, Fields, IssueNumber, Place, PlaceFault, StandingFault,
  Temporary, TemporaryFault,
};

use self::yaml::{Keys, Node, Scalar};

mod yaml;

const USAGE: &str = "usage: xtask pekko-differences [--differences DIR] [--ledger FILE] [--render]";
const DIFFERENCES: &str = "docs/pekko-differences";
const LEDGER: &str = "ledger/nodes.yaml";
const READMES: [&str; 2] = ["README.md", "README.ja.md"];
const PORTED_STATUS: &str = "green";
const API_VISIBLE: &str = "api_visible";
/// The keys of an entry, in the order of the table that `--render` prints.
const COLUMNS: [(Field, &str, &str); 7] = [
  (Field::Category, "category", "区分"),
  (Field::Topic, "topic", "話題"),
  (Field::PekkoSource, "pekko_source", "原典の行（Pekko v2.0.0）"),
  (Field::CurrentBehavior, "current_behavior", "fraktor の今の振る舞い"),
  (Field::Issue, "issue", "issue"),
  (Field::ResolutionPlan, "resolution_plan", "戻す段・入る PR"),
  (Field::Status, "status", "状態"),
];

#[derive(Debug)]
struct Entry {
  file:   String,
  /// In the order of `COLUMNS`.
  values: [String; 7],
}

impl Entry {
  fn value(&self, field: Field) -> &str {
    let column = COLUMNS.iter().zip(&self.values).find(|((name, ..), _)| *name == field);
    column.map_or("", |(_, value)| value)
  }

  fn points(&self, field: Field) -> Vec<u32> {
    code_points(self.value(field))
  }
}

/// An issue and the topic of the open temporary difference that it removes.
type Open = (IssueNumber, String);

#[derive(Debug, PartialEq, Eq)]
struct Options {
  differences: PathBuf,
  ledger:      PathBuf,
  renders:     bool,
}

fn key_name(field: Field) -> &'static str {
  COLUMNS.iter().find(|(name, ..)| *name == field).map_or("", |(_, key, _)| key)
}

fn check_place(differences: &Path) -> Result<(), String> {
  let legacy = differences.with_extension("md");
  let place =
    Place { is_file: differences.is_file(), has_legacy: legacy.exists(), is_directory: differences.is_dir() };
  match place_fault(place) {
    | None => Ok(()),
    | Some(PlaceFault::SingleFile) => Err(format!(
      "単一ファイル `{}` は使えない。`docs/pekko-differences/<issue>-<slug>.yaml` \
       に1件1ファイルで配置してください（#1827）",
      differences.display()
    )),
    | Some(PlaceFault::Legacy) => Err(format!(
      "旧単一ファイル `{}` は廃止済みのため置けない。`docs/pekko-differences/<issue>-<slug>.yaml` \
       に1件1ファイルで書いて削除してください（#1827）",
      legacy.display()
    )),
    | Some(PlaceFault::Missing) => Err(format!("差の一覧ディレクトリが見つからない: {}", differences.display())),
  }
}

/// The text in quotes, as `repr` of Python writes it: a line break or another character that nobody
/// sees is escaped.
fn quoted(text: &str) -> String {
  let quote = if text.contains('\'') && !text.contains('"') { '"' } else { '\'' };
  let mut shown = String::from(quote);
  for character in text.chars() {
    match character {
      | '\n' => shown.push_str("\\n"),
      | '\r' => shown.push_str("\\r"),
      | '\t' => shown.push_str("\\t"),
      | '\\' => shown.push_str("\\\\"),
      | _ if character == quote => shown.extend(['\\', quote]),
      | _ if character != ' ' && (character.is_control() || character.is_whitespace()) => {
        let code = u32::from(character);
        shown.push_str(&if code < 0x100 { format!("\\x{code:02x}") } else { format!("\\u{code:04x}") });
      },
      | _ => shown.push(character),
    }
  }
  shown.push(quote);
  shown
}

fn quoted_list(names: &[&str]) -> String {
  format!("[{}]", names.iter().map(|name| quoted(name)).collect::<Vec<_>>().join(", "))
}

fn check_keys(path: &Path, document: &Node) -> Result<(), String> {
  let expected: BTreeSet<&str> = COLUMNS.iter().map(|(_, key, _)| *key).collect();
  let keys: BTreeSet<&str> =
    document.as_map().unwrap_or_default().iter().filter_map(|(key, _)| key.as_text()).collect();
  let missing: Vec<&str> = expected.difference(&keys).copied().collect();
  let extra: Vec<&str> = keys.difference(&expected).copied().filter(|key| *key != API_VISIBLE).collect();
  if missing.is_empty() && extra.is_empty() {
    return Ok(());
  }
  let (missing, extra) = (quoted_list(&missing), quoted_list(&extra));
  Err(format!("差エントリのキーが不正（{}）: 不足={missing}, 余剰={extra}", path.display()))
}

fn parse_entry(path: &Path, text: &str) -> Result<Entry, String> {
  let shown = path.display();
  let document =
    yaml::parse(text, Keys::UniqueTexts).map_err(|err| format!("差エントリの YAML を読めない（{shown}）: {err}"))?;
  if document.as_map().is_none() {
    return Err(format!("差エントリが YAML マッピングでない: {shown}"));
  }
  check_keys(path, &document)?;

  let state = |key| match document.get(key).and_then(Node::as_text) {
    | None => FieldState::NotText,
    | Some(text) if strip(text).is_empty() => FieldState::Blank,
    | Some(_) => FieldState::Filled,
  };
  match field_fault(Fields {
    category:         state("category"),
    topic:            state("topic"),
    pekko_source:     state("pekko_source"),
    current_behavior: state("current_behavior"),
    issue:            state("issue"),
    resolution_plan:  state("resolution_plan"),
    status:           state("status"),
  }) {
    | None => {},
    | Some(FieldFault::NotText(field)) => {
      let key = key_name(field);
      let kind = document.get(key).map_or("", Node::type_name);
      return Err(format!("差エントリの `{key}` は文字列でなければならない（{shown}）: {kind}"));
    },
    | Some(FieldFault::Blank(field)) => return Err(format!("差エントリの `{}` が空: {shown}", key_name(field))),
  }

  let entry = Entry {
    file:   path.file_name().unwrap_or_default().to_string_lossy().into_owned(),
    values: COLUMNS.map(|(_, key, _)| strip(document.get(key).and_then(Node::as_text).unwrap_or_default()).to_owned()),
  };
  let api_visible = match document.get(API_VISIBLE) {
    | None => ApiVisible::Absent,
    | Some(Node::Scalar(Scalar::Bool(false), _)) => ApiVisible::False,
    | Some(_) => ApiVisible::Other,
  };
  let status = entry.value(Field::Status);
  let is_temporary = is_temporary_category(&entry.points(Field::Category));
  match standing_fault(is_closed_status(&code_points(status)), is_temporary, api_visible) {
    | None => Ok(entry),
    | Some(StandingFault::Closed) => Err(format!(
      "解消済み（status={}）の差エントリは残せない（{shown}）。履歴は Git に任せ、該当 YAML \
       ファイルを削除してください（#1827）",
      quoted(status)
    )),
    | Some(StandingFault::ApiVisible) => Err(format!(
      "差エントリの `{API_VISIBLE}` は、残す差に `false` でだけ付けられる（{shown}）。公開 API \
       から見える差と一時的なずれには、このキーを書かないでください"
    )),
  }
}

/// Reads every entry, in the order of the issue numbers and then of the file names.
fn load_entries(differences: &Path) -> Result<Vec<Entry>, String> {
  check_place(differences)?;
  let unreadable = |err| format!("差の一覧ディレクトリを読めない（{}）: {err}", differences.display());
  let children = fs::read_dir(differences).map_err(unreadable)?;
  let mut children =
    children.map(|child| child.map(|child| child.path())).collect::<Result<Vec<_>, _>>().map_err(unreadable)?;
  children.sort();
  let mut entries = Vec::new();
  for child in children {
    let name = child.file_name().unwrap_or_default();
    let is_readme = READMES.iter().any(|readme| name == *readme);
    match child_verdict(child.is_file(), is_readme, is_entry_name(name.as_encoded_bytes())) {
      | ChildVerdict::Skipped => {},
      | ChildVerdict::Stray => {
        return Err(format!(
          "差の一覧ディレクトリに不正なファイルまたはディレクトリがある: {}（`README.md`、`README.ja.md`、\
           `[a-z0-9][a-z0-9-]*.yaml` のみ許可）",
          child.display()
        ))
      },
      | ChildVerdict::Entry => {
        let text =
          fs::read_to_string(&child).map_err(|err| format!("差エントリを読めない（{}）: {err}", child.display()))?;
        entries.push(parse_entry(&child, &text)?);
      },
    }
  }
  entries.sort_by_cached_key(|entry| (sort_key(&entry.points(Field::Issue)), entry.file.clone()));
  Ok(entries)
}

/// The open temporary differences. An entry of this category that cannot be used is an error.
fn open_differences(entries: &[Entry]) -> Result<Vec<Open>, String> {
  let mut open: Vec<Open> = Vec::new();
  for entry in entries.iter().filter(|entry| is_temporary_category(&entry.points(Field::Category))) {
    let (file, issue, status) = (&entry.file, entry.value(Field::Issue), entry.value(Field::Status));
    let difference =
      IssueNumber::exactly(&code_points(issue)).map(|number| (number, entry.value(Field::Topic).to_owned()));
    let fault = temporary_fault(Temporary {
      is_open:     is_open_status(&code_points(status)),
      names_issue: difference.is_some(),
      is_repeated: difference.as_ref().is_some_and(|difference| open.contains(difference)),
    });
    match fault {
      | None => open.extend(difference),
      | Some(TemporaryFault::NotOpen) => {
        return Err(format!(
          "「一時的」のエントリの状態が `open` でない（{file}, 状態={}。未解消なら `open` にし、解消済みなら YAML \
           ファイルを削除してください）",
          quoted(status)
        ))
      },
      | Some(TemporaryFault::Issue) => {
        return Err(format!("「一時的」のエントリの issue が `#N` 形式でない（{file}）: {}", quoted(issue)))
      },
      | Some(TemporaryFault::Repeated) => {
        let number = difference.map(|(number, _)| number.to_string()).unwrap_or_default();
        return Err(format!(
          "「一時的」の未解決エントリに同じ issue #{number}・話題が重複している（{file}\
           。1ファイルに統合するか、解消済みなら該当 YAML ファイルを削除してください）"
        ));
      },
    }
  }
  Ok(open)
}

fn render(entries: &[Entry]) -> String {
  let row = |cells: Vec<String>| format!("| {} |\n", cells.join(" | "));
  let mut table = row(COLUMNS.iter().map(|(_, _, title)| (*title).to_owned()).collect());
  table.push_str(&format!("|{}|\n", [":---"; COLUMNS.len()].join("|")));
  for entry in entries {
    table.push_str(&row(entry.values.iter().map(|value| value.replace('\n', " ").replace('|', "\\|")).collect()));
  }
  table
}

/// A node of the ledger and its raw text. YAML drops a comment, so `reason: see #311` loses its
/// reference.
struct LedgerNode<'a> {
  node: Node,
  raw:  &'a str,
}

/// Where the raw text of an item starts: at its `-` when only comments, a tag and an anchor stand
/// between. `from` is the start of the item before it.
fn raw_start(text: &str, from: usize, item: usize) -> usize {
  let gap = &text[from..item];
  let is_dash = |at: usize| {
    let before = gap[..at].rsplit('\n').next().unwrap_or_default();
    let mut after =
      gap[at + 1..].lines().map(|line| line.split_whitespace().find(|word| !word.starts_with(['&', '!'])));
    before.trim().is_empty() && after.all(|word| word.is_none_or(|word| word.starts_with('#')))
  };
  gap.rmatch_indices('-').map(|(at, _)| at).find(|at| is_dash(*at)).map_or(item, |at| from + at)
}

/// The nodes by their place in the text, because an id may be missing, repeated or of any type.
fn load_nodes<'a>(path: &Path, text: &'a str) -> Result<Vec<LedgerNode<'a>>, String> {
  let document = yaml::parse(text, Keys::Any).map_err(|err| format!("台帳を読めない: {err}"))?;
  let Some(Node::List(items)) = document.get("nodes") else {
    return Err(format!("台帳に nodes の一覧が無い: {}", path.display()));
  };
  let mut nodes = Vec::new();
  let mut end = text.len();
  for (index, (item, node)) in items.iter().enumerate().rev() {
    let from = index.checked_sub(1).map_or(0, |before| items[before].0);
    let start = raw_start(text, from, *item);
    if node.as_map().is_some() {
      nodes.push(LedgerNode { node: node.clone(), raw: &text[start..end] });
    }
    end = start;
  }
  Ok(nodes)
}

fn is_ported(ledger: &LedgerNode<'_>) -> bool {
  ledger.node.get("status").and_then(Node::as_text) == Some(PORTED_STATUS)
}

fn find_conflicts(open: &[Open], nodes: &[LedgerNode<'_>]) -> Vec<(IssueNumber, String, String)> {
  let mut conflicts = Vec::new();
  for ledger in nodes.iter().filter(|ledger| is_ported(ledger)) {
    let id = ledger.node.get("id").map(Node::shown).unwrap_or_default();
    let texts = ledger.node.texts().into_iter().chain([ledger.raw]);
    let issues: BTreeSet<IssueNumber> = texts.flat_map(|text| referenced_issues(&code_points(text))).collect();
    for (issue, topic) in open {
      if is_conflict(is_ported(ledger), issues.contains(issue)) {
        conflicts.push((issue.clone(), topic.clone(), id.clone()));
      }
    }
  }
  conflicts.sort();
  conflicts
}

/// Compares the two and prints the result. Returns the number of conflicts.
fn compare(differences: &Path, ledger: &Path) -> Result<usize, String> {
  let open = open_differences(&load_entries(differences)?)?;
  let text = fs::read_to_string(ledger).map_err(|err| format!("台帳を読めない: {err}"))?;
  let nodes = load_nodes(ledger, &text)?;
  let ported = nodes.iter().filter(|node| is_ported(node)).count();
  let conflicts = find_conflicts(&open, &nodes);

  println!("差の一覧（{}）の一時的なずれ: {} 件", differences.display(), open.len());
  let total = nodes.len();
  println!("台帳（{}）のノード: {total} 件（うち移植済み status: {PORTED_STATUS}: {ported} 件）", ledger.display());
  if conflicts.is_empty() {
    println!("食い違い: 0 件");
    return Ok(0);
  }
  println!("食い違い: {} 件（移植済みのノードが一時的なずれの issue を参照している）", conflicts.len());
  for (issue, topic, id) in &conflicts {
    println!("  - issue #{issue}（{topic}）: {id}");
  }
  println!(
    "  hint: 差異を解消済みなら該当の docs/pekko-differences/<file>.yaml を削除し、未解消なら ledger/nodes.yaml の \
     status / 参照を見直してください。再確認: cargo run --locked --manifest-path tools/xtask/Cargo.toml -p xtask -- \
     pekko-differences"
  );
  Ok(conflicts.len())
}

/// The path as `pathlib` shows it, without `.` parts and doubled slashes.
fn plain_path(path: &str) -> PathBuf {
  let plain: PathBuf = Path::new(path).components().filter(|part| *part != Component::CurDir).collect();
  if plain.as_os_str().is_empty() {
    PathBuf::from(".")
  } else {
    plain
  }
}

fn parse_args(args: &[String], root: &Path) -> Option<Options> {
  let mut options = Options { differences: root.join(DIFFERENCES), ledger: root.join(LEDGER), renders: false };
  let mut args = args.iter().map(String::as_str);
  while let Some(arg) = args.next() {
    if arg == "--render" {
      options.renders = true;
      continue;
    }
    let (flag, value) = match arg.split_once('=') {
      | Some((flag, value)) => (flag, value),
      | None => (arg, args.next().filter(|value| !value.starts_with('-'))?),
    };
    match flag {
      | "--differences" => options.differences = plain_path(value),
      | "--ledger" => options.ledger = plain_path(value),
      | _ => return None,
    }
  }
  Some(options)
}

/// Exits 0 without a conflict, 1 with one, and 2 when an input or an argument cannot be used.
pub(crate) fn execute(args: &[String]) -> ExitCode {
  let root = fs::canonicalize(".").unwrap_or_else(|_| PathBuf::from("."));
  let Some(Options { differences, ledger, renders }) = parse_args(args, &root) else {
    eprintln!("{USAGE}");
    return ExitCode::from(2);
  };
  let conflicts = if renders {
    load_entries(&differences).map(|entries| {
      print!("{}", render(&entries));
      0
    })
  } else {
    compare(&differences, &ledger)
  };
  if let Err(err) = &conflicts {
    eprintln!("ERROR {err}");
  }
  ExitCode::from(exit_code(run_verdict(conflicts.ok())))
}
