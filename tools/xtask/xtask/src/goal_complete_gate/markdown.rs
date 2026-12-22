// SPDX-License-Identifier: Apache-2.0
//! TAKT run-context discovery and goal-document Markdown parsing.

use std::{
  collections::BTreeSet,
  env, fs,
  path::{Component, Path, PathBuf},
};

use serde_json::Value as JsonValue;

/// Normalize a path lexically without requiring symlinks to exist (mirrors `os.path.abspath`).
pub fn lexical_abspath(path: &Path) -> Result<PathBuf, String> {
  let joined = if path.is_absolute() {
    path.to_path_buf()
  } else {
    env::current_dir().map_err(|err| format!("failed to read current directory: {err}"))?.join(path)
  };
  let mut out = PathBuf::new();
  for component in joined.components() {
    match component {
      | Component::Prefix(prefix) => out.push(prefix.as_os_str()),
      | Component::RootDir => out.push(component.as_os_str()),
      | Component::CurDir => (),
      | Component::ParentDir => {
        out.pop();
      },
      | Component::Normal(part) => out.push(part),
    }
  }
  Ok(out)
}

/// Return the 3rd ancestor of `response` iff its directory name is `"context"`.
pub fn context_directory(response: &str) -> Option<PathBuf> {
  let abs = lexical_abspath(Path::new(response)).ok()?;
  let base = abs.parent()?.parent()?.parent()?;
  if base.file_name().and_then(|n| n.to_str()) == Some("context") {
    Some(base.to_path_buf())
  } else {
    None
  }
}

/// Resolve the task text from `<context>/task/order.md` or fallback `<context>/../meta.json`.
pub fn task_text_for_goal(context: &Path) -> Result<String, String> {
  let order = context.join("task").join("order.md");
  if order.exists() {
    return fs::read_to_string(&order).map_err(|err| format!("order.md を読めない ({}): {err}", order.display()));
  }
  let meta = context.join("..").join("meta.json");
  if !meta.exists() {
    return Err(format!("order.md も meta.json も無い: {} / {}", order.display(), meta.display()));
  }
  let raw = fs::read_to_string(&meta).map_err(|err| format!("meta.json を読めない ({}): {err}", meta.display()))?;
  let parsed: JsonValue =
    serde_json::from_str(&raw).map_err(|err| format!("meta.json を読めない ({}): {err}", meta.display()))?;
  match parsed.get("task").and_then(JsonValue::as_str) {
    | Some(task) => Ok(task.to_owned()),
    | None => Err(format!("meta.json の task が文字列ではない: {}", meta.display())),
  }
}

fn is_word_char(ch: char) -> bool {
  ch.is_alphanumeric() || ch == '_'
}

fn is_goal_stem_byte(b: u8) -> bool {
  b.is_ascii_alphanumeric() || b == b'_' || b == b'-'
}

/// Find every `docs/goals/<stem>.md` reference respecting `GOAL_PATH` boundary rules.
pub fn goal_path_from_order(order_text: &str) -> Result<String, String> {
  const PREFIX: &str = "docs/goals/";
  let mut found = BTreeSet::new();
  let mut search_from = 0;
  while let Some(rel) = order_text[search_from..].find(PREFIX) {
    let start = search_from + rel;
    search_from = start + PREFIX.len();
    let prev_ok = order_text[..start].chars().next_back().is_none_or(|c| !is_word_char(c) && c != '.' && c != '-');
    if !prev_ok {
      continue;
    }
    let after_prefix = &order_text[start + PREFIX.len()..];
    let stem_len = after_prefix.bytes().take_while(|&b| is_goal_stem_byte(b)).count();
    if stem_len == 0 || !after_prefix[stem_len..].starts_with(".md") {
      continue;
    }
    let end = start + PREFIX.len() + stem_len + 3;
    let next_ok = order_text[end..].chars().next().is_none_or(|c| !is_word_char(c) && c != '.' && c != '/' && c != '-');
    if next_ok {
      found.insert(order_text[start..end].to_owned());
    }
  }
  if found.len() != 1 {
    let list: Vec<String> = found.into_iter().collect();
    return Err(format!("タスク文書のゴール文書パスが {} 件: {:?}", list.len(), list));
  }
  Ok(found.into_iter().next().unwrap_or_default())
}

/// Extract `G0<alnum+>` from the first line only (`^# (?:ゴール|Goal) (G0[a-zA-Z0-9]+)[：:]`).
pub fn goal_id_from_document(text: &str) -> Result<String, String> {
  let Some(first_line) = text.lines().next() else {
    return Err("ゴール文書が空".to_owned());
  };
  let rest = first_line.strip_prefix("# ゴール ").or_else(|| first_line.strip_prefix("# Goal "));
  let Some(rest) = rest else {
    return Err(format!("ゴール文書の1行目から ID を取れない: {first_line:?}"));
  };
  let Some(after_g0) = rest.strip_prefix("G0") else {
    return Err(format!("ゴール文書の1行目から ID を取れない: {first_line:?}"));
  };
  let suffix_len = after_g0.bytes().take_while(u8::is_ascii_alphanumeric).count();
  let after_id = &after_g0[suffix_len..];
  if suffix_len == 0 || !(after_id.starts_with('：') || after_id.starts_with(':')) {
    return Err(format!("ゴール文書の1行目から ID を取れない: {first_line:?}"));
  }
  Ok(format!("G0{}", &after_g0[..suffix_len]))
}

fn parse_fence_open(line: &str) -> Option<(char, usize)> {
  let leading_spaces = line.bytes().take_while(|&b| b == b' ').count();
  if leading_spaces > 3 {
    return None;
  }
  let rest = &line[leading_spaces..];
  let first = rest.as_bytes().first().copied()?;
  if first != b'`' && first != b'~' {
    return None;
  }
  let run_len = rest.bytes().take_while(|&b| b == first).count();
  if run_len < 3 {
    return None;
  }
  let info = &rest[run_len..];
  if first == b'`' && info.contains('`') {
    return None;
  }
  Some((first as char, run_len))
}

fn is_fence_close(line: &str, ch: char, min_len: usize) -> bool {
  let leading_spaces = line.bytes().take_while(|&b| b == b' ').count();
  if leading_spaces > 3 {
    return false;
  }
  let rest = &line[leading_spaces..];
  let fence_byte = ch as u8;
  let run_len = rest.bytes().take_while(|&b| b == fence_byte).count();
  if run_len < min_len {
    return false;
  }
  rest[run_len..].bytes().all(|b| b == b' ' || b == b'\t')
}

/// Replace CommonMark fenced code block lines (backticks or tildes) with empty lines.
pub fn blank_fenced_lines<'a>(lines: impl IntoIterator<Item = &'a str>) -> Vec<&'a str> {
  let mut result = Vec::new();
  let mut active_fence: Option<(char, usize)> = None;
  for line in lines {
    if let Some((ch, min_len)) = active_fence {
      if is_fence_close(line, ch, min_len) {
        active_fence = None;
      }
      result.push("");
    } else if let Some(fence) = parse_fence_open(line) {
      active_fence = Some(fence);
      result.push("");
    } else {
      result.push(line);
    }
  }
  result
}

fn is_target_section_heading(line: &str) -> bool {
  if line.starts_with("## 対象ノード") {
    return true;
  }
  if let Some(after) = line.strip_prefix("## Target Nodes") {
    return after.is_empty()
      || after.starts_with('（')
      || after.starts_with('(')
      || after.chars().next().is_some_and(char::is_whitespace);
  }
  false
}

fn is_table_separator_cell(cell: &str) -> bool {
  let inner = cell.strip_prefix(':').unwrap_or(cell);
  let inner = inner.strip_suffix(':').unwrap_or(inner);
  inner.len() >= 3 && inner.bytes().all(|b| b == b'-')
}

fn extract_backtick_id(cell: &str) -> Option<&str> {
  let start = cell.find('`')?;
  let rest = &cell[start + 1..];
  let end = rest.find('`')?;
  if end == 0 {
    return None;
  }
  Some(&rest[..end])
}

/// Extract node IDs from the `id` column of the first Markdown table under `## 対象ノード` / `##
/// Target Nodes`.
pub fn table_ids_from_document(text: &str) -> Result<Vec<String>, String> {
  let lines = blank_fenced_lines(text.lines());
  let Some(start) = lines.iter().position(|line| is_target_section_heading(line)) else {
    return Err("対象ノードの節が無い".to_owned());
  };
  let section_tail = &lines[start + 1..];
  let section_end = section_tail.iter().position(|line| line.starts_with("## ")).unwrap_or(section_tail.len());
  let section = &section_tail[..section_end];

  let mut header: Option<Vec<&str>> = None;
  let mut ids = Vec::new();
  let mut started = false;
  for line in section {
    if !line.starts_with('|') {
      if started {
        break;
      }
      continue;
    }
    started = true;
    let cells: Vec<&str> = line.trim().trim_matches('|').split('|').map(str::trim).collect();
    let Some(ref cols) = header else {
      header = Some(cells);
      continue;
    };
    if cells.iter().all(|cell| is_table_separator_cell(cell)) {
      continue;
    }
    let Some(index) = cols.iter().position(|&col| col == "id") else {
      return Err("対象ノードの表に id 列が無い".to_owned());
    };
    let Some(&cell) = cells.get(index) else {
      return Err(format!("対象ノードの表に id 列が欠けた行がある: {:?}", line.trim()));
    };
    let Some(id) = extract_backtick_id(cell) else {
      return Err(format!("表の id 列からパスを読めない: {cell:?}"));
    };
    ids.push(id.to_owned());
  }
  if header.is_none() {
    return Err("対象ノードの表が無い".to_owned());
  }
  if ids.is_empty() {
    return Err("対象ノードの表に行が無い".to_owned());
  }
  Ok(ids)
}
