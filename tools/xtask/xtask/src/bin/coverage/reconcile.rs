// SPDX-License-Identifier: Apache-2.0
//! Cross-check LLVM's function summaries and physical source lines separately.
#[cfg(test)]
#[path = "reconcile_test.rs"]
mod tests;

use proc_macro2::{TokenStream, TokenTree};
use rustc_demangle::demangle;
use std::{
  cell::RefCell,
  collections::{BTreeMap, BTreeSet},
  fs, io,
  path::{Path, PathBuf},
};

type Lines = BTreeMap<usize, bool>;

pub(super) fn source(record: &str) -> &str {
  let mut sources = record.lines().filter_map(|s| s.strip_prefix("SF:"));
  let path = sources.next().expect("missing SF");
  assert!(sources.next().is_none() && !path.is_empty(), "invalid SF: {path}");
  path
}

fn summaries(input: &str) -> BTreeMap<&str, (usize, usize)> {
  let mut result = BTreeMap::new();
  for record in records(input) {
    let file = source(record);
    let totals = totals(record);
    assert!(result.insert(file, totals).is_none(), "duplicate summary: {file}");
  }
  result
}

pub(super) fn records(input: &str) -> impl Iterator<Item = &str> {
  input.trim_end().strip_suffix("end_of_record").expect("incomplete LCOV").split("end_of_record\n")
}

fn field(record: &str, prefix: &str) -> usize {
  let mut values = record.lines().filter_map(|s| s.strip_prefix(prefix));
  let n = values.next().unwrap_or_else(|| panic!("{}: {prefix}<missing>", source(record)));
  assert!(
    !n.is_empty() && values.next().is_none() && n.bytes().all(|b| b.is_ascii_digit()),
    "{}: {prefix}{n:.120} (invalid or duplicate)",
    source(record)
  );
  n.parse().unwrap_or_else(|_| panic!("{}: {prefix}{n:.120} (overflow)", source(record)))
}
fn totals(record: &str) -> (usize, usize) {
  let (found, hit) = (field(record, "LF:"), field(record, "LH:"));
  assert!(hit <= found, "LH exceeds LF in {}", source(record));
  (found, hit)
}

fn decimal(value: &str) -> &str {
  assert!(!value.is_empty() && value.bytes().all(|b| b.is_ascii_digit()), "invalid unsigned integer: {value}");
  value
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Count {
  Zero,
  Hit,
  Wrapped,
}

// The file view is rendered with binary counters.
fn binary(count: &str) -> Option<Count> {
  match count {
    | "0" => Some(Count::Zero),
    | "1" => Some(Count::Hit),
    | _ => None,
  }
}

// The function view keeps real counts so wrapped ones stay visible. LLVM
// abbreviates large counts with a decimal suffix, as in `1.01k` or `18.4E`.
fn measured(count: &str) -> Option<Count> {
  let digits = count.trim_end_matches(char::is_alphabetic);
  let scale = match &count[digits.len()..] {
    | "" => 0,
    | "k" => 1,
    | "M" => 2,
    | "G" => 3,
    | "T" => 4,
    | "P" => 5,
    | "E" => 6,
    | _ => return None,
  };
  let (whole, fraction) = digits.split_once('.').unwrap_or((digits, ""));
  if whole.is_empty() || !whole.bytes().chain(fraction.bytes()).all(|b| b.is_ascii_digit()) {
    return None;
  }
  Some(if coverage_domain::wrapped(3 * scale) {
    Count::Wrapped
  } else if count == "0" {
    Count::Zero
  } else {
    Count::Hit
  })
}

// LLVM right-aligns line numbers to five columns, so a nested row has no space
// after the gutter from line 10000 on. Any other text there is malformed.
fn nested(row: &str) -> bool {
  row.strip_prefix("  |").is_some_and(|body| {
    body.starts_with(' ')
      || body.split_once('|').is_some_and(|(label, _)| label.len() == 5 && label.bytes().all(|b| b.is_ascii_digit()))
  })
}

fn counted_lines(file: &str, view: &str, parse: fn(&str) -> Option<Count>) -> BTreeMap<usize, Count> {
  let mut lines = BTreeMap::new();
  let mut previous = 0;
  for row in view.lines() {
    if nested(row) {
      continue;
    }
    let row = row.trim_start();
    if !row.contains('|') && !row.starts_with(|c: char| c.is_ascii_digit()) {
      continue;
    }
    let mut cells = row.splitn(3, '|');
    let (Some(label), Some(count), Some(_)) = (cells.next(), cells.next(), cells.next()) else {
      panic!("{file}: {row:.120} (truncated source row)");
    };
    let label = label.trim();
    let number = label
      .parse::<usize>()
      .ok()
      .filter(|&n| n > previous && label.bytes().all(|b| b.is_ascii_digit()))
      .unwrap_or_else(|| panic!("{file}: {row:.120} (invalid or unordered line)"));
    previous = number;
    let count = match count.trim() {
      | "" => continue,
      | count => parse(count).unwrap_or_else(|| panic!("{file}: {row:.120} (invalid counter)")),
    };
    lines.insert(number, count);
  }
  lines
}

fn physical_lines(file: &str, view: &str) -> Lines {
  counted_lines(file, view, binary).into_iter().map(|(number, count)| (number, count != Count::Zero)).collect()
}

fn instantiations(view: &str) -> impl Iterator<Item = &str> {
  view.lines().filter_map(|row| {
    let body = row.strip_prefix("  | ")?;
    body
      .strip_prefix("Unexecuted instantiation: ")
      .or_else(|| body.strip_suffix(':').filter(|header| !header.contains('|')))
  })
}

pub(super) fn da_fields(da: &str) -> (usize, bool) {
  // The LLVM exporter used here emits exactly a line number and a count.
  let (line, count) = da.split_once(',').expect("missing DA count");
  (decimal(line).parse().expect("invalid DA line"), decimal(count).parse::<u64>().expect("invalid DA count") > 0)
}

fn verify(record: &str, view: &str, functions: &str, summary: (usize, usize)) -> (usize, usize) {
  let file = source(record);
  let declared = totals(record);
  assert_eq!(declared, summary, "LLVM summary mismatch: {file}");
  let mut lines = physical_lines(file, view);
  let found = lines.len();
  let hit = lines.values().filter(|&&covered| covered).count();
  if declared != (found, hit) {
    eprintln!("{file}: LLVM LF/LH {declared:?}, physical LF/LH ({found}, {hit})");
  }
  assert!((declared.0 == 0) == lines.is_empty(), "declared and physical line presence disagree: {file}");
  assert_eq!(function_counts(record, view, functions, &lines), declared, "unexplained line totals: {file}");
  for da in record.lines().filter_map(|s| s.strip_prefix("DA:")) {
    let (number, covered) = da_fields(da);
    assert_eq!(lines.remove(&number), Some(covered), "DA mismatch: {file}:{number}");
  }
  assert!(lines.is_empty(), "missing DA: {file}:{:?}", lines.first_key_value());
  (found, hit)
}

fn reconcile(raw: &str, summary: &str, read_view: impl Fn(&str) -> io::Result<(String, String)>) -> io::Result<String> {
  let mut remaining = summaries(summary);
  let mut output = String::new();
  for record in records(raw) {
    let file = source(record);
    let expected = remaining.remove(file).unwrap_or_else(|| panic!("duplicate or unexpected SF: {file}"));
    let (view, functions) = read_view(file)?;
    let (found, hit) = verify(record, &view, &functions, expected);
    for line in record.lines() {
      if !line.starts_with("LF:") && !line.starts_with("LH:") {
        output.push_str(line);
        output.push('\n');
      }
    }
    output.push_str(&format!("LF:{found}\nLH:{hit}\nend_of_record\n"));
  }
  assert!(remaining.is_empty(), "missing SF: {:?}", remaining.keys().next());
  Ok(output)
}

#[derive(PartialEq, Eq, PartialOrd, Ord)]
enum Group {
  Single(usize),
  Instantiations(Vec<usize>, String, Option<usize>),
}

/// The column of the closure or the function `name`, when `source` declares no other
/// one of its kind. A name without a closure is that of a function.
fn sole_declaration(name: &str, source: &str) -> Option<usize> {
  let (mark, marks) = match name.rsplit_once("::{closure#") {
    | Some((_, "0}")) => ("|", 2),
    | Some(_) => return None,
    | None => ("fn ", 1),
  };
  source.find(mark).filter(|_| source.matches(mark).count() == marks)
}

fn parent_path(name: &str, source: &str) -> (String, Option<usize>) {
  // LLVM also groups plain names generated at the same macro definition.
  if !name.contains('<') && !name.contains("::{closure#") {
    return (String::new(), None);
  }
  // The leading '<' is retained, so depth zero inside it is the outer Self/trait boundary.
  const AS: &str = " as ";
  let mut outer = name.starts_with('<');
  let mut trait_start = None;
  let mut column = None;
  let mut path = String::new();
  let mut depth = 0;
  let mut previous = None;
  for (i, ch) in name.char_indices() {
    if outer && depth == 0 {
      if name[i..].starts_with(AS) {
        trait_start = Some((path.len() + AS.len(), i));
      } else if ch == '>' && previous != Some('-') {
        if let Some((start, split)) = trait_start.filter(|_| name[i..].starts_with(">::")) {
          column = method_column(source, &name[1..split], &name[split + AS.len()..i], &name[i + 3..]);
          path.replace_range(1..start, "");
        }
        outer = false;
      }
    }
    match ch {
      | '<' if previous.is_some() => depth += 1,
      | '>' if depth > 0 && previous != Some('-') => depth -= 1,
      | _ if depth == 0 => path.push(ch),
      | _ => {},
    }
    previous = Some(ch);
  }
  (path, column)
}

// Preserve byte offsets while hiding example declarations from the header search.
fn declaration_source(source: &str) -> String {
  let bytes = source.as_bytes();
  let mut code = bytes.to_vec();
  let mut i = 0;
  while i < bytes.len() {
    let start = i;
    match &bytes[i..] {
      | [b'/', b'/', ..] => i = bytes.len(),
      | [b'/', b'*', ..] => {
        i += 2;
        let mut depth = 1;
        while depth > 0 && i < bytes.len() {
          match &bytes[i..] {
            | [b'/', b'*', ..] => {
              depth += 1;
              i += 2;
            },
            | [b'*', b'/', ..] => {
              depth -= 1;
              i += 2;
            },
            | _ => i += 1,
          }
        }
      },
      | [b'"', ..] => {
        let prefix = source[..i].trim_end_matches('#');
        let hashes = &bytes[prefix.len()..i];
        let raw = prefix.ends_with('r');
        i += 1;
        while i < bytes.len() {
          let ch = bytes[i];
          i += 1;
          if ch == b'"' && (!raw || bytes[i..].starts_with(hashes)) {
            if raw {
              i += hashes.len();
            }
            break;
          }
          if !raw && ch == b'\\' && i < bytes.len() {
            i += 1;
          }
        }
      },
      | [b'\'', b'\\', _, b'\'', ..] => i += 4,
      | [b'\'', _, b'\'', ..] => i += 3,
      | _ => {
        i += 1;
        continue;
      },
    }
    code[start..i].fill(b' ');
  }
  String::from_utf8(code).expect("masked complete source tokens")
}

// LLVM groups by definition position. The text view omits columns, but for
// adjacent impls we can recover the method offset from their literal headers.
// A repeated expansion of a single macro body still has only one definition.
fn method_column(source: &str, receiver: &str, trait_name: &str, tail: &str) -> Option<usize> {
  source.matches("fn ").nth(1)?;
  let source = declaration_source(source);
  source.matches("fn ").nth(1)?;
  let method = tail.split("::").next()?;
  let mut matches = source.match_indices("fn ").filter_map(|(offset, _)| {
    let declared = source[offset + 3..].split(['(', '<', ' ']).next()?;
    let (header, modifiers) = source[..offset].rsplit_once('{')?;
    if declared != method || !modifiers.trim().is_empty() {
      return None;
    }
    let (prefix, target) = header.rsplit_once(" for ")?;
    let (_, implementation) = prefix.rsplit_once("impl")?;
    let implementation = implementation.trim();
    let target = target.trim();
    let (tr, target, ty) = if implementation.starts_with('<') {
      // Match named type constructors only. A bare parameter is a blanket impl.
      let (_, tr) = implementation.split_once('>')?;
      (tr.trim(), target.split_once('<')?.0, receiver.split_once('<')?.0)
    } else {
      (implementation, target, receiver)
    };
    (path_matches(ty, target) && path_matches(trait_name, tr)).then_some(offset)
  });
  let offset = matches.next()?;
  matches.next().is_none().then_some(offset)
}

fn path_matches(path: &str, written: &str) -> bool {
  path.strip_suffix(written).is_some_and(|prefix| prefix.is_empty() || prefix.ends_with("::"))
}

thread_local! {
  // proc-macro2 appends every parsed text to a per-thread map addressed by u32
  // offsets. Re-parsing a file for each object overflows it on a workspace run.
  static SOURCE_TOKENS: RefCell<BTreeMap<String, Option<TokenStream>>> = const { RefCell::new(BTreeMap::new()) };
}

fn in_macro(file: &str, line: usize) -> bool {
  source_tokens(file, |file| fs::read_to_string(file).ok()?.parse().ok()).is_some_and(|tokens| macro_at(tokens, line))
}

fn source_tokens(file: &str, parse: impl FnOnce(&str) -> Option<TokenStream>) -> Option<TokenStream> {
  SOURCE_TOKENS.with_borrow_mut(|sources| sources.entry(file.to_owned()).or_insert_with(|| parse(file)).clone())
}

fn macro_at(tokens: TokenStream, line: usize) -> bool {
  let mut definition = false;
  for token in tokens {
    match token {
      | TokenTree::Ident(id) if id == "macro_rules" => definition = true,
      | TokenTree::Group(group) => {
        if (group.span_open().start().line..=group.span_close().end().line).contains(&line) {
          return definition || macro_at(group.stream(), line);
        }
        definition = false;
      },
      | _ => {},
    }
  }
  false
}

fn function_counts(record: &str, view: &str, functions: &str, physical: &Lines) -> (usize, usize) {
  let file = source(record);
  let mut instances = BTreeMap::new();
  for name in instantiations(view) {
    *instances.entry(name).or_insert(0usize) += 1;
  }
  let mut rows = Vec::new();
  for row in functions.lines() {
    if row.ends_with(':') && !row.starts_with(|c: char| c.is_whitespace() || c.is_ascii_digit()) {
      rows.push((&row[..row.len() - 1], String::new()));
    } else if let Some((_, body)) = rows.last_mut() {
      body.push_str(row);
      body.push('\n');
    } else if row.contains('|') {
      panic!("{file}: {row:.120} (missing function header)");
    }
  }
  let expected = record.lines().filter(|s| s.starts_with("FN:")).count();
  let last = rows.last().map_or("<empty function view>", |(name, _)| *name);
  assert_eq!(rows.len(), expected, "{file}: {last:.120} (function inventory)");
  let mut merged = Lines::new();
  let mut wrapped = BTreeSet::new();
  let mut best = BTreeMap::new();
  for (index, (name, body)) in rows.iter().enumerate() {
    let counts = counted_lines(file, body, measured);
    assert!(!counts.is_empty(), "{file}: {name:.120} (missing function lines)");
    wrapped.extend(counts.iter().filter(|(_, &count)| count == Count::Wrapped).map(|(&number, _)| number));
    let lines: Lines = counts.into_iter().map(|(number, count)| (number, count != Count::Zero)).collect();
    for (&number, &covered) in &lines {
      *merged.entry(number).or_default() |= covered;
    }
    let hit = lines.values().filter(|&&covered| covered).count();
    let key = match instances.get_mut(name) {
      | Some(count) if *count > 0 => {
        *count -= 1;
        let source = body.lines().find_map(|row| {
          let (_, rest) = row.split_once('|')?;
          let (count, source) = rest.split_once('|')?;
          (!count.trim().is_empty()).then_some(source)
        });
        let source = source.unwrap_or_default();
        let symbol = format!("{:#}", demangle(name));
        let name = symbol.as_str();
        let sole = sole_declaration(name, source);
        let macro_body = sole.is_some() && in_macro(file, *lines.first_key_value().unwrap().0);
        let (path, column) = if coverage_domain::shared_site(macro_body, sole.is_some()) {
          (String::new(), sole)
        } else {
          parent_path(name, source)
        };
        Group::Instantiations(lines.keys().copied().collect(), path, column)
      },
      | _ => Group::Single(index),
    };
    // LLVM uses the best-covered instance for LH. DA uses the union above.
    let entry = best.entry(key).or_insert((lines.len(), 0, 0usize, name));
    entry.1 = hit.max(entry.1);
    entry.2 += 1;
  }
  if let Some((name, _)) = instances.iter().find(|(_, n)| **n != 0) {
    panic!("{file}: {name:.120} (unmatched instantiation)");
  }
  if let Some(number) = merged
    .keys()
    .chain(physical.keys())
    .find(|n| !coverage_domain::lines_agree(physical.get(n).copied(), merged.get(n).copied(), wrapped.contains(n)))
  {
    let row = view
      .lines()
      .chain(functions.lines())
      .find(|row| row.split_once('|').is_some_and(|(label, _)| label.trim().parse::<usize>() == Ok(*number)))
      .unwrap_or("<missing row>")
      .trim_start();
    panic!("{file}: {row:.120} (function and file lines disagree)");
  }
  let groups = field(record, "FNF:");
  assert_eq!(best.len(), groups, "{file}: FNF:{groups} (ambiguous function groups near {last:.120})");
  let mut totals = (0, 0);
  for (key, (found, hit, members, name)) in best {
    assert!(matches!(key, Group::Single(_)) || members > 1, "{file}: {name:.120} (incomplete instantiation group)");
    totals.0 += found;
    totals.1 += hit;
  }
  totals
}

fn view_files(root: &Path) -> io::Result<BTreeMap<String, PathBuf>> {
  let mut folders = vec![root.to_owned()];
  let mut files = BTreeMap::new();
  while let Some(dir) = folders.pop() {
    for entry in fs::read_dir(dir)? {
      let entry = entry?;
      let path = entry.path();
      let kind = entry.file_type()?;
      if kind.is_dir() {
        folders.push(path);
        continue;
      }
      assert!(kind.is_file(), "unexpected view: {}", path.display());
      let relative =
        path.strip_prefix(root).ok().and_then(Path::to_str).ok_or_else(|| {
          io::Error::new(io::ErrorKind::InvalidData, format!("invalid view path: {}", path.display()))
        })?;
      let file = format!("/{}", relative.strip_suffix(".txt").expect("unexpected view extension"));
      assert!(files.insert(file, path).is_none(), "duplicate view");
    }
  }
  Ok(files)
}

pub(super) fn run(raw: &str, summary: &str, root: &Path, output: &Path) -> io::Result<String> {
  let views = view_files(&output.join("views/text/coverage"))?;
  let functions = view_files(&output.join("functions/text/coverage"))?;
  let sources = summaries(summary);
  assert!(views.keys().eq(sources.keys()), "file view inventory differs from LCOV");
  assert!(functions.keys().eq(sources.keys()), "function view inventory differs from LCOV");
  reconcile(raw, summary, |file| {
    let path = Path::new(file);
    assert!(path.starts_with(root) && path.canonicalize()? == path, "unexpected path {file}");
    Ok((fs::read_to_string(&views[file])?, fs::read_to_string(&functions[file])?))
  })
}
