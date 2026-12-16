// SPDX-License-Identifier: Apache-2.0
//! Cross-check LLVM's function summaries and physical source lines separately.
use std::{collections::BTreeMap, env, fs, io, path::Path};

type Lines = BTreeMap<usize, bool>;

fn source(record: &str) -> &str {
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

fn records(input: &str) -> impl Iterator<Item = &str> {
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

fn physical_lines(file: &str, view: &str) -> Lines {
  let mut lines = Lines::new();
  let mut previous = 0;
  for row in view.lines() {
    // LLVM indents instantiation headers, source rows and markers under this gutter.
    if row.starts_with("  | ") {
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
    let covered = match count.trim() {
      | "" => continue,
      | "0" => false,
      | "1" => true,
      | _ => panic!("{file}: {row:.120} (expected binary counter)"),
    };
    lines.insert(number, covered);
  }
  lines
}

fn instantiations(view: &str) -> impl Iterator<Item = &str> {
  view.lines().filter_map(|row| {
    let body = row.strip_prefix("  | ")?;
    body
      .strip_prefix("Unexecuted instantiation: ")
      .or_else(|| body.strip_suffix(':').filter(|header| !header.contains('|')))
  })
}

fn da_fields(da: &str) -> (usize, bool) {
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
  let mut best = BTreeMap::new();
  for (index, (name, body)) in rows.iter().enumerate() {
    let lines = physical_lines(file, body);
    assert!(!lines.is_empty(), "{file}: {name:.120} (missing function lines)");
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
        let (path, column) = parent_path(name, source.unwrap_or_default());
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
  if let Some(number) = merged.keys().chain(physical.keys()).find(|n| merged.get(n) != physical.get(n)) {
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

fn view_files(root: &Path) -> io::Result<BTreeMap<String, std::path::PathBuf>> {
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

fn run(raw: &str, summary: &str, root: &Path) -> io::Result<String> {
  let views = view_files(&root.join("views/text/coverage"))?;
  let functions = view_files(&root.join("functions/text/coverage"))?;
  let sources = summaries(summary);
  assert!(views.keys().eq(sources.keys()), "file view inventory differs from LCOV");
  assert!(functions.keys().eq(sources.keys()), "function view inventory differs from LCOV");
  reconcile(raw, summary, |file| {
    let path = Path::new(file);
    assert!(path.starts_with(root) && path.canonicalize()? == path, "unexpected path {file}");
    Ok((fs::read_to_string(&views[file])?, fs::read_to_string(&functions[file])?))
  })
}

fn main() -> io::Result<()> {
  let root = env::current_dir()?;
  let raw = fs::read_to_string("llvm.info")?;
  let summary = fs::read_to_string("summary.info")?;
  let output = run(&raw, &summary, &root)?;
  fs::write("coverage.info", output)
}

#[cfg(test)]
mod tests {
  use super::*;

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
      RAW.replace("DA:3,9", "DA:4,9"),
      RAW.replace("end_of_record", ""),
      format!("{RAW}{RAW}"),
    ] {
      assert!(
        std::panic::catch_unwind(|| reconcile(&bad, SUMMARY, |_| Ok((VIEW.into(), FUNCTIONS.into())))).is_err(),
        "{bad}"
      );
    }
  }

  #[test]
  fn rejects_incomplete_or_duplicate_reference_data() {
    for summary in [
      format!("{SUMMARY}{SUMMARY}"),
      SUMMARY.replace("a.rs", "b.rs"),
      format!("{SUMMARY}{}", SUMMARY.replace("a.rs", "b.rs")),
    ] {
      assert!(std::panic::catch_unwind(|| reconcile(RAW, &summary, |_| Ok((VIEW.into(), FUNCTIONS.into())))).is_err());
    }
    for view in [VIEW.replace("5|0", "5|1"), VIEW.replace("5|0", "5| "), format!("{VIEW}  3|1|duplicate\n")] {
      assert!(std::panic::catch_unwind(|| reconcile(RAW, SUMMARY, |_| Ok((view.clone(), FUNCTIONS.into())))).is_err());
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
      assert!(std::panic::catch_unwind(|| verify(&raw, VIEW, FUNCTIONS, (lf, lh))).is_err());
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
    let root = env::temp_dir().join(format!("coverage-inventory-{}", std::process::id()));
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
      let error = std::panic::catch_unwind(|| run(&raw, &summary, &root)).unwrap_err();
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
        std::panic::catch_unwind(|| reconcile(&change(RAW), &change(SUMMARY), |_| Ok((VIEW.into(), FUNCTIONS.into()))))
          .is_err(),
        "{lf}/{lh}"
      );
    }
  }

  #[test]
  fn rejects_truncated_text_rows() {
    for row in ["3|1", "3", "3|", "3x|1|a", "0| |a", "3| |duplicate", "+3|1|a"] {
      let bad = if row == "3|1" { VIEW.replace("3|1|lock()", row) } else { format!("{VIEW}{row}\n") };
      assert!(
        std::panic::catch_unwind(|| reconcile(RAW, SUMMARY, |_| Ok((bad.clone(), FUNCTIONS.into())))).is_err(),
        "{row}"
      );
    }
  }

  #[test]
  fn rejects_extra_da_fields() {
    for row in ["DA:3,9,", "DA:3,9,extra", "DA:3,9,x,y", "DA:3,+9", "DA:+3,9"] {
      let bad = RAW.replace("DA:3,9", row);
      assert!(
        std::panic::catch_unwind(|| reconcile(&bad, SUMMARY, |_| Ok((VIEW.into(), FUNCTIONS.into())))).is_err(),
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
    let raw = "SF:a.rs\nFN:10000,f\nFNF:1\nDA:10000,1\nDA:100000,0\nLF:2\nLH:1\n";
    let view = "10000|      1|let x:\n100000|      0|let y:\n";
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
}
