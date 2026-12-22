// SPDX-License-Identifier: Apache-2.0
//! Parse and cross-check `docs/verification/mbt-fixture-exceptions.md` against `mbt-replays/*.json`.
use std::{collections::BTreeMap, fs, path::Path};

use super::registry::ExceptionDecl;

pub(super) const INVENTORY_REL: &str = "docs/verification/mbt-fixture-exceptions.md";
pub(super) const START_MARKER: &str = "<!-- mbt-fixture-exceptions:start -->";
pub(super) const END_MARKER: &str = "<!-- mbt-fixture-exceptions:end -->";

/// One parsed row from the Markdown exception inventory table.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) struct InventoryRow {
  pub(super) registration: String,
  pub(super) kind: String,
  pub(super) generator: String,
  pub(super) reason: String,
}

fn split_table_cells(line: &str) -> Option<Vec<String>> {
  let inner = line.trim().strip_prefix('|')?.strip_suffix('|')?;
  let mut cells = Vec::new();
  let mut current = String::new();
  let mut escaped = false;
  for ch in inner.chars() {
    if escaped {
      if ch != '|' {
        current.push('\\');
      }
      current.push(ch);
      escaped = false;
    } else if ch == '\\' {
      escaped = true;
    } else if ch == '|' {
      cells.push(current.trim().to_owned());
      current.clear();
    } else {
      current.push(ch);
    }
  }
  if escaped {
    current.push('\\');
  }
  cells.push(current.trim().to_owned());
  Some(cells)
}

fn strip_code_ticks(cell: &str) -> String {
  let trimmed = cell.trim();
  trimmed.strip_prefix('`').and_then(|s| s.strip_suffix('`')).unwrap_or(trimmed).trim().to_owned()
}

fn is_separator_row(cells: &[String]) -> bool {
  cells.len() == 4
    && cells.iter().all(|c| !c.is_empty() && c.chars().all(|ch| matches!(ch, '-' | ':' | ' ')))
    && cells.iter().all(|c| c.contains('-'))
}

fn extract_block(text: &str) -> Result<&str, Vec<String>> {
  let starts: Vec<usize> = text.match_indices(START_MARKER).map(|(i, _)| i).collect();
  let ends: Vec<usize> = text.match_indices(END_MARKER).map(|(i, _)| i).collect();
  if starts.len() != 1 || ends.len() != 1 || starts[0] >= ends[0] {
    return Err(vec![format!(
      "[EXCEPTION_INVENTORY_DRIFT] {INVENTORY_REL}: expected exactly one `{START_MARKER}` followed by `{END_MARKER}`"
    )]);
  }
  Ok(&text[starts[0] + START_MARKER.len()..ends[0]])
}

fn insert_row(
  cells: &[String],
  rows: &mut BTreeMap<String, InventoryRow>,
  previous: &mut Option<String>,
  violations: &mut Vec<String>,
) {
  let row = InventoryRow {
    registration: strip_code_ticks(&cells[0]),
    kind: strip_code_ticks(&cells[1]),
    generator: strip_code_ticks(&cells[2]),
    reason: cells[3].trim().to_owned(),
  };
  if let Some(prev) = previous.as_deref() {
    if row.registration == prev {
      violations.push(format!(
        "[EXCEPTION_INVENTORY_DRIFT] {INVENTORY_REL}: duplicate exception row for `{}`",
        row.registration
      ));
      return;
    }
    if row.registration.as_str() < prev {
      violations.push(format!(
        "[EXCEPTION_INVENTORY_DRIFT] {INVENTORY_REL}: exception rows must be sorted (`{}` appears after `{prev}`)",
        row.registration
      ));
    }
  }
  if rows.contains_key(&row.registration) {
    violations
      .push(format!("[EXCEPTION_INVENTORY_DRIFT] {INVENTORY_REL}: duplicate exception row for `{}`", row.registration));
    return;
  }
  *previous = Some(row.registration.clone());
  rows.insert(row.registration.clone(), row);
}

/// Load and validate the exception table in `docs/verification/mbt-fixture-exceptions.md`.
pub(super) fn load_inventory(root: &Path) -> Result<BTreeMap<String, InventoryRow>, Vec<String>> {
  let path = root.join(INVENTORY_REL);
  let text = fs::read_to_string(&path).map_err(|err| {
    vec![format!("[EXCEPTION_INVENTORY_DRIFT] {INVENTORY_REL}: missing or unreadable exception inventory ({err})")]
  })?;
  let body = extract_block(&text)?;

  let mut rows = BTreeMap::new();
  let mut violations = Vec::new();
  let mut saw_header = false;
  let mut saw_separator = false;
  let mut previous = None;

  for line in body.lines().map(str::trim).filter(|line| !line.is_empty()) {
    let Some(cells) = split_table_cells(line) else {
      violations
        .push(format!("[EXCEPTION_INVENTORY_DRIFT] {INVENTORY_REL}: non-table line inside inventory block: `{line}`"));
      continue;
    };
    if !saw_header {
      if cells != ["Registration", "Kind", "Generator", "Reason"] {
        violations.push(format!(
          "[EXCEPTION_INVENTORY_DRIFT] {INVENTORY_REL}: expected table header `| Registration | Kind | Generator | \
           Reason |`"
        ));
      }
      saw_header = true;
    } else if !saw_separator {
      if !is_separator_row(&cells) {
        violations.push(format!(
          "[EXCEPTION_INVENTORY_DRIFT] {INVENTORY_REL}: expected Markdown header separator row after table header"
        ));
      }
      saw_separator = true;
    } else if cells.len() != 4 {
      violations.push(format!(
        "[EXCEPTION_INVENTORY_DRIFT] {INVENTORY_REL}: expected 4 columns in row `{line}`, got {}",
        cells.len()
      ));
    } else {
      insert_row(&cells, &mut rows, &mut previous, &mut violations);
    }
  }

  if !saw_header || !saw_separator {
    violations.push(format!(
      "[EXCEPTION_INVENTORY_DRIFT] {INVENTORY_REL}: inventory block must include the 4-column header and separator"
    ));
  }
  if violations.is_empty() {
    Ok(rows)
  } else {
    Err(violations)
  }
}

/// Enforce 1:1 exact correspondence between `mbt-replays/*.json` exceptions and the Markdown table.
pub(super) fn check_inventory_sync(
  exceptions: &BTreeMap<String, ExceptionDecl>,
  inventory: &BTreeMap<String, InventoryRow>,
  violations: &mut Vec<String>,
) {
  for (registration, decl) in exceptions {
    let Some(row) = inventory.get(registration) else {
      violations.push(format!(
        "[EXCEPTION_INVENTORY_DRIFT] {registration}: approved exception is missing from {INVENTORY_REL}"
      ));
      continue;
    };
    if row.kind != decl.kind.as_str() {
      violations.push(format!(
        "[EXCEPTION_INVENTORY_DRIFT] {registration}: {INVENTORY_REL} lists kind `{}` but registration declares `{}`",
        row.kind,
        decl.kind.as_str()
      ));
    }
    if row.generator != decl.generator {
      violations.push(format!(
        "[EXCEPTION_INVENTORY_DRIFT] {registration}: {INVENTORY_REL} lists generator `{}` but registration declares \
         `{}`",
        row.generator, decl.generator
      ));
    }
    if row.reason != decl.reason {
      violations.push(format!(
        "[EXCEPTION_INVENTORY_DRIFT] {registration}: {INVENTORY_REL} reason disagrees with `fixture_exception_reason`"
      ));
    }
  }

  for registration in inventory.keys() {
    if !exceptions.contains_key(registration) {
      violations.push(format!(
        "[EXCEPTION_INVENTORY_DRIFT] {registration}: listed in {INVENTORY_REL} but not declared as an approved \
         fixture exception in `mbt-replays/`"
      ));
    }
  }
}
