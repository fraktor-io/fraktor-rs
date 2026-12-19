// SPDX-License-Identifier: Apache-2.0

//! Checks that every `cargo test -p fraktor-examples --test <target>` command written in the
//! examples README files and Rust doc comments names a registered `[[test]]` target, and that
//! every `--test integration <filter>` names a module of `tests/integration.rs`.

use std::{
  collections::BTreeSet,
  fs,
  path::{Path, PathBuf},
};

const COMMAND_PREFIX: &str = "cargo test -p fraktor-examples";

fn manifest_dir() -> PathBuf {
  PathBuf::from(env!("CARGO_MANIFEST_DIR"))
}

fn read(path: &Path) -> String {
  fs::read_to_string(path).unwrap_or_else(|err| panic!("failed to read {}: {err}", path.display()))
}

fn registered_test_targets(manifest: &str) -> BTreeSet<String> {
  manifest
    .split("[[test]]")
    .skip(1)
    .filter_map(|section| section.lines().find_map(|line| line.trim().strip_prefix("name = ")))
    .map(|name| name.trim_matches('"').to_string())
    .collect()
}

fn integration_modules(harness: &str) -> BTreeSet<String> {
  harness.lines().filter_map(|line| line.trim().strip_prefix("mod ")?.strip_suffix(';')).map(str::to_string).collect()
}

fn identifier(text: &str) -> &str {
  let end = text.find(|c: char| !(c.is_ascii_alphanumeric() || c == '_')).unwrap_or(text.len());
  &text[..end]
}

/// Returns `(target, filter)` for each documented command, where `filter` is the first argument
/// after the target when one follows on the same line.
fn documented_commands(text: &str) -> Vec<(String, Option<String>)> {
  text
    .lines()
    .flat_map(|line| line.match_indices(COMMAND_PREFIX).map(move |(start, _)| &line[start..]))
    .filter_map(|command| {
      let command = command.split('`').next().unwrap_or(command);
      let (_, after) = command.split_once(" --test ")?;
      let target = identifier(after).to_string();
      if target.is_empty() {
        return None;
      }
      let filter = after[target.len()..].strip_prefix(' ').map(identifier).filter(|f| !f.is_empty());
      Some((target, filter.map(str::to_string)))
    })
    .collect()
}

fn documented_files(root: &Path) -> Vec<PathBuf> {
  let mut files = vec![root.join("README.md"), root.join("README.ja.md")];
  let mut dirs = vec![root.join("examples"), root.join("src"), root.join("tests")];
  while let Some(dir) = dirs.pop() {
    for entry in fs::read_dir(&dir).unwrap_or_else(|err| panic!("failed to read {}: {err}", dir.display())) {
      let path = entry.unwrap_or_else(|err| panic!("failed to read entry in {}: {err}", dir.display())).path();
      if path.is_dir() {
        dirs.push(path);
      } else if path.extension().and_then(|ext| ext.to_str()) == Some("rs") && !path.ends_with(file!()) {
        files.push(path);
      }
    }
  }
  files
}

fn command_violations(text: &str, targets: &BTreeSet<String>, modules: &BTreeSet<String>) -> Vec<String> {
  documented_commands(text)
    .into_iter()
    .filter_map(|(target, filter)| match (target.as_str(), filter) {
      | ("integration", Some(filter)) if !modules.contains(&filter) => {
        Some(format!("`--test integration {filter}` names no module of tests/integration.rs"))
      },
      | (target, _) if !targets.contains(target) => Some(format!("`--test {target}` names no [[test]] target")),
      | _ => None,
    })
    .collect()
}

#[test]
fn documented_test_commands_name_registered_targets() {
  let root = manifest_dir();
  let targets = registered_test_targets(&read(&root.join("Cargo.toml")));
  let modules = integration_modules(&read(&root.join("tests/integration.rs")));
  assert!(targets.contains("integration"), "Cargo.toml must register the `integration` test target");

  let violations: Vec<String> = documented_files(&root)
    .iter()
    .flat_map(|path| {
      let relative = path.strip_prefix(&root).unwrap_or(path).display().to_string();
      command_violations(&read(path), &targets, &modules).into_iter().map(move |v| format!("{relative}: {v}"))
    })
    .collect();
  assert!(violations.is_empty(), "stale test commands:\n{}", violations.join("\n"));
}

#[test]
fn stale_test_commands_are_reported() {
  let targets = BTreeSet::from(["integration".to_string(), "no_std_minimal_test".to_string()]);
  let modules = BTreeSet::from(["typed_logging".to_string()]);
  let text = "`cargo test -p fraktor-examples --test typed_logging`\n\
              `cargo test -p fraktor-examples --test integration typed_loging`\n\
              `cargo test -p fraktor-examples --no-default-features --test no_std_minimal_test`\n\
              `cargo test -p fraktor-examples --test integration typed_logging`";

  assert_eq!(
    command_violations(text, &targets, &modules),
    vec![
      "`--test typed_logging` names no [[test]] target".to_string(),
      "`--test integration typed_loging` names no module of tests/integration.rs".to_string(),
    ]
  );
}
