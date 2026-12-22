// SPDX-License-Identifier: Apache-2.0
//! End-to-end CLI integration tests for `xtask src-hygiene` and Stage 4 crate-layout guard (#2183,
//! #2184).

use std::{
  fs,
  path::Path,
  process::{Command, Output},
};

use tempfile::tempdir;
use workflow_verify::xtask_cli;

fn run_hygiene(root: &Path) -> Output {
  xtask_cli().args(["src-hygiene", "--root"]).arg(root).output().expect("spawn xtask src-hygiene")
}

fn git(root: &Path, args: &[&str]) {
  let out = Command::new("git").args(args).current_dir(root).output().expect("git");
  assert!(out.status.success(), "git {args:?} failed: {}", String::from_utf8_lossy(&out.stderr));
}

fn git_init(root: &Path) {
  git(root, &["init", "-q", "--template=", "--object-format=sha1"]);
}

fn write_allowlist(root: &Path, entries_json: &str) {
  let path = root.join("tools/xtask/old-crate-paths.json");
  fs::create_dir_all(path.parent().unwrap()).unwrap();
  fs::write(path, format!("{{\"entries\":{entries_json}}}\n")).unwrap();
}

fn write_crate(root: &Path, dir: &str, name: &str) {
  let src = root.join(dir).join("src");
  fs::create_dir_all(src.join("kernel")).unwrap();
  fs::write(
    root.join(dir).join("Cargo.toml"),
    format!("[package]\nname = \"{name}\"\nversion = \"0.1.0\"\nedition = \"2021\"\n"),
  )
  .unwrap();
  fs::write(src.join("lib.rs"), "pub fn ok(_x: i32) {}\n").unwrap();
  fs::write(src.join("lib_test.rs"), "// design of #999\nfn t() { let _ = 1; }\n").unwrap();
  fs::write(src.join("kernel/x_test.rs"), "fn t() { let _ = 1; }\n").unwrap();
}

fn write_workspace(root: &Path, members: &[(&str, &str)]) {
  fs::create_dir_all(root).unwrap();
  git_init(root);
  write_allowlist(root, "[]");
  let list = members.iter().map(|(_, dir)| format!("\"{dir}\"")).collect::<Vec<_>>().join(", ");
  fs::write(root.join("Cargo.toml"), format!("[workspace]\nmembers = [{list}]\nresolver = \"2\"\n")).unwrap();
  for (name, dir) in members {
    write_crate(root, dir, name);
  }
  git(root, &["add", "-A"]);
}

#[test]
fn cli_exits_0_when_clean_and_1_with_rules_on_two_level_layout() {
  let members = [("fraktor-actor-kernel", "crates/actor/kernel"), ("fraktor-stream-kernel", "crates/stream/kernel")];
  let tmp = tempdir().unwrap();
  // A `tests` directory above the repo root must not exclude files inside the repo.
  let root = tmp.path().join("tests/repo");
  write_workspace(&root, &members);

  let clean = run_hygiene(&root);
  let clean_out = String::from_utf8_lossy(&clean.stdout);
  let clean_err = String::from_utf8_lossy(&clean.stderr);
  assert_eq!(clean.status.code(), Some(0), "stdout={clean_out}\nstderr={clean_err}");
  assert!(clean_out.contains("checked 4 file(s), 0 violation(s)"), "{clean_out}");

  // Inject violations in non-test production code and in a kernel test file.
  let first_src = root.join(members[0].1).join("src");
  fs::write(
    first_src.join("bad.rs"),
    "// 項目919\n#[allow(dead_code)]\n#[cfg_attr(not(test), allow(unused_imports))]\npub fn f() { let _ = 1; }\n",
  )
  .unwrap();
  fs::write(first_src.join("kernel/x_test.rs"), "use crate::adaptor::ChannelBoundary;\n").unwrap();
  git(&root, &["add", "-A"]);

  let bad = run_hygiene(&root);
  let bad_out = String::from_utf8_lossy(&bad.stdout);
  let bad_err = String::from_utf8_lossy(&bad.stderr);
  assert_eq!(bad.status.code(), Some(1), "stdout={bad_out}\nstderr={bad_err}");
  assert!(bad_out.contains("checked 5 file(s), 5 violation(s)"), "{bad_out}");
  for rule in [
    "review-comment",
    "allow-dead-or-unused",
    "cfg-attr-allow-dead-or-unused",
    "let-underscore",
    "kernel-names-adaptor",
    "hint:",
  ] {
    assert!(bad_err.contains(rule), "missing {rule} in stderr:\n{bad_err}");
  }
}

#[test]
fn cli_rejects_flat_layout_stray_files_and_unlisted_old_path_refs() {
  // 1. Flat layout workspace member is rejected with the new directory name.
  let flat_tmp = tempdir().unwrap();
  write_workspace(flat_tmp.path(), &[("fraktor-actor-kernel", "crates/fraktor-actor-kernel")]);
  let flat_out = run_hygiene(flat_tmp.path());
  let flat_err = String::from_utf8_lossy(&flat_out.stderr);
  assert_eq!(flat_out.status.code(), Some(1), "stderr={flat_err}");
  assert!(flat_err.contains("crates/fraktor-actor-kernel"), "{flat_err}");
  assert!(flat_err.contains("crates/actor/kernel"), "{flat_err}");

  // 2. Stray files of every kind (.rs, .toml, .qnt, .md) under an old path are rejected.
  for (ext, rel) in [
    ("rs", "crates/fraktor-actor-kernel/src/extra.rs"),
    ("toml", "crates/fraktor-actor-kernel/settings.toml"),
    ("qnt", "crates/fraktor-actor-kernel/specs/extra.qnt"),
    ("md", "crates/fraktor-actor-kernel/README.md"),
  ] {
    let tmp = tempdir().unwrap();
    write_workspace(tmp.path(), &[("fraktor-actor-kernel", "crates/actor/kernel")]);
    let full = tmp.path().join(rel);
    fs::create_dir_all(full.parent().unwrap()).unwrap();
    fs::write(&full, "stray\n").unwrap();
    git(tmp.path(), &["add", "-A"]);
    let out = run_hygiene(tmp.path());
    let err = String::from_utf8_lossy(&out.stderr);
    assert_eq!(out.status.code(), Some(1), "ext={ext}\nstderr={err}");
    assert!(err.contains(rel), "ext={ext}: stderr must name {rel}: {err}");
    assert!(err.contains("crates/actor/kernel/"), "ext={ext}: stderr must name new dir: {err}");
  }

  // 3. Stale text references in workflow, script, ledger, and Rust crate files are rejected,
  // including globs with and without a hyphen after `fraktor` (kills M20).
  for (rel, body, expected_hint, must_not_suggest) in [
    (
      ".github/workflows/extra.yml",
      "path: crates/fraktor-actor-kernel/src/lib.rs\n",
      Some("crates/actor/kernel"),
      None,
    ),
    (".github/workflows/glob.yml", "paths:\n  - 'crates/fraktor-*/src/**'\n", None, None),
    (".github/workflows/glob2.yml", "paths:\n  - 'crates/fraktor*/src/**'\n", None, None),
    ("scripts/extra.sh", "path: crates/fraktor-actor-kernel/src/lib.rs\n", Some("crates/actor/kernel"), None),
    ("ledger/extra.json", "path: crates/fraktor-actor-kernel/src/lib.rs\n", Some("crates/actor/kernel"), None),
    (
      "crates/actor/kernel/src/lib.rs",
      "// old: crates/fraktor-actor-kernel/src/lib.rs\npub fn ok() {}\n",
      Some("crates/actor/kernel"),
      None,
    ),
    ("scripts/unknown.sh", "path: crates/fraktor-nonexistent/src/lib.rs\n", None, Some("use `crates/")),
  ] {
    let tmp = tempdir().unwrap();
    write_workspace(tmp.path(), &[("fraktor-actor-kernel", "crates/actor/kernel")]);
    let full = tmp.path().join(rel);
    fs::create_dir_all(full.parent().unwrap()).unwrap();
    fs::write(&full, body).unwrap();
    git(tmp.path(), &["add", "-A"]);
    let out = run_hygiene(tmp.path());
    let err = String::from_utf8_lossy(&out.stderr);
    assert_eq!(out.status.code(), Some(1), "rel={rel}\nstderr={err}");
    assert!(err.contains(rel), "stderr must name {rel}: {err}");
    if let Some(hint) = expected_hint {
      assert!(err.contains(hint), "stderr must name new dir {hint}: {err}");
    }
    if let Some(forbidden) = must_not_suggest {
      assert!(!err.contains(forbidden), "stderr must not invent nonexistent dir: {err}");
    }
  }

  // 4. Stray file directly under a group directory and misspelled role directory are rejected.
  for rel in ["crates/actor/NOTES.md", "crates/actor/kernal/src/lib.rs"] {
    let tmp = tempdir().unwrap();
    write_workspace(tmp.path(), &[("fraktor-actor-kernel", "crates/actor/kernel")]);
    let full = tmp.path().join(rel);
    fs::create_dir_all(full.parent().unwrap()).unwrap();
    fs::write(&full, "stray\n").unwrap();
    git(tmp.path(), &["add", "-A"]);
    let out = run_hygiene(tmp.path());
    let err = String::from_utf8_lossy(&out.stderr);
    assert_eq!(out.status.code(), Some(1), "rel={rel}\nstderr={err}");
    assert!(err.contains("stray tracked path"), "stderr must report stray path: {err}");
    assert!(err.contains(rel), "stderr must name {rel}: {err}");
  }

  // 5. Listed files enforce exact old-path line count and name both counts on mismatch.
  for (expected, lines, should_pass) in [
    (1, "# crates/fraktor-actor-kernel/src/lib.rs\n", true),
    (1, "# crates/fraktor-actor-kernel/src/lib.rs\n# crates/fraktor-actor-kernel/Cargo.toml\n", false),
    (2, "# crates/fraktor-actor-kernel/src/lib.rs\n", false),
  ] {
    let tmp = tempdir().unwrap();
    write_workspace(tmp.path(), &[("fraktor-actor-kernel", "crates/actor/kernel")]);
    write_allowlist(
      tmp.path(),
      &format!(
        r#"[{{"path":"scripts/ci_helper.py","category":"test-input","reason":"counted","old_path_lines":{expected}}}]"#
      ),
    );
    let script = tmp.path().join("scripts/ci_helper.py");
    fs::create_dir_all(script.parent().unwrap()).unwrap();
    fs::write(&script, lines).unwrap();
    git(tmp.path(), &["add", "-A"]);
    let out = run_hygiene(tmp.path());
    let err = String::from_utf8_lossy(&out.stderr);
    if should_pass {
      assert_eq!(out.status.code(), Some(0), "stderr={err}");
    } else {
      let actual = lines.lines().count();
      assert_eq!(out.status.code(), Some(1), "stderr={err}");
      assert!(err.contains("scripts/ci_helper.py"), "{err}");
      assert!(err.contains(&format!("found {actual} line(s)")), "{err}");
      assert!(err.contains(&format!("expects {expected}")), "{err}");
    }
  }
}

#[test]
fn cli_enforces_allowlist_schema_missing_file_deleted_entry_non_utf8_and_web_urls() {
  // Kills M9: deleting the allowlist on a clean workspace must fail naming missing allowlist.
  {
    let tmp = tempdir().unwrap();
    write_workspace(tmp.path(), &[("fraktor-actor-kernel", "crates/actor/kernel")]);
    fs::remove_file(tmp.path().join("tools/xtask/old-crate-paths.json")).unwrap();
    git(tmp.path(), &["add", "-A"]);
    let out = run_hygiene(tmp.path());
    let err = String::from_utf8_lossy(&out.stderr);
    assert_eq!(out.status.code(), Some(1), "stderr={err}");
    assert!(err.contains("missing allowlist file"), "{err}");
  }

  // Kills M1 & deny_unknown_fields: missing `old_path_lines` or unknown field must fail exit 2.
  for bad_entries in [
    r#"[{"path":"docs/hist.md","category":"historical","reason":"missing count"}]"#,
    r#"[{"path":"docs/hist.md","category":"historical","reason":"typo","old_path_lines":1,"extra":true}]"#,
  ] {
    let tmp = tempdir().unwrap();
    write_workspace(tmp.path(), &[("fraktor-actor-kernel", "crates/actor/kernel")]);
    write_allowlist(tmp.path(), bad_entries);
    git(tmp.path(), &["add", "-A"]);
    let out = run_hygiene(tmp.path());
    let err = String::from_utf8_lossy(&out.stderr);
    assert_eq!(out.status.code(), Some(2), "entries={bad_entries}\nstderr={err}");
    assert!(err.contains("invalid JSON"), "entries={bad_entries}\nstderr={err}");
  }

  // Kills M16: unknown category must fail exit 2.
  {
    let tmp = tempdir().unwrap();
    write_workspace(tmp.path(), &[("fraktor-actor-kernel", "crates/actor/kernel")]);
    write_allowlist(tmp.path(), r#"[{"path":"docs/hist.md","category":"bogus","reason":"x","old_path_lines":1}]"#);
    git(tmp.path(), &["add", "-A"]);
    let out = run_hygiene(tmp.path());
    let err = String::from_utf8_lossy(&out.stderr);
    assert_eq!(out.status.code(), Some(2), "stderr={err}");
    assert!(err.contains("invalid category"), "{err}");
  }

  // Kills M19: allowlist entry for a deleted file (not on disk or in index) must fail as stale.
  {
    let tmp = tempdir().unwrap();
    write_workspace(tmp.path(), &[("fraktor-actor-kernel", "crates/actor/kernel")]);
    write_allowlist(
      tmp.path(),
      r#"[{"path":"docs/deleted.md","category":"historical","reason":"gone","old_path_lines":1}]"#,
    );
    git(tmp.path(), &["add", "-A"]);
    let out = run_hygiene(tmp.path());
    let err = String::from_utf8_lossy(&out.stderr);
    assert_eq!(out.status.code(), Some(1), "stderr={err}");
    assert!(err.contains("stale allowlist entry `docs/deleted.md`"), "{err}");
  }

  // Non-UTF-8 indexed file containing an old path is still rejected; untracked file & web URLs
  // pass.
  {
    let tmp = tempdir().unwrap();
    write_workspace(tmp.path(), &[("fraktor-actor-kernel", "crates/actor/kernel")]);
    fs::write(
      tmp.path().join("README.md"),
      "Badges: https://crates.io/crates/fraktor-actor and https://lib.rs/crates/fraktor-actor-kernel\n",
    )
    .unwrap();
    git(tmp.path(), &["add", "-A"]);
    // Untracked scratch file with old path must not trigger a failure.
    fs::write(tmp.path().join("notes.txt"), "crates/fraktor-actor-kernel/src/lib.rs\n").unwrap();
    let ok = run_hygiene(tmp.path());
    assert_eq!(ok.status.code(), Some(0), "stderr={}", String::from_utf8_lossy(&ok.stderr));

    // Indexed non-UTF-8 file with an old path must be rejected.
    fs::create_dir_all(tmp.path().join("scripts")).unwrap();
    fs::write(tmp.path().join("scripts/latin1.sh"), b"# caf\xe9\npath=crates/fraktor-actor-kernel/Cargo.toml\n")
      .unwrap();
    git(tmp.path(), &["add", "scripts/latin1.sh"]);
    let bad = run_hygiene(tmp.path());
    let err = String::from_utf8_lossy(&bad.stderr);
    assert_eq!(bad.status.code(), Some(1), "stderr={err}");
    assert!(err.contains("scripts/latin1.sh:2:"), "{err}");
  }

  // Empty Git index must fail exit 2 (kills M18).
  {
    let tmp = tempdir().unwrap();
    write_workspace(tmp.path(), &[("fraktor-actor-kernel", "crates/actor/kernel")]);
    git(tmp.path(), &["rm", "-q", "-r", "--cached", "."]);
    let out = run_hygiene(tmp.path());
    let err = String::from_utf8_lossy(&out.stderr);
    assert_eq!(out.status.code(), Some(2), "stderr={err}");
    assert!(err.contains("git index is empty"), "{err}");
  }

  // Kills E1: unknown top-level allowlist field must fail exit 2.
  {
    let tmp = tempdir().unwrap();
    write_workspace(tmp.path(), &[("fraktor-actor-kernel", "crates/actor/kernel")]);
    fs::write(tmp.path().join("tools/xtask/old-crate-paths.json"), "{\"entries\":[],\"extra\":true}\n").unwrap();
    git(tmp.path(), &["add", "-A"]);
    let out = run_hygiene(tmp.path());
    let err = String::from_utf8_lossy(&out.stderr);
    assert_eq!(out.status.code(), Some(2), "stderr={err}");
    assert!(err.contains("invalid JSON"), "{err}");
  }

  // Kills E3: old_path_lines == 0 must fail exit 2.
  {
    let tmp = tempdir().unwrap();
    write_workspace(tmp.path(), &[("fraktor-actor-kernel", "crates/actor/kernel")]);
    write_allowlist(
      tmp.path(),
      r#"[{"path":"docs/hist.md","category":"historical","reason":"zero","old_path_lines":0}]"#,
    );
    git(tmp.path(), &["add", "-A"]);
    let out = run_hygiene(tmp.path());
    let err = String::from_utf8_lossy(&out.stderr);
    assert_eq!(out.status.code(), Some(2), "stderr={err}");
    assert!(err.contains("must be >= 1"), "{err}");
  }

  // Kills E2 and checks item 4 web-host boundaries:
  // `https://static.crates.io/crates/...` passes; a web host earlier on the same line does not
  // exempt a real old path, and `notcrates.io/...` or `src/lib.rs/...` are rejected.
  {
    let tmp = tempdir().unwrap();
    write_workspace(tmp.path(), &[("fraktor-actor-kernel", "crates/actor/kernel")]);
    fs::write(tmp.path().join("README.md"), "CDN: https://static.crates.io/crates/fraktor-actor/0.1.0\n").unwrap();
    git(tmp.path(), &["add", "-A"]);
    let ok = run_hygiene(tmp.path());
    assert_eq!(ok.status.code(), Some(0), "static.crates.io must pass: {}", String::from_utf8_lossy(&ok.stderr));

    for bad_line in [
      "https://crates.io/crates/fraktor-actor and crates/fraktor-actor-kernel/src/lib.rs\n",
      "notcrates.io/crates/fraktor-x\n",
      "cd src/lib.rs/crates/fraktor-actor-kernel\n",
    ] {
      fs::write(tmp.path().join("README.md"), bad_line).unwrap();
      git(tmp.path(), &["add", "README.md"]);
      let bad = run_hygiene(tmp.path());
      let err = String::from_utf8_lossy(&bad.stderr);
      assert_eq!(bad.status.code(), Some(1), "line={bad_line:?}\nstderr={err}");
      assert!(err.contains("README.md:1:"), "line={bad_line:?}\nstderr={err}");
    }
  }

  // Kills E4: an indexed file deleted from the working tree is skipped, not an error.
  {
    let tmp = tempdir().unwrap();
    write_workspace(tmp.path(), &[("fraktor-actor-kernel", "crates/actor/kernel")]);
    fs::write(tmp.path().join("gone.txt"), "crates/fraktor-actor-kernel/src/lib.rs\n").unwrap();
    git(tmp.path(), &["add", "gone.txt"]);
    fs::remove_file(tmp.path().join("gone.txt")).unwrap();
    let ok = run_hygiene(tmp.path());
    assert_eq!(
      ok.status.code(),
      Some(0),
      "deleted indexed file must be skipped: {}",
      String::from_utf8_lossy(&ok.stderr)
    );
  }

  // A tracked directory replaced by a self-referential symlink (`sub -> sub`, ELOOP) makes
  // `git grep` write an error to stderr while still exiting 0 on another matching file — even
  // when tests run as root; the guard must fail closed with exit 2.
  #[cfg(unix)]
  {
    let tmp = tempdir().unwrap();
    write_workspace(tmp.path(), &[("fraktor-actor-kernel", "crates/actor/kernel")]);
    write_allowlist(
      tmp.path(),
      r#"[{"path":"docs/ok.md","category":"historical","reason":"match","old_path_lines":1}]"#,
    );
    fs::create_dir_all(tmp.path().join("docs")).unwrap();
    fs::create_dir_all(tmp.path().join("sub")).unwrap();
    fs::write(tmp.path().join("docs/ok.md"), "crates/fraktor-actor-kernel/src/lib.rs\n").unwrap();
    fs::write(tmp.path().join("sub/a.md"), "tracked file behind symlink loop 2183\n").unwrap();
    git(tmp.path(), &["add", "-A"]);
    fs::remove_dir_all(tmp.path().join("sub")).unwrap();
    std::os::unix::fs::symlink("sub", tmp.path().join("sub")).unwrap();
    let out = run_hygiene(tmp.path());
    let err = String::from_utf8_lossy(&out.stderr);
    assert_eq!(out.status.code(), Some(2), "ELOOP tracked file must fail exit 2: {err}");
    assert!(err.contains("git grep failed"), "ELOOP tracked file must report git grep error: {err}");
  }

  // PR #2352 review findings: `.gitattributes` `-diff` must not hide an old path, an unstaged
  // edit to a tracked file must be caught, and a file containing a NUL byte stays ignored.
  {
    let old_ref = concat!("crates/", "fraktor-actor-kernel/src/lib.rs");
    let tmp = tempdir().unwrap();
    write_workspace(tmp.path(), &[("fraktor-actor-kernel", "crates/actor/kernel")]);
    fs::write(tmp.path().join(".gitattributes"), "note.txt -diff\n").unwrap();
    fs::write(tmp.path().join("note.txt"), format!("see {old_ref}\n")).unwrap();
    git(tmp.path(), &["add", "-A"]);
    let attr_out = run_hygiene(tmp.path());
    let attr_err = String::from_utf8_lossy(&attr_out.stderr);
    assert_eq!(attr_out.status.code(), Some(1), "-diff file must be rejected: {attr_err}");
    assert!(attr_err.contains("note.txt:1:"), "-diff file must name note.txt:1: {attr_err}");

    // Clean note.txt, stage a clean tracked.txt, then add an old path without `git add`.
    fs::write(tmp.path().join("note.txt"), "clean\n").unwrap();
    fs::write(tmp.path().join("tracked.txt"), "clean\n").unwrap();
    git(tmp.path(), &["add", "-A"]);
    fs::write(tmp.path().join("tracked.txt"), format!("unstaged {old_ref}\n")).unwrap();
    let unstaged_out = run_hygiene(tmp.path());
    let unstaged_err = String::from_utf8_lossy(&unstaged_out.stderr);
    assert_eq!(unstaged_out.status.code(), Some(1), "unstaged old path must be rejected: {unstaged_err}");
    assert!(unstaged_err.contains("tracked.txt:1:"), "unstaged old path must name tracked.txt:1: {unstaged_err}");

    // File containing a NUL byte stays ignored even when it contains an old path.
    fs::write(tmp.path().join("tracked.txt"), "clean\n").unwrap();
    let mut bin = b"bin\0".to_vec();
    bin.extend_from_slice(old_ref.as_bytes());
    bin.push(b'\n');
    fs::write(tmp.path().join("blob.bin"), &bin).unwrap();
    git(tmp.path(), &["add", "-A"]);
    let nul_out = run_hygiene(tmp.path());
    assert_eq!(
      nul_out.status.code(),
      Some(0),
      "file with NUL byte must stay ignored: {}",
      String::from_utf8_lossy(&nul_out.stderr)
    );

    // Tracked file whose name contains a backslash must be opened at its literal name (Unix).
    #[cfg(unix)]
    {
      fs::write(tmp.path().join(r"a\b.txt"), format!("see {old_ref}\n")).unwrap();
      git(tmp.path(), &["add", r"a\b.txt"]);
      let bs_out = run_hygiene(tmp.path());
      let bs_err = String::from_utf8_lossy(&bs_out.stderr);
      assert_eq!(bs_out.status.code(), Some(1), "backslash filename must be rejected: {bs_err}");
      assert!(bs_err.contains(r"a\b.txt:1:"), "backslash filename must name a\\b.txt:1: {bs_err}");
    }
  }

  // Item 8: `color.ui=always` must not hide unlisted old paths behind ANSI escape codes.
  {
    let tmp = tempdir().unwrap();
    write_workspace(tmp.path(), &[("fraktor-actor-kernel", "crates/actor/kernel")]);
    git(tmp.path(), &["config", "color.ui", "always"]);
    fs::write(tmp.path().join("README.md"), "Old path: crates/fraktor-actor-kernel/src/lib.rs\n").unwrap();
    git(tmp.path(), &["add", "README.md"]);
    let out = run_hygiene(tmp.path());
    let err = String::from_utf8_lossy(&out.stderr);
    assert_eq!(out.status.code(), Some(1), "color.ui=always must reject unlisted old path: {err}");
    assert!(err.contains("README.md:1:"), "color.ui=always must name README.md: {err}");
  }
}

#[test]
fn cli_fails_when_crate_under_crates_is_missing_from_workspace_members() {
  let tmp = tempdir().unwrap();
  let root = tmp.path();
  write_workspace(root, &[("fraktor-actor-kernel", "crates/actor/kernel")]);
  // Add an unregistered crate under crates/ (not listed in [workspace] members).
  write_crate(root, "crates/actor/unregistered", "fraktor-actor-unregistered");

  let out = run_hygiene(root);
  let err = String::from_utf8_lossy(&out.stderr);
  assert_eq!(out.status.code(), Some(2), "stderr={err}");
  assert!(err.contains("crates/actor/unregistered/Cargo.toml"), "{err}");
}

#[test]
fn cli_fails_naming_crate_when_zero_files_are_checked() {
  // Case 1: custom [lib] path outside src/ with an empty src/ directory (B2).
  // Case 2: custom [lib] path outside src/ with no src/ directory at all (M4).
  for (crate_name, dir, recreate_empty_src) in
    [("fraktor-actor-empty", "crates/actor/empty", true), ("fraktor-actor-nosrc", "crates/actor/nosrc", false)]
  {
    let tmp = tempdir().unwrap();
    let root = tmp.path();
    write_workspace(root, &[("fraktor-actor-kernel", "crates/actor/kernel"), (crate_name, dir)]);
    fs::remove_dir_all(root.join(dir).join("src")).unwrap();
    if recreate_empty_src {
      fs::create_dir_all(root.join(dir).join("src")).unwrap();
    }
    fs::create_dir_all(root.join(dir).join("source")).unwrap();
    fs::write(
      root.join(dir).join("Cargo.toml"),
      format!("[package]\nname = \"{crate_name}\"\nversion = \"0.1.0\"\nedition = \"2021\"\n\n[lib]\npath = \"source/lib.rs\"\n"),
    )
    .unwrap();
    fs::write(root.join(dir).join("source/lib.rs"), "pub fn f() { let _ = 1; }\n").unwrap();
    git(root, &["add", "-A"]);

    let out = run_hygiene(root);
    let err = String::from_utf8_lossy(&out.stderr);
    assert_eq!(out.status.code(), Some(2), "crate={crate_name}\nstderr={err}");
    assert!(err.contains("missed workspace crate(s)"), "crate={crate_name}\nstderr={err}");
    assert!(err.contains(crate_name), "crate={crate_name}\nstderr={err}");
  }
}

#[test]
fn cli_classifies_tests_relative_to_crate_src_not_group_dir() {
  // A `tests` group directory above `src/` must not mark non-test files inside `src/` as tests,
  // even when `src/kernel/` is also present.
  let tmp = tempdir().unwrap();
  let root = tmp.path();
  write_workspace(root, &[("fraktor-tests-kernel", "crates/tests/kernel")]);
  let src = root.join("crates/tests/kernel/src");
  fs::write(src.join("kernel/x.rs"), "pub fn ok() {}\n").unwrap();
  fs::write(src.join("bad.rs"), "pub fn f() { let _ = 1; }\n").unwrap();
  git(root, &["add", "-A"]);

  let out = run_hygiene(root);
  let stdout = String::from_utf8_lossy(&out.stdout);
  let stderr = String::from_utf8_lossy(&out.stderr);
  assert_eq!(out.status.code(), Some(1), "stdout={stdout}\nstderr={stderr}");
  assert!(stderr.contains("crates/tests/kernel/src/bad.rs"), "{stderr}");
  assert!(stderr.contains("let-underscore"), "{stderr}");
}

#[test]
fn cli_fails_when_zero_crates_exist_under_crates_dir() {
  let tmp = tempdir().unwrap();
  let root = tmp.path();
  git_init(root);
  write_allowlist(root, "[]");
  fs::create_dir_all(root.join("examples/src")).unwrap();
  fs::write(root.join("Cargo.toml"), "[workspace]\nmembers = [\"examples\"]\nresolver = \"2\"\n").unwrap();
  fs::write(
    root.join("examples/Cargo.toml"),
    "[package]\nname = \"examples\"\nversion = \"0.1.0\"\nedition = \"2021\"\n",
  )
  .unwrap();
  fs::write(root.join("examples/src/lib.rs"), "pub fn ok() {}\n").unwrap();
  git(root, &["add", "-A"]);

  let out = run_hygiene(root);
  let err = String::from_utf8_lossy(&out.stderr);
  assert_eq!(out.status.code(), Some(2), "stderr={err}");
  assert!(err.contains("no workspace crates found"), "{err}");
}
