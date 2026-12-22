// SPDX-License-Identifier: Apache-2.0
use std::{
  fs,
  path::Path,
  process::{Command, Output},
};

fn write(root: &Path, path: &str, text: &str) {
  let file = root.join(path);
  fs::create_dir_all(file.parent().unwrap()).unwrap();
  fs::write(file, text).unwrap();
}

fn git(root: &Path, args: &[&str]) {
  assert!(Command::new("git").args(args).current_dir(root).status().unwrap().success(), "git {args:?}");
}

fn md_links(root: &Path) -> Output {
  md_links_with_gha(root, false)
}

fn md_links_with_gha(root: &Path, github_actions: bool) -> Output {
  let mut cmd = Command::new(env!("CARGO_BIN_EXE_xtask"));
  cmd.arg("md-links").current_dir(root);
  if github_actions {
    cmd.env("GITHUB_ACTIONS", "true");
  } else {
    cmd.env_remove("GITHUB_ACTIONS");
  }
  cmd.output().unwrap()
}

const GUIDE: &str = "# Guide

[same](other.md) [cross](other.ja.md) [switcher](guide.ja.md) [broken](missing.md)
[web](https://example.invalid/missing.md) [mail](mailto:someone@example.invalid) [anchor](#guide)
Inline `[code](missing-inline.md)` is text.

```md
[fenced](missing-fenced.md)
```

    [indented](missing-indented.md)

Use [ref] and ![image](img/missing.png).
[dir](../tools/) [rooted](/docs/other.md) [escape](../../outside.md) [encoded](with%20space.md)
[query](other.md?plain=1#section) [case](OTHER.md)

[ref]: missing-ref.md

Write to <someone@example.invalid>, see the note[^note].

[^note]: footnote

Other URIs: [ftp](ftp://example.invalid/missing.md) [host](//example.invalid/missing.md) [tel](tel:+10000000000)
";

const GUIDE_JA: &str = "# ガイド

[英語](other.md) [単一言語](solo.md) [切り替え](guide.md) [同じ言語](other.ja.md#節)
";

#[test]
fn reports_each_violation_with_its_fix() {
  let dir = tempfile::tempdir().unwrap();
  let root = dir.path();
  git(root, &["init", "-q"]);
  write(root, "docs/guide.md", GUIDE);
  write(root, "docs/guide.ja.md", GUIDE_JA);
  for page in ["docs/other.md", "docs/other.ja.md", "docs/solo.md", "docs/with space.md", "tools/run.sh"] {
    write(root, page, "# Page\n");
  }
  write(root, "ignored/notes.md", "[broken](nowhere.md)\n");
  write(root, ".gitignore", "ignored/\n");
  #[cfg(unix)]
  std::os::unix::fs::symlink("docs/guide.md", root.join("LINKED.md")).unwrap();
  git(root, &["add", "-A"]);
  let output = md_links(root);
  assert_eq!(output.status.code(), Some(1));
  assert_eq!(
    String::from_utf8(output.stderr).unwrap(),
    [
      "docs/guide.ja.md:3: ja-to-en: (other.md) link the Japanese page docs/other.ja.md instead",
      "docs/guide.md:3: en-to-ja: (other.ja.md) link the English page docs/other.md instead",
      "docs/guide.md:3: missing: (missing.md) docs/missing.md is not a tracked file or directory",
      "docs/guide.md:13: missing: (missing-ref.md) docs/missing-ref.md is not a tracked file or directory",
      "docs/guide.md:13: missing: (img/missing.png) docs/img/missing.png is not a tracked file or directory",
      "docs/guide.md:14: missing: (../../outside.md) ../../outside.md is not a tracked file or directory",
      "docs/guide.md:15: missing: (OTHER.md) docs/OTHER.md is not a tracked file or directory",
      "md-links: 7 violation(s)",
      "",
    ]
    .join("\n")
  );
}

#[test]
fn accepts_a_clean_tree() {
  let dir = tempfile::tempdir().unwrap();
  let root = dir.path();
  git(root, &["init", "-q"]);
  write(root, "README.md", "English | [日本語](README.ja.md)\n\n[guide](docs/guide.md)\n");
  write(root, "README.ja.md", "[English](README.md) | 日本語\n\n[ガイド](docs/guide.ja.md)\n");
  write(root, "docs/guide.md", "[home](../README.md)\n");
  write(root, "docs/guide.ja.md", "[ホーム](../README.ja.md)\n");
  git(root, &["add", "-A"]);
  let output = md_links(root);
  assert_eq!(String::from_utf8_lossy(&output.stderr), "");
  assert!(output.status.success());
}

#[cfg(unix)]
#[test]
fn rejects_a_symlink_whose_target_is_not_checked() {
  let dir = tempfile::tempdir().unwrap();
  let root = dir.path();
  git(root, &["init", "-q"]);
  write(root, "content.txt", "[bad](missing.md)\n");
  write(root, "docs/page.md", "# Page\n");
  std::os::unix::fs::symlink("content.txt", root.join("README.md")).unwrap();
  std::os::unix::fs::symlink("docs/page.md", root.join("PAGE.md")).unwrap();
  git(root, &["add", "-A"]);
  let output = md_links(root);
  assert_eq!(output.status.code(), Some(1));
  assert_eq!(
    String::from_utf8(output.stderr).unwrap(),
    "README.md: unchecked-symlink: (content.txt) link a tracked Markdown file that is checked itself\n\
     md-links: 1 violation(s)\n"
  );
}

#[cfg(unix)]
#[test]
fn fails_when_a_listed_markdown_file_cannot_be_inspected() {
  use std::os::unix::fs::PermissionsExt;
  let dir = tempfile::tempdir().unwrap();
  let root = dir.path();
  git(root, &["init", "-q"]);
  write(root, "locked/page.md", "[broken](missing.md)\n");
  git(root, &["add", "-A"]);
  let locked = root.join("locked");
  fs::set_permissions(&locked, fs::Permissions::from_mode(0o000)).unwrap();
  let output = md_links(root);
  fs::set_permissions(&locked, fs::Permissions::from_mode(0o755)).unwrap();
  assert_eq!(output.status.code(), Some(1));
  assert_eq!(String::from_utf8(output.stderr).unwrap(), "locked/page.md: Permission denied (os error 13)\n");
}

#[test]
fn rejects_old_crate_paths_in_markdown_and_non_markdown_indexed_files() {
  let dir = tempfile::tempdir().unwrap();
  let root = dir.path();
  git(root, &["init", "-q"]);
  write(
    root,
    "docs/guide.md",
    "# Guide\n\nBadges: https://crates.io/crates/fraktor-actor and https://lib.rs/crates/fraktor-actor-kernel\n",
  );
  write(root, "website/docs/assets/lang-switch.js", "// see crates/fraktor-actor-kernel/src/lib.rs\n");
  git(root, &["add", "-A"]);

  let output = md_links(root);
  assert_eq!(output.status.code(), Some(1));
  let stderr = String::from_utf8(output.stderr).unwrap();
  assert!(stderr.contains("website/docs/assets/lang-switch.js:1:"), "{stderr}");
  assert!(!stderr.contains("docs/guide.md"), "crates.io and lib.rs URLs must not fail: {stderr}");

  // Markdown file containing an unlisted old crate path is also rejected by md-links.
  fs::remove_file(root.join("website/docs/assets/lang-switch.js")).unwrap();
  write(root, "docs/guide.md", "# Guide\n\nSee crates/fraktor-actor-kernel/src/lib.rs\n");
  git(root, &["add", "-A"]);
  let md_out = md_links(root);
  assert_eq!(md_out.status.code(), Some(1));
  let md_err = String::from_utf8(md_out.stderr).unwrap();
  assert!(md_err.contains("docs/guide.md:3:"), "{md_err}");

  // Kills E5: md-links must also reject allowlist count mismatches and stale entries.
  write(
    root,
    "tools/xtask/old-crate-paths.json",
    "{\"entries\":[{\"path\":\"docs/guide.md\",\"category\":\"historical\",\"reason\":\"doc\",\"old_path_lines\":1}]}\n",
  );
  write(
    root,
    "docs/guide.md",
    "# Guide\n\nSee crates/fraktor-actor-kernel/src/lib.rs\nAnd crates/fraktor-actor-kernel/Cargo.toml\n",
  );
  git(root, &["add", "-A"]);
  let mismatch_out = md_links(root);
  assert_eq!(mismatch_out.status.code(), Some(1));
  let mismatch_err = String::from_utf8(mismatch_out.stderr).unwrap();
  assert!(mismatch_err.contains("old crate path line count mismatch"), "{mismatch_err}");

  write(root, "docs/guide.md", "# Guide\n\nUpdated to crates/actor/kernel/src/lib.rs\n");
  git(root, &["add", "-A"]);
  let stale_out = md_links(root);
  assert_eq!(stale_out.status.code(), Some(1));
  let stale_err = String::from_utf8(stale_out.stderr).unwrap();
  assert!(stale_err.contains("stale allowlist entry `docs/guide.md`"), "{stale_err}");
}

#[test]
fn emits_normalized_key_warnings_without_changing_exit_code() {
  let old_ref = concat!("crates/", "fraktor-actor-kernel/src/lib.rs");
  let dir = tempfile::tempdir().unwrap();
  let root = dir.path();
  git(root, &["init", "-q"]);
  write(root, "docs/guide.md", format!("# Guide\n\nSee {old_ref}\n").as_str());
  write(root, "scripts/select.py", format!("# {old_ref}\n# {old_ref}\n").as_str());
  write(root, "tools/select.rs", format!("// {old_ref}\n").as_str());
  write(
    root,
    "tools/xtask/old-crate-paths.json",
    "{\"entries\":[\
     {\"path\":\"docs/guide.md\",\"category\":\"historical\",\"reason\":\"doc\",\"old_path_lines\":1},\
     {\"path\":\"scripts/select.py\",\"category\":\"normalized-key\",\"reason\":\"debt (#2335)\",\"old_path_lines\":2},\
     {\"path\":\"tools/select.rs\",\"category\":\"normalized-key\",\"reason\":\"debt (#2335)\",\"old_path_lines\":1}\
     ]}\n",
  );
  git(root, &["add", "-A"]);

  // Without GITHUB_ACTIONS: 2 warning lines + total on stderr, no stdout annotation, exit 0.
  let local_out = md_links_with_gha(root, false);
  assert!(local_out.status.success(), "stderr={}", String::from_utf8_lossy(&local_out.stderr));
  let local_err = String::from_utf8(local_out.stderr).unwrap();
  let local_stdout = String::from_utf8(local_out.stdout).unwrap();
  assert_eq!(
    local_err,
    "warning[normalized-crate-path-key]: scripts/select.py: 2 line(s) match crates by package-name paths; match real \
     crate paths instead (#2335)\n\
     warning[normalized-crate-path-key]: tools/select.rs: 1 line(s) match crates by package-name paths; match real \
     crate paths instead (#2335)\n\
     warnings by rule: normalized-crate-path-key=2\n"
  );
  assert_eq!(local_stdout, "");

  // With GITHUB_ACTIONS=true: same stderr plus one ::warning annotation on stdout, exit 0.
  let gha_out = md_links_with_gha(root, true);
  assert!(gha_out.status.success(), "stderr={}", String::from_utf8_lossy(&gha_out.stderr));
  let gha_err = String::from_utf8(gha_out.stderr).unwrap();
  let gha_stdout = String::from_utf8(gha_out.stdout).unwrap();
  assert_eq!(gha_err, local_err);
  assert_eq!(
    gha_stdout,
    "::warning file=tools/xtask/old-crate-paths.json,title=Normalized crate-path key debt::2 file(s) still match \
     crates by package-name paths in tools/xtask/old-crate-paths.json; match real crate paths instead (#2335).\n"
  );

  // Unlisted old path: still exits 1 AND still prints the normalized-key warnings and annotation.
  write(root, "scripts/unlisted.py", format!("# {old_ref}\n").as_str());
  git(root, &["add", "-A"]);
  let fail_out = md_links_with_gha(root, true);
  assert_eq!(fail_out.status.code(), Some(1));
  let fail_err = String::from_utf8(fail_out.stderr).unwrap();
  let fail_stdout = String::from_utf8(fail_out.stdout).unwrap();
  assert!(fail_err.contains("scripts/unlisted.py:1:"), "{fail_err}");
  assert!(fail_err.contains("warning[normalized-crate-path-key]: scripts/select.py: 2 line(s)"), "{fail_err}");
  assert!(fail_err.contains("warnings by rule: normalized-crate-path-key=2"), "{fail_err}");
  assert!(fail_stdout.starts_with("::warning file=tools/xtask/old-crate-paths.json,title="), "{fail_stdout}");

  // Tree with only non-normalized-key entries: prints no warning and no annotation even in GHA.
  fs::remove_file(root.join("scripts/unlisted.py")).unwrap();
  fs::remove_file(root.join("scripts/select.py")).unwrap();
  fs::remove_file(root.join("tools/select.rs")).unwrap();
  write(
    root,
    "tools/xtask/old-crate-paths.json",
    "{\"entries\":[{\"path\":\"docs/guide.md\",\"category\":\"historical\",\"reason\":\"doc\",\"old_path_lines\":1}]}\n",
  );
  git(root, &["add", "-A"]);
  let clean_out = md_links_with_gha(root, true);
  assert!(clean_out.status.success(), "stderr={}", String::from_utf8_lossy(&clean_out.stderr));
  assert_eq!(String::from_utf8(clean_out.stderr).unwrap(), "");
  assert_eq!(String::from_utf8(clean_out.stdout).unwrap(), "");
}

#[test]
fn handles_gitattributes_unstaged_deleted_and_nul_files() {
  let old_ref = concat!("crates/", "fraktor-actor-kernel/src/lib.rs");
  let dir = tempfile::tempdir().unwrap();
  let root = dir.path();
  git(root, &["init", "-q"]);
  write(root, "README.md", "# Readme\n");

  // `.gitattributes` `-diff` must not hide an old crate path.
  write(root, ".gitattributes", "note.txt -diff\n");
  write(root, "note.txt", &format!("see {old_ref}\n"));
  git(root, &["add", "-A"]);
  let attr_out = md_links(root);
  assert_eq!(attr_out.status.code(), Some(1));
  let attr_err = String::from_utf8(attr_out.stderr).unwrap();
  assert!(attr_err.contains("note.txt:1:"), "{attr_err}");

  // Unstaged old crate path in a tracked file must be rejected.
  write(root, "note.txt", "clean\n");
  write(root, "tracked.txt", "clean\n");
  git(root, &["add", "-A"]);
  write(root, "tracked.txt", &format!("unstaged {old_ref}\n"));
  let unstaged_out = md_links(root);
  assert_eq!(unstaged_out.status.code(), Some(1));
  let unstaged_err = String::from_utf8(unstaged_out.stderr).unwrap();
  assert!(unstaged_err.contains("tracked.txt:1:"), "{unstaged_err}");

  // Tracked file deleted from working tree still passes.
  write(root, "tracked.txt", "clean\n");
  write(root, "gone.txt", &format!("{old_ref}\n"));
  git(root, &["add", "-A"]);
  fs::remove_file(root.join("gone.txt")).unwrap();
  let deleted_out = md_links(root);
  assert!(deleted_out.status.success(), "stderr={}", String::from_utf8_lossy(&deleted_out.stderr));

  // Indexed file containing a NUL byte stays ignored.
  let mut bin = b"bin\0".to_vec();
  bin.extend_from_slice(old_ref.as_bytes());
  bin.push(b'\n');
  fs::write(root.join("blob.bin"), &bin).unwrap();
  git(root, &["add", "blob.bin"]);
  let nul_out = md_links(root);
  assert!(nul_out.status.success(), "stderr={}", String::from_utf8_lossy(&nul_out.stderr));

  // Tracked file whose name contains a backslash must be opened at its literal name (Unix).
  #[cfg(unix)]
  {
    write(root, r"a\b.txt", &format!("see {old_ref}\n"));
    git(root, &["add", r"a\b.txt"]);
    let bs_out = md_links(root);
    assert_eq!(bs_out.status.code(), Some(1));
    let bs_err = String::from_utf8(bs_out.stderr).unwrap();
    assert!(bs_err.contains(r"a\b.txt:1:"), "{bs_err}");
  }
}
