// SPDX-License-Identifier: Apache-2.0
use std::{
  fs,
  path::Path,
  process::{Command, Output},
};

use serde_json::{json, Value};

/// The committed stand-in for `tokei`, which prints `$MOCK/sample.json`.
/// A test must not run a file it has just written: a child that another test forks at that moment
/// still holds it open for writing (`ETXTBSY`, #2337).
const STUBS: &str = concat!(env!("CARGO_MANIFEST_DIR"), "/tests/line-count-stubs");

fn run_with(report: &Value) -> (Output, tempfile::TempDir) {
  let dir = tempfile::tempdir().unwrap();
  fs::write(dir.path().join("sample.json"), report.to_string()).unwrap();
  let summary = dir.path().join("summary.md");
  fs::write(&summary, "").unwrap();
  let path = format!("{STUBS}:{}", std::env::var("PATH").unwrap_or_default());
  let output = Command::new(env!("CARGO_BIN_EXE_line-count"))
    .arg(dir.path().join("loc.json"))
    .env("PATH", path)
    .env("MOCK", dir.path())
    .env("GITHUB_STEP_SUMMARY", &summary)
    .env("GITHUB_SHA", "a".repeat(40))
    .env("GITHUB_REF_NAME", "main")
    .output()
    .unwrap();
  (output, dir)
}

#[test]
fn writes_loc_json_and_markdown_summary_including_embedded_blobs() {
  let report = json!({
    "Rust": {
      "blanks": 2,
      "code": 10,
      "comments": 3,
      "reports": [{"name": "src/lib.rs"}],
      "children": {
        "Markdown": [
          {
            "stats": {
              "blanks": 1,
              "code": 0,
              "comments": 4,
              "blobs": {"Rust": {"blanks": 0, "code": 2, "comments": 1, "blobs": {}}}
            }
          }
        ]
      }
    },
    "Total": {"blanks": 3, "code": 12, "comments": 8}
  });
  let (output, dir) = run_with(&report);
  assert!(output.status.success(), "{}", String::from_utf8_lossy(&output.stderr));
  assert_eq!(fs::read_to_string(dir.path().join("loc.json")).unwrap(), report.to_string());
  let summary = fs::read_to_string(dir.path().join("summary.md")).unwrap();
  assert!(summary.contains("- Commit: `aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa` (`main`)"), "{summary}");
  assert!(summary.contains("- Tool: `tokei 12.1.2`"), "{summary}");
  assert!(summary.contains("| Rust | 1 | 23 | 12 | 8 | 3 |"), "{summary}");
  assert!(summary.contains("| **Total** | **1** | **23** | **12** | **8** | **3** |"), "{summary}");
}

#[test]
fn rejects_zero_total_before_writing_the_report_or_summary() {
  let report = json!({"Rust": {"code": 0, "reports": []}, "Total": {"code": 0}});
  let (output, dir) = run_with(&report);
  assert_eq!(output.status.code(), Some(1));
  assert!(String::from_utf8_lossy(&output.stderr).contains("positive Total.code"));
  assert!(!Path::new(&dir.path().join("loc.json")).exists());
  assert_eq!(fs::read_to_string(dir.path().join("summary.md")).unwrap(), "");
}
