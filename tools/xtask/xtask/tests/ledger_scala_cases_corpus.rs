// SPDX-License-Identifier: Apache-2.0
//! The reader reads every Scala original of the Pekko v2.0.0 checkout exactly as the Python
//! scanner it replaced did (#1183), and the cases in `assertAllStagesStopped` besides: the same
//! cases under the same headings, or the same reason.

use std::{
  fs,
  path::{Path, PathBuf},
};

use ledger_scala_cases_domain::{read_scala_cases, ScalaCases, StepsPerCharacter};
use sha2::{Digest, Sha256};

fn scala_files(dir: &Path, out: &mut Vec<PathBuf>) {
  for entry in fs::read_dir(dir).unwrap() {
    let path = entry.unwrap().path();
    if path.is_dir() {
      scala_files(&path, out);
    } else if path.extension().is_some_and(|e| e == "scala") {
      out.push(path);
    }
  }
}

/// One file's result as a line of the digest: the reason, or the cases in order, each as an
/// optional heading and a name.
fn outcome(read: &ScalaCases) -> String {
  match read {
    | ScalaCases::Unreadable(reason) => format!("unreadable\u{1f}{reason}"),
    | ScalaCases::Read(read) => {
      let mut found: Vec<(Option<&str>, &str)> =
        read.cases.iter().map(|(heading, name)| (heading.map(|h| read.headings[h].as_str()), name.as_str())).collect();
      found.sort();
      let cases: Vec<String> = found
        .iter()
        .map(|(heading, name)| format!("{}\u{1f}{name}", heading.map_or(String::new(), |h| format!("1{h}"))))
        .collect();
      format!("read\u{1f}{}", cases.join("\u{1e}"))
    },
  }
}

/// The digest and the counts were first taken from the Python scanner on the same checkout before
/// it was deleted. They then took in one more form, `in assertAllStagesStopped {`, which the
/// scanner refused: only the 13 files where the reader used to stop at that line changed.
#[test]
#[ignore = "reads the Pekko v2.0.0 checkout under pekko/, which the ledger fast gate prepares"]
fn the_pekko_originals_read_as_the_python_scanner_read_them() {
  let root = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../../pekko");
  assert!(root.is_dir(), "no Pekko checkout at {}: run tools/pekko-source/prepare_pekko_source.sh", root.display());
  let mut files = vec![];
  scala_files(&root, &mut files);
  let mut relative: Vec<(String, PathBuf)> =
    files.into_iter().map(|p| (p.strip_prefix(&root).unwrap().to_string_lossy().replace('\\', "/"), p)).collect();
  relative.sort();
  let (mut digest, mut readable, mut cases) = (Sha256::new(), 0, 0);
  for (name, path) in &relative {
    let text = fs::read_to_string(path).unwrap().replace("\r\n", "\n").replace('\r', "\n");
    for require_heading in [false, true] {
      let read = read_scala_cases(&text, require_heading, StepsPerCharacter::LEDGER);
      if let ScalaCases::Read(found) = &read {
        readable += 1;
        cases += found.cases.len();
      }
      digest.update(format!("{name}\t{}\t{}\n", u8::from(require_heading), outcome(&read)).as_bytes());
    }
  }
  assert_eq!(
    (relative.len(), readable, cases, format!("{:x}", digest.finalize())),
    (2841, 1964, 12106, "f99c6779ed7831133d78e4df5943bc88cf24fd9fba8fd9cd6db387004523d4d8".to_owned())
  );
}
