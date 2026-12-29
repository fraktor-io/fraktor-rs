// SPDX-License-Identifier: Apache-2.0
//! Whether a changed path is documentation, the rule of section 3 of
//! `docs/design/ci-md-only-skip-design.md` that `_is_docs_only_path` in
//! `scripts/select_pr_ci_jobs.py` holds as well. Paths are bytes, so that the matching itself is
//! translated to Lean.

const LEDGER_DATA: [u8; 17] = *b"ledger/nodes.yaml";
const WEBSITE: [u8; 8] = *b"website/";
const SEMANTIC_VERIFY: [u8; 26] = *b"tools/doc-semantic-verify/";
const QUINT_SUFFIX: [u8; 4] = *b".qnt";
const GITHUB: [u8; 8] = *b".github/";
const GITHUB_ACTIONS: [u8; 16] = *b".github/actions/";
const GITHUB_TESTS: [u8; 14] = *b".github/tests/";
const CODEOWNERS: [u8; 18] = *b".github/CODEOWNERS";
const ISSUE_TEMPLATES: [u8; 23] = *b".github/ISSUE_TEMPLATE/";
const YAML_SUFFIX: [u8; 5] = *b".yaml";
const YML_SUFFIX: [u8; 4] = *b".yml";
const MARKDOWN_SUFFIX: [u8; 3] = *b".md";
const PNG_SUFFIX: [u8; 4] = *b".png";
const SPEC_KIND_PAGE: [u8; 24] = *b"docs/design/spec-kind.md";
const SPEC_KIND_PAGE_JA: [u8; 27] = *b"docs/design/spec-kind.ja.md";
const CRATES: [u8; 7] = *b"crates/";
const TOOLS: [u8; 6] = *b"tools/";
const SOURCES: [u8; 5] = *b"/src/";
const TESTS: [u8; 7] = *b"/tests/";

/// Whether a change of `path` is a documentation change. The caller passes `regular` only for a
/// regular file, never for a symbolic link or a submodule, so neither of the two passes.
pub fn is_docs_change(path: &[u8], regular: bool) -> bool {
  regular && is_docs_path(path)
}

/// Whether `path` names documentation the Clippy selection may skip (#1656), or the ledger data
/// whose every check `check_fast_gates.sh --docs-only` runs.
pub fn is_docs_path(path: &[u8]) -> bool {
  if equal(path, &LEDGER_DATA) {
    return true;
  }
  if starts_with(path, &WEBSITE) || starts_with(path, &SEMANTIC_VERIFY) {
    return !ends_with(path, &QUINT_SUFFIX);
  }
  if starts_with(path, &GITHUB) {
    return is_github_docs(path);
  }
  is_text_or_image(path) && !is_read_by_tests(path) && !is_code_directory(path)
}

/// Text and the images it shows: the file names that are documentation outside the excluded
/// directories, as `DOCS_ONLY_SUFFIXES` in `scripts/select_pr_ci_jobs.py`.
pub fn is_text_or_image(path: &[u8]) -> bool {
  ends_with(path, &MARKDOWN_SUFFIX) || ends_with(path, &PNG_SUFFIX)
}

/// The files under `.github/` that nothing executes (#418), as `_is_allowed_github_docs_path` in
/// `scripts/select_pr_ci_jobs.py`.
fn is_github_docs(path: &[u8]) -> bool {
  if starts_with(path, &GITHUB_ACTIONS) || starts_with(path, &GITHUB_TESTS) {
    return false;
  }
  equal(path, &CODEOWNERS) || ends_with(path, &MARKDOWN_SUFFIX) || is_issue_template(path)
}

fn is_issue_template(path: &[u8]) -> bool {
  starts_with(path, &ISSUE_TEMPLATES) && (ends_with(path, &YAML_SUFFIX) || ends_with(path, &YML_SUFFIX))
}

/// The pages whose templates the tests of `qnt-spec-lint` read (#3000).
pub fn is_read_by_tests(path: &[u8]) -> bool {
  equal(path, &SPEC_KIND_PAGE) || equal(path, &SPEC_KIND_PAGE_JA)
}

/// The directories whose text files a build or a test may read.
fn is_code_directory(path: &[u8]) -> bool {
  starts_with(path, &CRATES) || (starts_with(path, &TOOLS) && (contains(path, &SOURCES) || contains(path, &TESTS)))
}

fn starts_with(text: &[u8], prefix: &[u8]) -> bool {
  if prefix.len() > text.len() {
    return false;
  }
  let (start, _) = text.split_at(prefix.len());
  equal(start, prefix)
}

fn ends_with(text: &[u8], suffix: &[u8]) -> bool {
  if suffix.len() > text.len() {
    return false;
  }
  let (_, end) = text.split_at(text.len() - suffix.len());
  equal(end, suffix)
}

/// Whether `text` holds the nonempty `part` somewhere.
fn contains(text: &[u8], part: &[u8]) -> bool {
  let mut index = 0;
  while index < text.len() {
    let (_, rest) = text.split_at(index);
    if starts_with(rest, part) {
      return true;
    }
    index += 1;
  }
  false
}

fn equal(left: &[u8], right: &[u8]) -> bool {
  if left.len() != right.len() {
    return false;
  }
  let mut index = 0;
  while index < left.len() {
    if left[index] != right[index] {
      return false;
    }
    index += 1;
  }
  true
}
