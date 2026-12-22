// SPDX-License-Identifier: Apache-2.0
//! Check identities shared by Draft Ready and the workflow inventory check.

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum SkipPolicy {
  Required,
  Optional,
  DraftOnly,
  DraftOrDocs,
  DraftOrDocsOrPassingCode,
  CodeJob,
  DocsJob,
  Veil,
  CiSuccessTag,
}

#[derive(Clone, Copy, Debug)]
pub struct DraftCheck<'a> {
  pub name:     &'a str,
  pub workflow: Option<&'a str>,
  pub policy:   SkipPolicy,
}

/// Check whether the table recognizes a possibly skipped name and its workflow.
/// Draft Ready requires a successful run for entries classified as required.
pub fn is_registered(name: &str, workflow: &str, checks: &[DraftCheck<'_>]) -> bool {
  checks.iter().any(|check| matches_pair(name, workflow, check.name, check.workflow))
}

fn matches_pair(name: &str, workflow: &str, known_name: &str, known_workflow: Option<&str>) -> bool {
  name == known_name
    && match known_workflow {
      | None => true,
      | Some(origin) => origin == workflow,
    }
}
