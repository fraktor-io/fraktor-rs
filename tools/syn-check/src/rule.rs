use crate::{check_context::CheckContext, sink::Sink, source_file::SourceFile};

/// One structure rule. The checker calls `check` once per file.
pub trait Rule {
  /// The id used on the command line and in the JSON output. Kebab case,
  /// for example `type-per-file`.
  fn id(&self) -> &'static str;

  /// Actionable remediation guidance describing the concrete code fix for this rule.
  fn help(&self) -> &'static str;

  /// Whether the rule runs when the command line does not select rules.
  /// Experimental rules return `false`.
  fn default_enabled(&self) -> bool {
    true
  }

  /// Whether findings are warnings, which every run prints but which do not fail it.
  fn warn_only(&self) -> bool {
    false
  }

  fn check(&self, file: &SourceFile, cx: &CheckContext<'_>, sink: &mut Sink);
}
