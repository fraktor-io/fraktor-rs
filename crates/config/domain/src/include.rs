// SPDX-License-Identifier: Apache-2.0

//! File selection for the configuration factory and `include` statements. Includes also have a path policy,
//! rules for URLs and missing targets, and limits on nesting and the number of bytes read.

mod authority_rule;
mod byte_scan;
mod char_scan;
mod file_selection;
mod include_budget;
mod include_error;
mod include_finding;
mod include_format;
mod include_path_policy;
mod ipv6_rule;
mod path_verdict;
mod target_base;
mod url_rule;
mod url_verdict;

pub use file_selection::FileSelection;
pub use include_budget::IncludeBudget;
pub use include_error::IncludeError;
pub use include_finding::IncludeFinding;
pub use include_format::IncludeFormat;
pub use include_path_policy::IncludePathPolicy;
pub use path_verdict::PathVerdict;
pub use target_base::TargetBase;
pub use url_rule::UrlRule;
pub use url_verdict::UrlVerdict;
