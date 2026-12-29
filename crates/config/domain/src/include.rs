// SPDX-License-Identifier: Apache-2.0

//! Decisions about `include` statements per `HOCON.md` "Include syntax": which texts `url()` takes, which paths
//! `file()` may name, where a name starts, what a missing target stands for, and how deep and how much includes may read.

mod authority_rule;
mod byte_scan;
mod char_scan;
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

pub use include_budget::IncludeBudget;
pub use include_error::IncludeError;
pub use include_finding::IncludeFinding;
pub use include_format::IncludeFormat;
pub use include_path_policy::IncludePathPolicy;
pub use path_verdict::PathVerdict;
pub use target_base::TargetBase;
pub use url_rule::UrlRule;
pub use url_verdict::UrlVerdict;
