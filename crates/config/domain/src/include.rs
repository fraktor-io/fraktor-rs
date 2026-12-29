// SPDX-License-Identifier: Apache-2.0

//! Decisions about `include` statements per `HOCON.md` "Include syntax": which texts `url()` takes, which paths
//! `file()` may name, and how deep and how much includes may read.

mod authority_rule;
mod byte_scan;
mod char_scan;
mod include_budget;
mod include_error;
mod include_path_policy;
mod ipv6_rule;
mod path_verdict;
mod url_rule;
mod url_verdict;

pub use include_budget::IncludeBudget;
pub use include_error::IncludeError;
pub use include_path_policy::IncludePathPolicy;
pub use path_verdict::PathVerdict;
pub use url_rule::UrlRule;
pub use url_verdict::UrlVerdict;
