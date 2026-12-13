// SPDX-License-Identifier: Apache-2.0

//! Typed in-memory bank shared by the `typed_mini_bank_account` example and its tests.
//!
//! Origin:
//! No Pekko counterpart (fraktor extension) - no direct non-persistent actor-only counterpart exists in Pekko v2.0.0.

mod account;
mod account_command;
mod account_reply;
mod bank;
mod bank_command;
mod bank_reply;

pub use account::Account;
pub use account_command::AccountCommand;
pub use account_reply::AccountReply;
pub use bank::Bank;
pub use bank_command::BankCommand;
pub use bank_reply::BankReply;
