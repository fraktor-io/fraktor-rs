// SPDX-License-Identifier: Apache-2.0

//! Typed examples of the `Props` selectors: `DispatcherSelector` and `MailboxSelector`
//! (Pekko `actor/typed/Props.scala`).

mod dispatcher_selection;
mod mailbox_selection;

pub use dispatcher_selection::{observe_dispatcher_selection, observe_dispatcher_with_mailbox};
pub use mailbox_selection::{mailbox_selection_parent, mailbox_selection_setup};
