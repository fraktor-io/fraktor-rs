// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2018-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Which name is asked for next, and of which name server, until a resolution ends.

mod address_scope;
mod answer_cache;
mod attempt_replies;
mod attempt_verdict;
mod numeric_name;
mod question_kind;
mod question_reply;
mod resolution_cursor;
mod resolution_state;
mod search_candidate;
mod search_plan;
mod zone;

pub use address_scope::AddressScope;
pub use answer_cache::AnswerCache;
pub use attempt_replies::AttemptReplies;
pub use attempt_verdict::AttemptVerdict;
pub use numeric_name::NumericName;
pub use question_kind::QuestionKind;
pub use question_reply::QuestionReply;
pub use resolution_cursor::ResolutionCursor;
pub use resolution_state::ResolutionState;
pub use search_candidate::SearchCandidate;
pub use search_plan::SearchPlan;
