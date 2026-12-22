// SPDX-License-Identifier: Apache-2.0
// spec-kind: impl
// The unsubscriber publishes Debug within its Register turn before watching
// (Pekko v2.0.0 EventStreamUnsubscriber.scala:39-47). A Register followed by
// Kill is already in its unbounded mailbox. Finishing the active turn leaves
// the next envelope at the head of the queue (dispatch/Mailbox.scala:277-292,
// 675-689). ActorCell.scala:594 handles Kill when its turn comes.
module unsubscriber_delivery_order {
  var publishing: bool
  var pending: List[str]
  var first: str

  action init = all {
    publishing' = true,
    pending' = ["register", "kill"],
    first' = "none",
  }

  action finishPublication = all {
    publishing,
    publishing' = false,
    pending' = pending,
    first' = first,
  }

  action takeNext = all {
    not(publishing) and first == "none" and pending.length() > 0,
    first' = pending.head(),
    pending' = pending.tail(),
    publishing' = publishing,
  }

  action step = any { finishPublication, takeNext }

  val invariant = first == "none" or first == "register"

  run restoresNoticeTest = init.then(finishPublication).then(takeNext)
    .expect(first == "register" and invariant)
}
