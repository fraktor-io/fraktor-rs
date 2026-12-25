// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2009-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

// How the failure of a second registration of a typed watcher renders the
// registered and the requested termination message (#1574).
//
// Correspondence with Apache Pekko v2.0.0:
//
// | Model action | Pekko v2.0.0 source                                         | fraktor-actor-typed                    |
// |--------------|-------------------------------------------------------------|----------------------------------------|
// | watchWith    | actor-typed/.../internal/adapter/ActorContextAdapter.scala  | ActorContext::watch_with /             |
// |              | (watchWith), actor/dungeon/DeathWatch.scala:40-62           | watch_with_debug                       |
// | (failure)    | actor/dungeon/DeathWatch.scala:126-131 (checkWatchingSame)  | WatchNotice::check_watching_same       |
//
// checkWatchingSame throws IllegalStateException with "termination message
// was not overwritten from [$previous] to [$newMessage]", where each side is
// the `toString` of an Option: None for a plain watch, Some(message) for
// watchWith. Rust asks nothing of a typed message to print it, so a message
// of watch_with is rendered by the name of the actor's message type
// ("Message" here), and a message of watch_with_debug by its Debug value
// ("first" or "second" here). Neither side ever names the envelope the
// typed adapter hands the kernel ("Envelope" here).
//
// The three Rust-specific abnormal transitions do not reach the text: the
// envelope is rendered while no one else holds it (the watcher is the only
// actor that runs watch_with), it lends its message out of its lock so the
// user's Debug runs as a callback with no lock held and puts the message
// back on drop, even on a panic, and an envelope found empty (its message
// still lent out) renders the name of the type, the default label. The
// erased_watch_message_test unit tests cover these; the model has no empty
// envelope.
//
// "plain" is a plain watch, which registers no message. The failure stops
// the watcher (the typed default supervision), and the registration stays as
// it was. Which requests fail is watch_with_registration.qnt's business; this
// spec models only the text of the failure.
module watch_with_failure_text {
  pure val Requests = Set("plain", "first", "second")

  var started: bool
  var debug: bool
  var registered: str
  var stopped: bool
  var fromText: str
  var toText: str

  /// The text a side of the failure renders `request` with.
  pure def label(withDebug: bool, request: str): str =
    if (request == "plain") "None" else if (withDebug) request else "Message"

  /// The labels before #1574: the kernel rendered the envelope.
  pure def bugLabel(withDebug: bool, request: str): str =
    if (request == "plain") "None" else "Envelope"

  action init = all {
    started' = false,
    debug' = false,
    registered' = "none",
    stopped' = false,
    fromText' = "",
    toText' = "",
  }

  // A watcher starts, registering its messages with watch_with_debug or
  // with watch_with.
  action start(withDebug: bool): bool = all {
    not(started),
    started' = true,
    debug' = withDebug,
    registered' = registered,
    stopped' = stopped,
    fromText' = fromText,
    toText' = toText,
  }

  action requestRendered(request: str, buggy: bool): bool = all {
    started,
    not(stopped),
    debug' = debug,
    started' = started,
    if (registered == "none" or registered == request) all {
      registered' = request,
      stopped' = false,
      fromText' = fromText,
      toText' = toText,
    } else all {
      registered' = registered,
      stopped' = true,
      fromText' = if (buggy) bugLabel(debug, registered) else label(debug, registered),
      toText' = if (buggy) bugLabel(debug, request) else label(debug, request),
    },
  }

  // The watcher watches the target with `request`.
  action watchWith(request: str): bool = requestRendered(request, false)

  // Before #1574: the same request, rendered with the envelope's name.
  action watchWithBugRendersEnvelope(request: str): bool = requestRendered(request, true)

  action step = any {
    nondet withDebug = Set(true, false).oneOf()
    start(withDebug),
    nondet request = Requests.oneOf()
    watchWith(request),
  }

  // No side of a failure names the envelope.
  val noEnvelope = fromText != "Envelope" and toText != "Envelope"
  // The registered side renders the registration the failure kept.
  val fromIsRegistered = not(stopped) or fromText == label(debug, registered)
  // A watcher of watch_with renders its messages by type, and a watcher of
  // watch_with_debug by value.
  val toAsTheWatcherSays =
    not(stopped) or (if (debug) Set("None", "first", "second").contains(toText) else Set("None", "Message").contains(toText))
  val invariant = noEnvelope and fromIsRegistered and toAsTheWatcherSays

  // "fail when watchWitch is used after watchWith with different termination
  // message": watch_with renders both sides by type.
  run differentMessageTest =
    init
      .then(start(false))
      .then(watchWith("first"))
      .then(watchWith("second"))
      .expect(stopped and fromText == "Message" and toText == "Message")

  // "fail when watch is used after watchWith on same subject".
  run plainAfterMessageTest =
    init
      .then(start(false))
      .then(watchWith("first"))
      .then(watchWith("plain"))
      .expect(stopped and fromText == "Message" and toText == "None")

  // "fail when watchWith is used after watch on same subject".
  run messageAfterPlainTest =
    init
      .then(start(false))
      .then(watchWith("plain"))
      .then(watchWith("first"))
      .expect(stopped and fromText == "None" and toText == "Message")

  // watch_with_debug renders both sides by value, and an equal request
  // changes nothing.
  run debugValuesTest =
    init
      .then(start(true))
      .then(watchWith("first"))
      .then(watchWith("first"))
      .then(watchWith("second"))
      .expect(stopped and fromText == "first" and toText == "second")

  // #1574: the failure named the envelope on both sides.
  run bugRendersEnvelopeTest =
    init
      .then(start(false))
      .then(watchWithBugRendersEnvelope("first"))
      .then(watchWithBugRendersEnvelope("second"))
      .expect(fromText == "Envelope" and toText == "Envelope" and not(noEnvelope) and not(invariant))
}
