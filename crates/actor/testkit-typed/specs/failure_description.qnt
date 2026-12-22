// spec-kind: interface
// How the system of an ActorTestKit describes the value a typed actor panics
// with, in the Error it publishes for the failure (#1796).
//
// Pekko v2.0.0 logs a failure with the exception's getMessage and names its
// class (actor/FaultHandling.scala:404-412 logFailure, and
// actor/dungeon/FaultHandling.scala:256 Error(e, ..., e.getMessage)). Every
// Throwable has both. A Rust panic carries a Box<dyn Any + Send>: the system
// reads a &str or a String as text, and a Box<dyn Error + Send + Sync>
// through Display. Any other value is described only when the system's
// FailureDescriptions lists its type; an unlisted one keeps no text and is
// named after the erased box.
//
// The test kit stands for Pekko's TestException with its own TestException,
// so every kit's system lists it, whatever the setup it is given lists. A
// setup the kit is given (ActorTestKit(name, customConfig)) keeps the types
// it lists.
//
// A failure is "described" when its Error carries the value's own text and
// names the value's own type.
module failure_description {
  // The values an actor can panic with: text (&str or String), the test
  // kit's TestException, a boxed error, a type the given setup lists, and a
  // type no setup lists.
  pure val Kinds = Set("text", "testException", "boxedError", "listed", "unlisted")

  var started: bool
  var setupLists: bool
  var kinds: List[str]
  var described: List[bool]

  // Whether the kit's system describes a value of `kind`, when the setup it
  // was given lists the "listed" type or not.
  pure def describes(lists: bool, kind: str): bool =
    kind == "text" or kind == "boxedError" or kind == "testException" or (kind == "listed" and lists)

  action init = all {
    started' = false,
    setupLists' = false,
    kinds' = [],
    described' = [],
  }

  // A test kit starts, with a setup that lists the "listed" type or not.
  action start(lists: bool): bool = all {
    not(started),
    started' = true,
    setupLists' = lists,
    kinds' = kinds,
    described' = described,
  }

  // An actor of the kit fails with a value of `kind`, and the system
  // publishes the Error of the failure.
  action panicWith(kind: str): bool = all {
    started,
    started' = started,
    setupLists' = setupLists,
    kinds' = kinds.append(kind),
    described' = described.append(describes(setupLists, kind)),
  }

  // Before #1796: the kit's system was built without a setup, so it listed
  // no type, and a TestException kept no text.
  action panicWithBugListsNoTestException(kind: str): bool = all {
    started,
    started' = started,
    setupLists' = setupLists,
    kinds' = kinds.append(kind),
    described' = described.append(kind == "text" or kind == "boxedError" or (kind == "listed" and setupLists)),
  }

  action step = any {
    nondet lists = Set(true, false).oneOf()
    start(lists),
    nondet kind = Kinds.oneOf()
    panicWith(kind),
  }

  // A TestException and a text are always described, and an unlisted type
  // never is.
  val testExceptionDescribed =
    kinds.indices().forall(i => kinds[i] != "testException" or described[i])
  val textDescribed = kinds.indices().forall(i => kinds[i] != "text" or described[i])
  val unlistedUndescribed = kinds.indices().forall(i => kinds[i] != "unlisted" or not(described[i]))
  // A listed type is described exactly when the given setup lists it.
  val listedAsTheSetupSays = kinds.indices().forall(i => kinds[i] != "listed" or described[i] == setupLists)
  val invariant = testExceptionDescribed and textDescribed and unlistedUndescribed and listedAsTheSetupSays

  // StashSpec's "signal PostStop to the latest unstashed behavior on
  // failure" logs a TestException's message: a kit with no setup describes
  // it.
  run testExceptionTest =
    init
      .then(start(false))
      .then(panicWith("testException"))
      .then(panicWith("text"))
      .expect(described == [true, true])

  // A boxed error is described, and an unlisted type is not.
  run unlistedTest =
    init
      .then(start(false))
      .then(panicWith("boxedError"))
      .then(panicWith("listed"))
      .then(panicWith("unlisted"))
      .expect(described == [true, false, false])

  // A kit given a setup keeps the type it lists and still describes a
  // TestException.
  run setupListsTest =
    init
      .then(start(true))
      .then(panicWith("listed"))
      .then(panicWith("testException"))
      .then(panicWith("unlisted"))
      .expect(described == [true, true, false])

  // #1796: a kit whose system lists no TestException publishes its failure
  // without the message, as StashSpec's LoggingTestKit expectation saw.
  run bugKitListsNoTestExceptionTest =
    init
      .then(start(false))
      .then(panicWithBugListsNoTestException("testException"))
      .expect(described == [false] and not(testExceptionDescribed) and not(invariant))
}
