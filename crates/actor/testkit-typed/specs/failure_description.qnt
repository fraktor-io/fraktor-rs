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
// The value reaches the system by one of three routes:
// - "plain": no supervisor stands between the actor and the system.
// - "supervised": a supervisor of another failure type lets it through.
//   `AbstractSupervisor` catches only the class it handles, so the Throwable
//   leaves it unchanged (Supervision.scala:148-151, 166-170; #2580).
// - "unstashed": a behavior that handles an unstashed message throws it, and
//   ActorAdapter.handleUnstashException (lines 156-166) throws the cause.
// The route changes nothing: the parent logs `e.getMessage` of the same
// exception (ActorAdapter.scala:236-261).
//
// An outcome is what the Error carries: "own" is the value's own text and
// type name, "erased" no text and the name of the erased box, and
// "placeholder" anything else.
//
// Deliberate differences: every Throwable has a message and a class, and a Rust
// panic value of an arbitrary type gives neither. The types that a system lists
// in FailureDescriptions stand for them, and an unlisted type is "erased".
//
// Rust-specific abnormal transitions (#2254): a value is described on the
// thread that catches it, before the actor's next step, so nothing is in
// flight; no Drop decides an outcome; a description runs no actor code.
module failure_description {
  // The values an actor can panic with: text (&str or String), the test
  // kit's TestException, a boxed error, a type the given setup lists, and a
  // type no setup lists.
  pure val Kinds = Set("text", "testException", "boxedError", "listed", "unlisted")
  pure val Routes = Set("plain", "supervised", "unstashed")

  // A rule that is broken on purpose, or "none".
  var broken: str
  var started: bool
  var setupLists: bool
  var failures: List[{ kind: str, route: str }]
  var described: List[str]

  // How the kit's system describes a value of `kind`, when the setup it was
  // given lists the "listed" type or not.
  pure def describes(lists: bool, kind: str): str =
    if (Set("text", "boxedError", "testException").contains(kind) or (kind == "listed" and lists)) "own"
    else "erased"

  pure def outcome(rule: str, lists: bool, kind: str, route: str): str =
    // Before #1796: the kit's system listed no type of its own.
    if (rule == "kitListsNothing" and kind == "testException") "erased"
    // Before #2580: the supervisor returned the panic it caught as an error,
    // which was not described and showed `<panic>`. Only a text was kept.
    else if (rule == "supervisorHides" and route == "supervised" and kind != "text") "placeholder"
    // Before #2580: raising the error again after an unstash described a
    // listed value, and named any other `<panic>`.
    else if (rule == "unstashHides" and route == "unstashed" and describes(lists, kind) == "erased") "placeholder"
    else describes(lists, kind)

  action initWith(rule: str): bool = all {
    broken' = rule,
    started' = false,
    setupLists' = false,
    failures' = [],
    described' = [],
  }

  action init = initWith("none")
  action initKitListsNothing = initWith("kitListsNothing")
  action initSupervisorHides = initWith("supervisorHides")
  action initUnstashHides = initWith("unstashHides")

  action startWith(lists: bool): bool = all {
    not(started),
    broken' = broken,
    started' = true,
    setupLists' = lists,
    failures' = failures,
    described' = described,
  }

  // A test kit starts, with a setup that lists the "listed" type or not.
  action startListing = startWith(true)
  action startPlain = startWith(false)

  // An actor of the kit fails with a value of `kind`, and the system
  // publishes the Error of the failure.
  action panicWith(kind: str, route: str): bool = all {
    started,
    broken' = broken,
    started' = started,
    setupLists' = setupLists,
    failures' = failures.append({ kind: kind, route: route }),
    described' = described.append(outcome(broken, setupLists, kind, route)),
  }

  action step = any {
    startListing,
    startPlain,
    nondet kind = Kinds.oneOf()
    nondet route = Routes.oneOf()
    panicWith(kind, route),
  }

  // A TestException, a boxed error and a text keep their own text.
  val alwaysOwn = failures.indices().forall(i =>
    Set("text", "testException", "boxedError").contains(failures[i].kind) implies described[i] == "own"
  )
  val unlistedErased = failures.indices().forall(i => failures[i].kind == "unlisted" implies described[i] == "erased")
  // A listed type is described exactly when the given setup lists it.
  val listedAsTheSetupSays = failures.indices().forall(i =>
    failures[i].kind == "listed" implies described[i] == (if (setupLists) "own" else "erased")
  )
  // The same value has the same description on every route.
  val routeChangesNothing = failures.indices().forall(i => failures.indices().forall(j =>
    failures[i].kind == failures[j].kind implies described[i] == described[j]
  ))
  val invariant = alwaysOwn and unlistedErased and listedAsTheSetupSays and routeChangesNothing

  // StashSpec's "signal PostStop to the latest unstashed behavior on
  // failure" logs a TestException's message: a kit with no setup describes
  // it.
  run testExceptionTest =
    init
      .then(startPlain)
      .then(panicWith("testException", "unstashed"))
      .then(panicWith("text", "plain"))
      .expect(described == ["own", "own"] and invariant)

  // A boxed error is described, and an unlisted type is not.
  run unlistedTest =
    init
      .then(startPlain)
      .then(panicWith("boxedError", "plain"))
      .then(panicWith("listed", "plain"))
      .then(panicWith("unlisted", "plain"))
      .expect(described == ["own", "erased", "erased"] and invariant)

  // A kit given a setup keeps the type it lists and still describes a
  // TestException.
  run setupListsTest =
    init
      .then(startListing)
      .then(panicWith("listed", "plain"))
      .then(panicWith("testException", "plain"))
      .then(panicWith("unlisted", "plain"))
      .expect(described == ["own", "own", "erased"] and invariant)

  // A supervisor of another type changes no description.
  run supervisedTest =
    init
      .then(startListing)
      .then(panicWith("listed", "supervised"))
      .then(panicWith("unlisted", "supervised"))
      .then(panicWith("unlisted", "unstashed"))
      .expect(described == ["own", "erased", "erased"] and invariant)

  // #1796: a kit whose system lists no TestException publishes its failure
  // without the message, as StashSpec's LoggingTestKit expectation saw.
  run bugKitListsNoTestExceptionTest =
    initKitListsNothing
      .then(startPlain)
      .then(panicWith("testException", "plain"))
      .expect(described == ["erased"] and not(alwaysOwn) and not(invariant))

  // #2580: the listed text and the type name are lost behind a supervisor.
  run bugSupervisorHidesPanicTest =
    initSupervisorHides
      .then(startListing)
      .then(panicWith("listed", "supervised"))
      .expect(described == ["placeholder"] and not(listedAsTheSetupSays) and not(invariant))

  run bugUnstashHidesUnlistedPanicTest =
    initUnstashHides
      .then(startPlain)
      .then(panicWith("unlisted", "unstashed"))
      .expect(described == ["placeholder"] and not(unlistedErased) and not(invariant))
}
