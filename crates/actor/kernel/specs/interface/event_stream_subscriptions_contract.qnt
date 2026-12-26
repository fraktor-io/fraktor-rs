// spec-kind: interface
// Pekko v2.0.0: event/EventBus.scala (SubchannelClassification),
// util/SubclassifiedIndex.scala (addKey and addValue), and event/Logging.scala (LoggingBus).
// Fraktor declares subclass links explicitly and can restart an existing logger.
//
// `EventStream.publish(event, subscriber)` sends `subscriber ! event` from the
// stream, which is no actor, so every delivery carries `Actor.noSender`
// (event/EventStream.scala:51-54). `senders` holds the senders the
// deliveries of the last step carried (Issue #1810).
//
// Broken shape before #1810: each subscriber received the event from itself.
//
// `LoggingBus.addLogger` asks each logger with `actor ? InitializeLogger(this)`
// (event/Logging.scala:216-243), so the logger receives `InitializeLogger`
// from the temporary reply address of the ask and answers there. `askedFrom`
// holds who asked the loggers in the last step (Issue #1844).
//
// Broken shape before #1844: the logger was asked by itself, so its answer
// came back to it.
//
// `addLogger` waits `pekko.logger-startup-timeout` for the answer. A logger
// that does not answer makes it publish a Warning and take `[TIMEOUT]` as the
// answer; any answer but `LoggerInitialized` fails the start with
// `LoggerInitializationException`, which `startDefaultLoggers` turns into a
// `ConfigurationException` before it saves the loggers and the level
// (event/Logging.scala:123-185, 216-243). `start` holds whether the last
// start started the logger, and `warned` whether it published that Warning
// (Issue #1925). The Warning reaches the logger only through channels it
// already listens to.
//
// Broken shape before #1925: the stream did not wait for the answer, so a
// logger that never answered started like one that did.
//
// `addLogger` publishes `Debug(logName, this.getClass, "logger " + name + " started")`
// after subscribing the logger (event/Logging.scala:240), and `startDefaultLoggers`
// publishes `Debug(logName, this.getClass, "Default Loggers started")` after all
// loggers are started (event/Logging.scala:177). `startDebugs` holds which of
// those Debug events the last step published (Issue #2026). When a logger is
// started at `Debug`, it is already subscribed when both Debug events are
// published, so it receives both of them.
//
// Broken shape before #2026: `start_default_loggers` published neither Debug event.
//
// Canonical logging domain types shared across the logging subsystem specs (#3071).
// Pekko v2.0.0:
// - `Level`: `actor/src/main/scala/org/apache/pekko/event/Logging.scala:440-470`
// - `Text`: `actor/src/main/scala/org/apache/pekko/event/Logging.scala:765` (a log message may be null)
// - `Cause`: `actor/src/main/scala/org/apache/pekko/event/Logging.scala:869` (`Error.NoCause`) and
//   `slf4j/src/main/scala/org/apache/pekko/event/slf4j/Slf4jLogger.scala:94-127`
module event_stream_subscriptions_rules {
  type Level = Error | Warning | Info | Debug
  type Text = Missing | Boom | Empty | Null
  // Absent: no cause; NoCause: a cause named Error.NoCause; Real: any other.
  type Cause = Absent | NoCause | Real
}

module event_stream_subscriptions {
  import event_stream_subscriptions_rules.*

  type Channel = Parent | Child | Leaf
  type Link = ChildToParent | LeafToChild
  type Recipient = First | Second | Logger
  type LoggerLevel = Unset | At({ level: Level })
  type Sender = NoSender | Subscriber
  type Asker = TemporaryReply | LoggerItself
  type Start = NoStart | Started | NotStarted
  type StartDebug = LoggerStarted | DefaultLoggersStarted
  type Action = Init | Subscribe({ who: Recipient, channel: Channel }) | Declare({ link: Link })
    | Publish({ channel: Channel }) | StartLoggers({ level: Level }) | PublishLog({ level: Level })
    | BugPublishFromSubscriber({ channel: Channel }) | BugStartLoggersFromLogger({ level: Level })
    | StartSilentLogger({ level: Level }) | StartWrongLogger({ level: Level })
    | BugStartWithoutWaiting({ level: Level }) | BugStartWithoutDebug({ level: Level })
    | BugDeclareWithoutInheriting({ link: Link }) | BugStartLoggersKeepsStaleLevels({ level: Level })

  type SubscriptionTable = {
    links: Set[Link],
    channels: Channel -> Set[Recipient],
    logChannels: Set[Level],
  }
  type Observation = {
    logLevel: LoggerLevel,
    delivered: List[Recipient],
    senders: Set[Sender],
    askedFrom: Set[Asker],
    start: Start,
    warned: bool,
    startDebugs: Set[StartDebug],
  }

  var table: SubscriptionTable
  var observed: Observation
  var lastAction: Action

  pure val channels = Set(Parent, Child, Leaf)
  pure val links = Set(ChildToParent, LeafToChild)
  pure val subscribers = Set(First, Second)
  pure val levels = Set(Error, Warning, Info, Debug)

  pure def endpoints(link: Link): (Channel, Channel) = match link {
    | ChildToParent => (Child, Parent)
    | LeafToChild => (Leaf, Child)
  }

  pure def inSubtree(edges: Set[Link], channel: Channel, root: Channel): bool =
    channel == root
      or (channel == Child and root == Parent and edges.contains(ChildToParent))
      or (channel == Leaf and root == Child and edges.contains(LeafToChild))
      or (channel == Leaf and root == Parent and edges.contains(LeafToChild) and edges.contains(ChildToParent))

  pure def addRecipients(known: Channel -> Set[Recipient], edges: Set[Link],
                         root: Channel, recipients: Set[Recipient]): Channel -> Set[Recipient] =
    channels.mapBy(channel =>
      if (inSubtree(edges, channel, root)) known.get(channel).union(recipients) else known.get(channel))

  pure def afterDeclare(t: SubscriptionTable, link: Link): SubscriptionTable = {
    val edge = endpoints(link)
    val inherited = t.channels.get(edge._2)
    val edges = t.links.union(Set(link))
    { ...t, links: edges, channels: addRecipients(t.channels, edges, edge._1, inherited) }
  }

  // Negative control (GAP-ES-010): records the link without propagating parent subscribers to child.
  pure def afterDeclareWithoutInheriting(t: SubscriptionTable, link: Link): SubscriptionTable =
    { ...t, links: t.links.union(Set(link)) }

  pure def severity(level: Level): int = match level {
    | Error => 1
    | Warning => 2
    | Info => 3
    | Debug => 4
  }

  pure def acceptedLevels(level: Level): Set[Level] =
    levels.filter(candidate => severity(candidate) <= severity(level))

  pure def afterStart(t: SubscriptionTable, level: Level): SubscriptionTable =
    { ...t, logChannels: acceptedLevels(level) }

  pure def sentFrom(delivered: List[Recipient], sender: Sender): Set[Sender] =
    if (delivered == List()) Set() else Set(sender)

  action update(subscriptions: SubscriptionTable, observation: Observation, label: Action): bool = all {
    table' = subscriptions,
    observed' = observation,
    lastAction' = label,
  }

  action init = update({ links: Set(), channels: channels.mapBy(_ => Set()), logChannels: Set() },
    { logLevel: Unset, delivered: List(), senders: Set(), askedFrom: Set(), start: NoStart, warned: false,
      startDebugs: Set() }, Init)

  action subscribe(who: Recipient, channel: Channel): bool =
    update({ ...table, channels: addRecipients(table.channels, table.links, channel, Set(who)) },
      { ...observed, delivered: List(), senders: Set(), askedFrom: Set(), start: NoStart, warned: false,
        startDebugs: Set() }, Subscribe({ who: who, channel: channel }))

  action declare(link: Link): bool =
    update(afterDeclare(table, link), { ...observed, delivered: List(), senders: Set(), askedFrom: Set(),
      start: NoStart, warned: false, startDebugs: Set() }, Declare({ link: link }))

  // Negative control (GAP-ES-010): declares a link without inheriting parent subscriptions.
  action bugDeclareWithoutInheriting(link: Link): bool =
    update(afterDeclareWithoutInheriting(table, link),
      { ...observed, delivered: List(), senders: Set(), askedFrom: Set(),
        start: NoStart, warned: false, startDebugs: Set() },
      BugDeclareWithoutInheriting({ link: link }))

  action publishFrom(channel: Channel, sender: Sender, label: Action): bool = {
    val delivered = List(First, Second).select(who => table.channels.get(channel).contains(who))
    update(table, { ...observed, delivered: delivered, senders: sentFrom(delivered, sender),
      askedFrom: Set(), start: NoStart, warned: false, startDebugs: Set() }, label)
  }

  action publish(channel: Channel): bool = publishFrom(channel, NoSender, Publish({ channel: channel }))

  // The broken shape of #1810: the subscriber is the sender of its event.
  action bugPublishFromSubscriber(channel: Channel): bool =
    publishFrom(channel, Subscriber, BugPublishFromSubscriber({ channel: channel }))

  action startLoggersFrom(level: Level, asker: Asker, label: Action): bool = {
    val delivered = if (level == Debug) List(Logger, Logger) else List()
    update(afterStart(table, level),
      { logLevel: At({ level: level }), delivered: delivered, senders: sentFrom(delivered, NoSender),
        askedFrom: Set(asker), start: Started, warned: false,
        startDebugs: Set(LoggerStarted, DefaultLoggersStarted) }, label)
  }

  action startLoggers(level: Level): bool = startLoggersFrom(level, TemporaryReply, StartLoggers({ level: level }))

  // The broken shape of #1844: the logger is asked by itself.
  action bugStartLoggersFromLogger(level: Level): bool =
    startLoggersFrom(level, LoggerItself, BugStartLoggersFromLogger({ level: level }))

  // A logger that does not answer, or answers something else, is not
  // started: the table and the level stay, and only a silent logger makes the
  // stream publish the Warning, which reaches the logger if it already
  // listens to warnings.
  action startFailing(level: Level, silent: bool, label: Action): bool = {
    val delivered = if (silent and table.logChannels.contains(Warning)) List(Logger) else List()
    update(table, { ...observed, delivered: delivered, senders: sentFrom(delivered, NoSender),
      askedFrom: Set(TemporaryReply), start: NotStarted, warned: silent, startDebugs: Set() }, label)
  }

  action startSilentLogger(level: Level): bool = startFailing(level, true, StartSilentLogger({ level: level }))

  action startWrongLogger(level: Level): bool = startFailing(level, false, StartWrongLogger({ level: level }))

  // The broken shape of #1925: a logger that does not answer starts.
  action bugStartWithoutWaiting(level: Level): bool =
    update(afterStart(table, level), { logLevel: At({ level: level }), delivered: List(), senders: Set(),
      askedFrom: Set(TemporaryReply), start: Started, warned: false, startDebugs: Set() },
      BugStartWithoutWaiting({ level: level }))

  // The broken shape of #2026: loggers start without publishing start Debug events.
  action bugStartWithoutDebug(level: Level): bool =
    update(afterStart(table, level), { logLevel: At({ level: level }), delivered: List(), senders: Set(),
      askedFrom: Set(TemporaryReply), start: Started, warned: false, startDebugs: Set() },
      BugStartWithoutDebug({ level: level }))

  // Negative control (GAP-ES-011): restarting loggers retains stale higher-verbosity log channels.
  action bugStartLoggersKeepsStaleLevels(level: Level): bool =
    update({ ...table, logChannels: table.logChannels.union(acceptedLevels(level)) },
      { logLevel: At({ level: level }), delivered: List(), senders: Set(), askedFrom: Set(TemporaryReply),
        start: NoStart, warned: false, startDebugs: Set() },
      BugStartLoggersKeepsStaleLevels({ level: level }))

  action publishLog(level: Level): bool = {
    val delivered = if (table.logChannels.contains(level)) List(Logger) else List()
    update(table, { ...observed, delivered: delivered, senders: sentFrom(delivered, NoSender), askedFrom: Set(),
      start: NoStart, warned: false, startDebugs: Set() }, PublishLog({ level: level }))
  }

  action step = any {
    { nondet who = subscribers.oneOf() nondet channel = channels.oneOf() subscribe(who, channel) },
    { nondet link = links.oneOf() declare(link) },
    { nondet channel = channels.oneOf() publish(channel) },
    { nondet level = levels.oneOf() startLoggers(level) },
    { nondet level = levels.oneOf() startSilentLogger(level) },
    { nondet level = levels.oneOf() startWrongLogger(level) },
    { nondet level = levels.oneOf() publishLog(level) },
  }

  val inheritedSubscriptionsReachChildren = table.links.forall(link => {
    val edge = endpoints(link)
    table.channels.get(edge._2).subseteq(table.channels.get(edge._1))
  })
  val loggerHasExactSubscriptions = table.logChannels == (match observed.logLevel {
    | Unset => Set()
    | At(setting) => acceptedLevels(setting.level)
  })
  val deliveriesComeFromNoSender = observed.senders.subseteq(Set(NoSender))
  val loggersAreAskedFromATemporaryReply = observed.askedFrom.subseteq(Set(TemporaryReply))
  // Only a logger that answers `LoggerInitialized` starts, and only a silent
  // one makes the stream warn. The broken start is a silent logger's start.
  val onlyAnsweringLoggersStart = match lastAction {
    | StartLoggers(_) => observed.start == Started and not(observed.warned)
    | BugStartWithoutDebug(_) => observed.start == Started and not(observed.warned)
    | StartSilentLogger(_) => observed.start == NotStarted and observed.warned
    | StartWrongLogger(_) => observed.start == NotStarted and not(observed.warned)
    | BugStartWithoutWaiting(_) => observed.start == NotStarted and observed.warned
    | _ => observed.start == NoStart and not(observed.warned)
  }
  val startedLoggersPublishStartDebug = match lastAction {
    | StartLoggers(_) => observed.startDebugs == Set(LoggerStarted, DefaultLoggersStarted)
    | BugStartWithoutDebug(_) => observed.startDebugs == Set(LoggerStarted, DefaultLoggersStarted)
    | _ => observed.startDebugs == Set()
  }
  val invariant = inheritedSubscriptionsReachChildren and loggerHasExactSubscriptions and deliveriesComeFromNoSender
    and loggersAreAskedFromATemporaryReply and onlyAnsweringLoggersStart and startedLoggersPublishStartDebug

  val subscribed = match lastAction { | Subscribe(_) => true | _ => false }
  val declared = match lastAction { | Declare(_) => true | _ => false }
  val published = match lastAction { | Publish(_) => true | _ => false }
  val startedLoggers = match lastAction { | StartLoggers(_) => true | _ => false }
  val publishedLog = match lastAction { | PublishLog(_) => true | _ => false }

  run lateHierarchyTest =
    init
      .then(subscribe(First, Parent))
      .then(publish(Child))
      .expect(observed.delivered == List())
      .then(subscribe(Second, Child))
      .then(declare(LeafToChild))
      .then(publish(Leaf))
      .expect(observed.delivered == List(Second))
      .then(declare(ChildToParent))
      .then(publish(Child))
      .expect(observed.delivered == List(First, Second))
      .then(publish(Leaf))
      .expect(observed.delivered == List(First, Second))

  run lowerLoggerRestartTest =
    init
      .then(startLoggers(Debug))
      .then(publishLog(Debug))
      .expect(observed.delivered == List(Logger))
      .then(startLoggers(Error))
      .then(publishLog(Debug))
      .expect(observed.delivered == List())
      .then(publishLog(Info))
      .expect(observed.delivered == List())
      .then(publishLog(Warning))
      .expect(observed.delivered == List())
      .then(publishLog(Error))
      .expect(observed.delivered == List(Logger))

  // #1810: the subscribers and the logger receive their events from no sender.
  run publishFromNoSenderTest =
    init
      .then(subscribe(First, Parent))
      .then(subscribe(Second, Parent))
      .then(publish(Parent))
      .expect(observed.delivered == List(First, Second) and observed.senders == Set(NoSender) and invariant)
      .then(startLoggers(Info))
      .then(publishLog(Info))
      .expect(observed.delivered == List(Logger) and observed.senders == Set(NoSender) and invariant)

  // Negative control of #1810: the subscriber as its own sender breaks the invariant.
  run bugPublishFromSubscriberBreaksTheInvariantTest =
    init
      .then(subscribe(First, Parent))
      .then(bugPublishFromSubscriber(Parent))
      .expect(observed.senders == Set(Subscriber) and not(deliveriesComeFromNoSender) and not(invariant))

  // #1844: the logger is asked from a temporary reply address.
  run startLoggersAskFromATemporaryReplyTest =
    init
      .then(startLoggers(Info))
      .expect(observed.askedFrom == Set(TemporaryReply) and invariant)
      .then(publishLog(Info))
      .expect(observed.delivered == List(Logger) and observed.askedFrom == Set() and invariant)

  // Negative control of #1844: the logger asked by itself breaks the invariant.
  run bugStartLoggersFromLoggerBreaksTheInvariantTest =
    init
      .then(bugStartLoggersFromLogger(Info))
      .expect(observed.askedFrom == Set(LoggerItself) and not(loggersAreAskedFromATemporaryReply) and not(invariant))

  // #1925: a logger that does not answer is not started, the stream warns,
  // and the level and the table stay; the Warning reaches the logger started
  // before at a level that accepts warnings.
  run silentLoggerIsNotStartedTest =
    init
      .then(startLoggers(Info))
      .then(startSilentLogger(Debug))
      .expect(observed.start == NotStarted and observed.warned and observed.logLevel == At({ level: Info })
        and observed.delivered == List(Logger) and invariant)
      .then(publishLog(Debug))
      .expect(observed.delivered == List() and invariant)

  // #1925: a logger that answers something else is not started, with no Warning.
  run wrongLoggerIsNotStartedTest =
    init
      .then(startWrongLogger(Info))
      .expect(observed.start == NotStarted and not(observed.warned) and observed.logLevel == Unset and invariant)
      .then(publishLog(Error))
      .expect(observed.delivered == List() and invariant)

  run bugAcceptingAnUnexpectedReplyBreaksTheInvariantTest =
    init
      .then(startLoggersFrom(Warning, TemporaryReply, StartWrongLogger({ level: Warning })))
      .expect(observed.start == Started and not(onlyAnsweringLoggersStart) and not(invariant))

  // #1925: a logger that answers starts.
  run answeringLoggerStartsTest =
    init
      .then(startLoggers(Warning))
      .expect(observed.start == Started and not(observed.warned) and invariant)
      .then(publishLog(Warning))
      .expect(observed.delivered == List(Logger) and invariant)

  // Negative control of #1925: starting a silent logger without waiting breaks the invariant.
  run bugStartWithoutWaitingBreaksTheInvariantTest =
    init
      .then(bugStartWithoutWaiting(Info))
      .expect(observed.start == Started and not(onlyAnsweringLoggersStart) and not(invariant))

  // #2026: starting a logger publishes logger-started and Default Loggers started Debug events.
  run startLoggersPublishesDebugTest =
    init
      .then(startLoggers(Debug))
      .expect(observed.startDebugs == Set(LoggerStarted, DefaultLoggersStarted)
        and observed.delivered == List(Logger, Logger) and invariant)
      .then(startLoggers(Info))
      .expect(observed.startDebugs == Set(LoggerStarted, DefaultLoggersStarted)
        and observed.delivered == List() and invariant)

  // Negative control of #2026: starting loggers without Debug events breaks the invariant.
  run bugStartWithoutDebugBreaksTheInvariantTest =
    init
      .then(bugStartWithoutDebug(Info))
      .expect(observed.startDebugs == Set() and not(startedLoggersPublishStartDebug) and not(invariant))

  // Negative control (GAP-ES-010): declaring a link without inheriting parent subscribers breaks the invariant.
  run bugDeclareWithoutInheritingBreaksTheInvariantTest =
    init
      .then(subscribe(First, Parent))
      .then(bugDeclareWithoutInheriting(ChildToParent))
      .expect(not(inheritedSubscriptionsReachChildren) and not(invariant))

  // Negative control (GAP-ES-011): keeping stale log channels on logger restart breaks the invariant.
  run bugStartLoggersKeepsStaleLevelsBreaksTheInvariantTest =
    init
      .then(startLoggers(Debug))
      .then(bugStartLoggersKeepsStaleLevels(Error))
      .expect(table.logChannels.contains(Debug) and not(loggerHasExactSubscriptions) and not(invariant))
}
