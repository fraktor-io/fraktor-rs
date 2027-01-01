// SPDX-License-Identifier: Apache-2.0
// spec-kind: boundary
// spec-version: 0.2.0
//
// What a selector of the operating system owes to the owner of its sockets: every request that waits ends
// once, every socket that it registered is closed once, and nothing is left when it ends.
//
// One listener with one connection, one outgoing connection and one datagram socket at a time. The replay
// plays the walks on real sockets of the loopback
// (`crates/actor/adaptor-std/tests/std_io/selector_mbt_test.rs`), and compares what the selector told and what
// the peer found at the end of its connection.
//
// Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f
// impl: actor/src/main/scala/org/apache/pekko/io/SelectionHandler.scala:151-311, actor/src/main/scala/org/apache/pekko/io/TcpListener.scala:81-137, actor/src/main/scala/org/apache/pekko/io/TcpConnection.scala:372-440, actor/src/main/scala/org/apache/pekko/io/UdpListener.scala:47-100, actor/src/main/scala/org/apache/pekko/io/TcpOutgoingConnection.scala:108-147
// spec: actor-tests/src/test/scala/org/apache/pekko/io/TcpListenerSpec.scala:36-150, actor-tests/src/test/scala/org/apache/pekko/io/TcpConnectionSpec.scala:49-140
// Differences: none.
module std_io_selector_rules {
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/SelectionHandler.scala:151-157
  type Contract = { registered: int, closed: int, sockets: int, waiting: int, isRunning: bool }

  // fraktor-added: every registration has its socket until its end is told, and a selector that has ended has
  // neither a socket nor a request.
  pure def contractHolds(c: Contract): bool = and {
    c.registered - c.closed == c.sockets,
    0 <= c.waiting and c.waiting <= 2,
    c.sockets == 0 implies c.waiting == 0,
    c.isRunning or c.sockets == 0,
  }
}

module std_io_selector_boundary {
  import std_io_selector_rules.*

  // fraktor-added: the bytes that wait in the model.
  pure val MAX_UNREAD = 2

  // fraktor-added: the listener. An accept that waits is `Accepting`.
  type Listener = NotBound | Listening | Accepting

  // fraktor-added: where the connection is. `Queued` is at the operating system, `Kept` at the selector.
  type Connection = NoConnection | Queued | Kept | Registered

  // fraktor-added: what the peer did last.
  type Peer = PeerOpen | PeerEnded | PeerReset

  // fraktor-added: what the peer found at the end of its connection. The operating system decides between the
  // two for bytes that nobody read and for a connection that nobody accepted, which is `Gone`.
  type Farewell = NothingFound | FoundEnd | FoundReset | Gone

  // fraktor-added: why the selector refused the request of the last step. Only a socket that was opened finds an
  // address in use. The transport finds a selector in use that has the name of a new one and runs.
  type Refusal = NotRefused | AddressInUse | SelectorEnded | SelectorInUse

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/SelectionHandler.scala:172-177
  type Event =
    | Bound
    | Accepted
    | AcceptWouldBlock
    | AcceptCancelled
    | ListenerClosed
    | Connected
    | ReadReady
    | WriteReady
    | ConnectionClosed
    | DatagramsBound
    | DatagramsClosed
    | ClientConnected
    | ClientConnectFailed
    | ClientClosed

  // fraktor-added: one record for the selector, its sockets and what it told in the last step. `isLeftOpen`
  // says that a socket was still open when the selector began to tell of its own end. `selectors` counts those
  // that were opened with the one name.
  type State = {
    isRunning: bool,
    listener: Listener,
    connection: Connection,
    hasDatagrams: bool,
    hasClient: bool,
    isReading: bool,
    unread: int,
    peer: Peer,
    farewell: Farewell,
    refusal: Refusal,
    told: List[Event],
    isLeftOpen: bool,
    selectors: int,
    registered: int,
    closed: int,
  }

  // fraktor-added: the one state variable.
  var state: State

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/SelectionHandler.scala:151-157
  pure val initial: State = {
    isRunning: true,
    listener: NotBound,
    connection: NoConnection,
    hasDatagrams: false,
    hasClient: false,
    isReading: false,
    unread: 0,
    peer: PeerOpen,
    farewell: NothingFound,
    refusal: NotRefused,
    told: [],
    isLeftOpen: false,
    selectors: 1,
    registered: 0,
    closed: 0,
  }

  // fraktor-added: the state in which a step begins.
  pure def begun(s: State): State =
    { ...s, farewell: NothingFound, refusal: NotRefused, told: [], isLeftOpen: false }

  // fraktor-added: whether a read makes progress.
  pure def isReadable(s: State): bool = s.unread > 0 or s.peer != PeerOpen

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/SelectionHandler.scala:172-178
  pure def readable(s: State): State =
    if (s.isReading and isReadable(s)) { ...s, isReading: false, told: s.told.append(ReadReady) } else s

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/TcpListener.scala:135-152
  pure def accepted(s: State): State =
    if (s.listener == Accepting and s.connection == Queued)
      { ...s, listener: Listening, connection: Kept, told: s.told.append(Accepted) }
    else s

  // fraktor-added: what the peer finds when this side closes. A peer that has reset has no socket.
  pure def closeSeen(s: State, isAbort: bool): Farewell =
    if (s.peer == PeerReset) NothingFound
    else if (isAbort) FoundReset
    else if (s.unread > 0) Gone
    else FoundEnd

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/SelectionHandler.scala:255-273
  pure def connectionClosed(s: State, isAbort: bool): State =
    if (s.connection == Registered) {
      ...s,
      connection: NoConnection,
      isReading: false,
      unread: 0,
      peer: PeerOpen,
      farewell: closeSeen(s, isAbort),
      told: s.told.append(ConnectionClosed),
      closed: s.closed + 1,
    } else s

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/TcpListener.scala:120-128
  pure def listenerClosed(s: State): State =
    if (s.listener == NotBound) s
    else {
      val cancelled = if (s.listener == Accepting) s.told.append(AcceptCancelled) else s.told
      val isLost = s.connection == Queued or s.connection == Kept
      {
        ...s,
        listener: NotBound,
        connection: if (isLost) NoConnection else s.connection,
        farewell: if (s.connection == Kept) FoundEnd else if (s.connection == Queued) Gone else s.farewell,
        told: cancelled.append(ListenerClosed),
        closed: s.closed + 1,
      }
    }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/UdpListener.scala:89-92
  pure def datagramsClosed(s: State): State =
    if (s.hasDatagrams) {
      ...s,
      hasDatagrams: false,
      told: s.told.append(DatagramsClosed),
      closed: s.closed + 1,
    } else s

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/SelectionHandler.scala:255-273
  pure def clientClosed(s: State): State =
    if (s.hasClient) { ...s, hasClient: false, told: s.told.append(ClientClosed), closed: s.closed + 1 } else s

  // fraktor-added: the sockets that the selector has registered.
  pure def sockets(s: State): int =
    (if (s.listener == NotBound) 0 else 1) + (if (s.connection == Registered) 1 else 0)
      + (if (s.hasDatagrams) 1 else 0) + (if (s.hasClient) 1 else 0)

  // fraktor-added: the requests that wait.
  pure def waiting(s: State): int = (if (s.listener == Accepting) 1 else 0) + (if (s.isReading) 1 else 0)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/SelectionHandler.scala:151-163
  action init: bool = state' = initial

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/TcpListener.scala:66-102
  action bind: bool = all {
    state.isRunning,
    state.listener == NotBound,
    state' = { ...begun(state), listener: Listening, told: [Bound], registered: state.registered + 1 },
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/TcpListener.scala:83-94
  action bindTaken: bool = all {
    state.isRunning,
    state.listener != NotBound,
    state' = { ...begun(state), refusal: AddressInUse },
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/SelectionHandler.scala:172-178
  action arrive: bool = all {
    state.isRunning,
    state.listener != NotBound,
    state.connection == NoConnection,
    state' = accepted({ ...begun(state), connection: Queued }),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/TcpListener.scala:110-112
  action accept: bool = all {
    state.listener == Listening,
    state.connection != Kept,
    state' = accepted({ ...begun(state), listener: Accepting }),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/TcpListener.scala:135-152
  action acceptNow: bool = all {
    state.listener == Listening,
    state.connection != Queued,
    state' = { ...begun(state), told: [AcceptWouldBlock] },
  }

  // fraktor-added: a listener in pull mode takes its request back.
  action cancelAccept: bool = all {
    state.listener == Accepting,
    state' = { ...begun(state), listener: Listening, told: [AcceptCancelled] },
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/SelectionHandler.scala:202-223
  action adopt: bool = all {
    state.isRunning,
    state.connection == Kept,
    state' = {
      ...begun(state),
      connection: Registered,
      told: [Connected],
      registered: state.registered + 1,
    },
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/SelectionHandler.scala:243-253
  action waitForRead: bool = all {
    state.connection == Registered,
    not(state.isReading),
    state' = readable({ ...begun(state), isReading: true }),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/SelectionHandler.scala:243-253
  action waitForWrite: bool = all {
    state.connection == Registered,
    state' = { ...begun(state), told: [WriteReady] },
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/SelectionHandler.scala:282-291
  action stopReading: bool = all {
    state.isReading,
    state' = { ...begun(state), isReading: false },
  }

  // fraktor-added: the owner reads all bytes.
  action takeBytes: bool = all {
    state.unread > 0,
    state' = { ...begun(state), unread: 0 },
  }

  // fraktor-added: the peer sends a byte.
  action peerSends: bool = all {
    state.connection == Registered,
    state.peer == PeerOpen,
    state.unread < MAX_UNREAD,
    state' = readable({ ...begun(state), unread: state.unread + 1 }),
  }

  // fraktor-added: the peer ends its half.
  action peerEnds: bool = all {
    state.connection == Registered,
    state.peer == PeerOpen,
    state' = readable({ ...begun(state), peer: PeerEnded }),
  }

  // fraktor-added: the peer resets the connection. Bytes on their way may be lost, so there are none.
  action peerResets: bool = all {
    state.connection == Registered,
    state.peer == PeerOpen,
    state.unread == 0,
    state' = readable({ ...begun(state), peer: PeerReset }),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/SelectionHandler.scala:255-273
  action close: bool = all {
    state.connection == Registered,
    state' = connectionClosed(begun(state), false),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/TcpConnection.scala:372-386
  action abort: bool = all {
    state.connection == Registered,
    state' = connectionClosed(begun(state), true),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/TcpListener.scala:120-128
  action closeListener: bool = all {
    state.listener != NotBound,
    state' = listenerClosed(begun(state)),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/SelectionHandler.scala:225-238
  action shutDown: bool = all {
    state.isRunning,
    state' = clientClosed(
      datagramsClosed(connectionClosed(listenerClosed({ ...begun(state), isRunning: false }), false))
    ),
  }

  // fraktor-added: a selector that has ended takes nothing. The address is in use, and nobody looks at it.
  action bindAfterEnd: bool = all {
    not(state.isRunning),
    state' = { ...begun(state), refusal: SelectorEnded },
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/UdpListener.scala:55-82
  action openDatagrams: bool = all {
    state.isRunning,
    not(state.hasDatagrams),
    state' = { ...begun(state), hasDatagrams: true, told: [DatagramsBound], registered: state.registered + 1 },
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/UdpListener.scala:89-92
  action closeDatagrams: bool = all {
    state.hasDatagrams,
    state' = datagramsClosed(begun(state)),
  }

  // fraktor-added: the transport finds no selector that has ended.
  action openDatagramsAfterEnd: bool = all {
    not(state.isRunning),
    state' = { ...begun(state), refusal: SelectorEnded },
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/TcpOutgoingConnection.scala:108-128
  action connectClient: bool = all {
    state.isRunning,
    not(state.hasClient),
    state' = { ...begun(state), hasClient: true, told: [ClientConnected], registered: state.registered + 1 },
  }

  // fraktor-added: a connect that has ended cannot be finished again. The connection stays.
  action finishClientAgain: bool = all {
    state.hasClient,
    state' = { ...begun(state), told: [ClientConnectFailed] },
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/SelectionHandler.scala:255-273
  action closeClient: bool = all {
    state.hasClient,
    state' = clientClosed(begun(state)),
  }

  // fraktor-added: a selector that has ended connects nothing, so no peer sees a connection come and go.
  action connectClientAfterEnd: bool = all {
    not(state.isRunning),
    state' = { ...begun(state), refusal: SelectorEnded },
  }

  // fraktor-added: two actor systems that share a transport both number their selectors from 0. The one that runs
  // keeps its name and its sockets. In Pekko each selector is an object of its own.
  action openSelectorAgain: bool = all {
    state.isRunning,
    state' = { ...begun(state), refusal: SelectorInUse },
  }

  // fraktor-added: next-state relation of the model.
  action step: bool = any {
    bind,
    bindTaken,
    arrive,
    accept,
    acceptNow,
    cancelAccept,
    adopt,
    waitForRead,
    waitForWrite,
    stopReading,
    takeBytes,
    peerSends,
    peerEnds,
    peerResets,
    close,
    abort,
    closeListener,
    shutDown,
    bindAfterEnd,
    openDatagrams,
    closeDatagrams,
    openDatagramsAfterEnd,
    connectClient,
    finishClientAgain,
    closeClient,
    connectClientAfterEnd,
    openSelectorAgain,
  }

  // fraktor-added: the walks that get to a registered connection often. They end late, and open the other sockets
  // only beside it.
  action connectedStep: bool = any {
    all { state.listener == NotBound, bind },
    all { state.connection == NoConnection, arrive },
    accept,
    cancelAccept,
    adopt,
    waitForRead,
    waitForWrite,
    stopReading,
    takeBytes,
    peerSends,
    peerEnds,
    peerResets,
    close,
    abort,
    bindAfterEnd,
    all { state.connection == Registered, openDatagrams },
    closeDatagrams,
    openDatagramsAfterEnd,
    all { state.connection == Registered, connectClient },
    finishClientAgain,
    closeClient,
    connectClientAfterEnd,
    all { state.isReading, openSelectorAgain },
    all { state.closed > 1, shutDown },
  }

  // fraktor-added: the walks that end soon and open no connection.
  action endingStep: bool = any {
    bind,
    bindTaken,
    closeListener,
    shutDown,
    bindAfterEnd,
    openDatagrams,
    closeDatagrams,
    openDatagramsAfterEnd,
    connectClientAfterEnd,
  }

  // fraktor-added: negative control, a readiness that does not end its request.
  action mutantKeepWaiting: bool = all {
    state.isReading,
    state.peer == PeerOpen,
    state.unread < MAX_UNREAD,
    state' = { ...begun(state), unread: state.unread + 1, told: [ReadReady, ReadReady] },
  }

  // fraktor-added: negative control, a request that goes on after it was taken back.
  action mutantReadAfterStop: bool = all {
    state.isReading,
    state.peer == PeerOpen,
    state.unread < MAX_UNREAD,
    state' = { ...begun(state), isReading: false, unread: state.unread + 1, told: [ReadReady] },
  }

  // fraktor-added: negative control, a listener that is closed before its accept has ended.
  action mutantCloseBeforeCancel: bool = all {
    state.listener == Accepting,
    state' = { ...listenerClosed(begun(state)), told: [ListenerClosed, AcceptCancelled] },
  }

  // fraktor-added: negative control, a connection that outlives the listener that nobody took it from.
  action mutantKeepUntaken: bool = all {
    state.connection == Kept,
    state' = { ...listenerClosed(begun(state)), connection: Kept, farewell: NothingFound },
  }

  // fraktor-added: negative control, an abort that sends what a close sends.
  action mutantAbortGently: bool = all {
    state.connection == Registered,
    state.peer == PeerOpen,
    state.unread == 0,
    state' = { ...connectionClosed(begun(state), true), farewell: FoundEnd },
  }

  // fraktor-added: negative control, a selector that ends and leaves a connection behind.
  action mutantLeaveConnection: bool = all {
    state.isRunning,
    state.connection == Registered,
    state.peer == PeerOpen,
    state.unread == 0,
    not(state.hasDatagrams),
    not(state.hasClient),
    state.listener == Listening,
    state' = listenerClosed({ ...begun(state), isRunning: false }),
  }

  // fraktor-added: negative control, a selector that tells of the end of a socket before it closes the next.
  action mutantTellBetweenCloses: bool = all {
    state.isRunning,
    sockets(state) > 1,
    state' = {
      ...clientClosed(
        datagramsClosed(connectionClosed(listenerClosed({ ...begun(state), isRunning: false }), false))
      ),
      isLeftOpen: true,
    },
  }

  // fraktor-added: negative control, a transport that still opens a socket at a selector that has ended.
  action mutantOpenAfterEnd: bool = all {
    not(state.isRunning),
    not(state.hasDatagrams),
    state' = { ...begun(state), hasDatagrams: true, told: [DatagramsBound], registered: state.registered + 1 },
  }

  // fraktor-added: negative control, a selector that opens a socket before it asks whether it may.
  action mutantOpenBeforeAsking: bool = all {
    not(state.isRunning),
    state' = { ...begun(state), refusal: AddressInUse },
  }

  // fraktor-added: negative control, a connect that is told of twice.
  action mutantConnectTwice: bool = all {
    state.hasClient,
    state' = { ...begun(state), told: [ClientConnected] },
  }

  // fraktor-added: negative control, a transport that gives the name of a running selector to another one.
  action mutantReplaceSelector: bool = all {
    state.isRunning,
    state' = { ...begun(state), selectors: state.selectors + 1 },
  }

  // fraktor-added: the step of a negative control.
  action mutantStepKeepWaiting: bool = any { connectedStep, mutantKeepWaiting }

  // fraktor-added: the step of a negative control.
  action mutantStepReadAfterStop: bool = any { connectedStep, mutantReadAfterStop }

  // fraktor-added: the step of a negative control.
  action mutantStepCloseBeforeCancel: bool = any { step, mutantCloseBeforeCancel }

  // fraktor-added: the step of a negative control.
  action mutantStepKeepUntaken: bool = any { connectedStep, mutantKeepUntaken }

  // fraktor-added: the step of a negative control.
  action mutantStepAbortGently: bool = any { connectedStep, mutantAbortGently }

  // fraktor-added: the step of a negative control.
  action mutantStepLeaveConnection: bool = any { connectedStep, mutantLeaveConnection }

  // fraktor-added: the step of a negative control. Each walk ends by it, with two sockets open.
  action mutantStepTellBetweenCloses: bool = any {
    bind,
    openDatagrams,
    bindAfterEnd,
    openDatagramsAfterEnd,
    mutantTellBetweenCloses,
  }

  // fraktor-added: the step of a negative control.
  action mutantStepOpenAfterEnd: bool = any { step, mutantOpenAfterEnd }

  // fraktor-added: the step of a negative control.
  action mutantStepOpenBeforeAsking: bool = any { endingStep, mutantOpenBeforeAsking }

  // fraktor-added: the step of a negative control.
  action mutantStepConnectTwice: bool = any { connectedStep, mutantConnectTwice }

  // fraktor-added: the step of a negative control. Its walks open no socket.
  action mutantStepReplaceSelector: bool = any { openSelectorAgain, mutantReplaceSelector }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/SelectionHandler.scala:202-273
  val contractKept: bool = contractHolds({
    registered: state.registered,
    closed: state.closed,
    sockets: sockets(state),
    waiting: waiting(state),
    isRunning: state.isRunning,
  })

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/SelectionHandler.scala:172-178
  val aRequestWaitsOnlyForNothing: bool = and {
    state.isReading implies (state.connection == Registered and not(isReadable(state))),
    state.listener == Accepting implies state.connection != Queued,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/TcpListener.scala:120-128
  val nobodyKeepsAConnectionOfAClosedListener: bool =
    state.listener == NotBound implies (state.connection == NoConnection or state.connection == Registered)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/SelectionHandler.scala:225-238
  val theEndClosesBeforeItTells: bool = not(state.isLeftOpen)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/TcpOutgoingConnection.scala:54-118
  val aSelectorThatHasEndedOpensNothing: bool = state.refusal == AddressInUse implies state.isRunning

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/SelectionHandler.scala:151-157
  val aRunningSelectorKeepsItsName: bool = state.selectors == 1

  // fraktor-added: every rule of the model.
  val invariant: bool = and {
    contractKept,
    aRunningSelectorKeepsItsName,
    theEndClosesBeforeItTells,
    aSelectorThatHasEndedOpensNothing,
    aRequestWaitsOnlyForNothing,
    nobodyKeepsAConnectionOfAClosedListener,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-tests/src/test/scala/org/apache/pekko/io/TcpListenerSpec.scala:49-67
  run acceptWaitsTest = init.then(bind).then(accept).then(arrive)
    .expect(state.told == [Accepted] and state.listener == Listening and invariant)
    .then(adopt).expect(state.told == [Connected] and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/SelectionHandler.scala:172-178
  run aReadinessIsToldOnceTest = init.then(bind).then(arrive).then(accept).then(adopt).then(waitForRead)
    .expect(state.told == [] and invariant)
    .then(peerSends).expect(state.told == [ReadReady] and invariant)
    .then(peerSends).expect(state.told == [] and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/SelectionHandler.scala:282-291
  run nothingIsToldAfterAStopTest = init.then(bind).then(arrive).then(accept).then(adopt).then(waitForRead)
    .then(stopReading).then(peerSends).expect(state.told == [] and invariant)
    .then(waitForRead).expect(state.told == [ReadReady] and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/TcpListener.scala:120-128
  run anUntakenConnectionEndsTest = init.then(bind).then(accept).then(arrive).then(closeListener)
    .expect(state.told == [ListenerClosed] and state.farewell == FoundEnd and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/SelectionHandler.scala:225-238
  run theEndClosesEverythingTest = init.then(bind).then(arrive).then(accept).then(adopt).then(accept)
    .then(waitForRead).then(shutDown)
    .expect(state.told == [AcceptCancelled, ListenerClosed, ConnectionClosed] and state.farewell == FoundEnd)
    .then(bindAfterEnd).expect(state.refusal == SelectorEnded and state.told == [] and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/TcpConnection.scala:372-386
  run anAbortResetsTest = init.then(bind).then(arrive).then(accept).then(adopt).then(abort)
    .expect(state.farewell == FoundReset and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/SelectionHandler.scala:225-238
  run theEndClosesTheOtherSocketsTest = init.then(connectClient).then(openDatagrams).then(shutDown)
    .expect(state.told == [DatagramsClosed, ClientClosed] and invariant)
    .then(openDatagramsAfterEnd).expect(state.refusal == SelectorEnded and state.told == [] and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/TcpOutgoingConnection.scala:120-128
  run aConnectEndsOnceTest = init.then(connectClient).expect(state.told == [ClientConnected] and invariant)
    .then(finishClientAgain).expect(state.told == [ClientConnectFailed] and state.hasClient and invariant)
    .then(closeClient).expect(state.told == [ClientClosed] and invariant)

  // fraktor-added: a negative control breaks the invariant.
  run mutantKeepWaitingTest = init.then(bind).then(arrive).then(accept).then(adopt).then(waitForRead)
    .then(mutantKeepWaiting).expect(not(aRequestWaitsOnlyForNothing))

  // fraktor-added: a negative control breaks the invariant.
  run mutantKeepUntakenTest = init.then(bind).then(arrive).then(accept).then(mutantKeepUntaken)
    .expect(not(nobodyKeepsAConnectionOfAClosedListener))

  // fraktor-added: a negative control breaks the invariant.
  run mutantLeaveConnectionTest = init.then(bind).then(arrive).then(accept).then(adopt)
    .then(mutantLeaveConnection).expect(not(contractKept))

  // fraktor-added: a negative control breaks the invariant.
  run mutantTellBetweenClosesTest = init.then(connectClient).then(openDatagrams).then(mutantTellBetweenCloses)
    .expect(not(theEndClosesBeforeItTells) and contractKept)

  // fraktor-added: a negative control breaks the invariant.
  run mutantOpenAfterEndTest = init.then(shutDown).then(mutantOpenAfterEnd).expect(not(contractKept))

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/TcpListener.scala:83-94
  run anAddressInUseIsRefusedTest = init.then(bind).then(bindTaken)
    .expect(state.refusal == AddressInUse and state.told == [] and invariant)

  // fraktor-added: the selector that runs still opens sockets after another one asked for its name.
  run aRunningSelectorKeepsItsNameTest = init.then(openDatagrams).then(openSelectorAgain)
    .expect(state.refusal == SelectorInUse and state.told == [] and state.hasDatagrams and invariant)
    .then(bind).expect(state.told == [Bound] and invariant)

  // fraktor-added: a negative control breaks the invariant.
  run mutantReplaceSelectorTest = init.then(mutantReplaceSelector)
    .expect(not(aRunningSelectorKeepsItsName) and contractKept)

  // fraktor-added: a negative control breaks the invariant.
  run mutantOpenBeforeAskingTest = init.then(shutDown).then(mutantOpenBeforeAsking)
    .expect(not(aSelectorThatHasEndedOpensNothing) and contractKept)
}
