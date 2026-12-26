// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface

// Life of the proxy that `TokioEdgeHub` gives one edge device: when it starts, which connections it
// serves, when it stops, and what the event listener hears, under both `EdgeDisconnectPolicy` values.
//
// This protocol is original to fraktor-rs. Apache Pekko v2.0.0 has no edge module and no actor that
// outlives a connection to be reused by the next one. The closest places, and what differs here on
// purpose:
//
// `actor/src/main/scala/org/apache/pekko/`
// - `io/TcpListener.scala:135-151` starts one actor for each connection. The hub starts one for each
//   device, so that messages can wait for a device that is away.
// - `routing/RoutedActorCell.scala:101-112` stops a routee after a delay, because messages may be on their
//   way to it. The hub knows how many connections are on their way to a proxy, so it waits for exactly
//   these.
// - `actor/dungeon/ChildrenContainer.scala:181-211` keeps a child that is stopping, and refuses another one
//   of its name, until the child has ended. The hub waits for the same moment, by `Terminated`
//   (`actor/dungeon/DeathWatch.scala:100-114`), before it starts another proxy.
//
// The promises:
// - `noConnectionIsForgotten`. Each connection that has greeted the hub is either served or turned away
//   for its own greeting. A proxy that is stopping gets no connection, and one that a connection has been
//   given to does not stop before it has looked at it.
// - `oneProxyAtATime`. The listener hears of the end of a proxy before it hears of the next one.
// - `anIdleProxyStops`. Under `StopProxy`, no proxy stays without a connection. Under `KeepProxy` only one
//   that has never served a connection stops.
// - `aKeptProxyRuns`. Under `KeepProxy`, a proxy that has served a connection never stops.
//
// Variables:
// - `proxy`      -> "none", "running", or "stopping": the hub has decided to stop it, but it still exists
// - `attached`   -> connections that the current proxy has been given to
// - `opened`     -> connections that the current proxy has looked at
// - `online`     -> whether the proxy holds a connection
// - `left`       -> whether the device has ended that connection, and the proxy has yet to notice
// - `offered`    -> greeting of the connection that is on its way to the proxy: "none", "valid", "broken"
// - `waiting`    -> greeting of the connection that waits for the end of a stopping proxy
// - `found`      -> what `LookupDevice` answers
// - `connects`, `disconnects` -> `EdgeDeviceEvent`s that the listener has heard
// - `proxies`    -> how many different proxies these events have named
//
// Action-to-production mapping. The proxies run on a dispatcher that the test releases, and the hub on
// another one that is free:
// - `connect`    -> a device greets the hub, with a handshake that the proxy can or cannot use. The hub
//                   has then handled `HubAttach`
// - `leave`      -> the device ends its connection, but the proxy is busy and does not notice yet
// - `proxyRuns`  -> the proxy looks at all that it has been sent. The hub has then handled `ProxyRetire`
// - `proxyEnds`  -> a proxy that the hub has stopped ends. The hub has then handled `Terminated`
//
// Model bounds and exclusions:
// - One device and one listener. A listener offers one connection at a time, so at most one is on its way.
// - The device does not leave while another connection of it is on its way.
// - Restart and stop of the hub are out of the model, and so are the frames of a session, which
//   `edge_gateway_session_contract.qnt` covers.
module edge_hub_lifecycle {
  pure val GREETINGS = Set("valid", "broken")

  // Rule that this walk breaks, or "none". Only the `init` actions below choose it.
  var mutant: str
  var policy: str
  var proxy: str
  var attached: int
  var opened: int
  var online: bool
  var left: bool
  var everServed: bool
  var offered: str
  var waiting: str
  var greeted: int
  var served: int
  var turnedAway: int
  var found: bool
  var connects: int
  var disconnects: int
  var proxies: int

  action start(rule: str, chosen: str): bool = all {
    mutant' = rule,
    policy' = chosen,
    proxy' = "none",
    attached' = 0,
    opened' = 0,
    online' = false,
    left' = false,
    everServed' = false,
    offered' = "none",
    waiting' = "none",
    greeted' = 0,
    served' = 0,
    turnedAway' = 0,
    found' = false,
    connects' = 0,
    disconnects' = 0,
    proxies' = 0,
  }

  action initWith(rule: str): bool = {
    nondet chosen = Set("keepProxy", "stopProxy").oneOf()
    start(rule, chosen)
  }

  action init = initWith("none")
  action initStopsAPromisedProxy = initWith("stopsAPromisedProxy")
  action initHandsOutAStoppingProxy = initWith("handsOutAStoppingProxy")
  action initKeepsAnIdleProxy = initWith("keepsAnIdleProxy")
  action initStopsAKeptProxy = initWith("stopsAKeptProxy")
  action initKeepsAnUnusedProxy = initWith("keepsAnUnusedProxy")
  action initForgetsTheWaiting = initWith("forgetsTheWaiting")
  action initHidesTheEnd = initWith("hidesTheEnd")
  action initRevivesTheProxy = initWith("revivesTheProxy")

  // A proxy without a connection asks the hub to stop it, except one that is to wait for its device.
  def retires(isOnline: bool, hasServed: bool): bool = and {
    not(isOnline),
    if (policy == "stopProxy") mutant != "keepsAnIdleProxy"
    else if (hasServed) mutant == "stopsAKeptProxy"
    else mutant != "keepsAnUnusedProxy",
  }

  action connectWith(greeting: str): bool = {
    val waits = proxy == "stopping" and mutant != "handsOutAStoppingProxy"
    val starts = proxy == "none"
    all {
      offered == "none",
      waiting == "none",
      mutant' = mutant,
      policy' = policy,
      greeted' = greeted + 1,
      proxy' = if (starts) "running" else proxy,
      attached' = if (starts) 1 else if (waits) attached else attached + 1,
      opened' = if (starts) 0 else opened,
      online' = online,
      left' = left,
      everServed' = if (starts) false else everServed,
      offered' = if (waits) "none" else greeting,
      waiting' = if (waits) greeting else "none",
      served' = served,
      turnedAway' = turnedAway,
      found' = (starts or proxy == "running"),
      connects' = if (waits) connects else connects + 1,
      disconnects' = disconnects,
      proxies' = if (starts) proxies + 1 else proxies,
    }
  }

  action connect = {
    nondet greeting = GREETINGS.oneOf()
    connectWith(greeting)
  }

  action leave = all {
    online,
    not(left),
    offered == "none",
    left' = true,
    mutant' = mutant,
    policy' = policy,
    proxy' = proxy,
    attached' = attached,
    opened' = opened,
    online' = online,
    everServed' = everServed,
    offered' = offered,
    waiting' = waiting,
    greeted' = greeted,
    served' = served,
    turnedAway' = turnedAway,
    found' = found,
    connects' = connects,
    disconnects' = disconnects,
    proxies' = proxies,
  }

  // The proxy notices the end of its connection first, and then looks at the next one.
  action proxyRuns = {
    val stays = online and not(left)
    val noConnectionComes = attached == opened or mutant == "stopsAPromisedProxy"
    val stopsFirst = left and retires(false, everServed) and noConnectionComes
    val looks = offered != "none" and not(stopsFirst)
    val serves = looks and offered == "valid"
    val nowOnline = stays or serves
    val stopsNow = stopsFirst or (looks and retires(nowOnline, everServed or serves))
    all {
      proxy == "running",
      left or offered != "none",
      mutant' = mutant,
      policy' = policy,
      proxy' = if (stopsNow) "stopping" else "running",
      attached' = attached,
      opened' = if (looks) opened + 1 else opened,
      online' = nowOnline,
      left' = false,
      everServed' = (everServed or serves),
      offered' = if (looks) "none" else offered,
      waiting' = waiting,
      greeted' = greeted,
      served' = if (serves) served + 1 else served,
      turnedAway' = if (looks and not(serves)) turnedAway + 1 else turnedAway,
      found' = not(stopsNow),
      connects' = connects,
      disconnects' = disconnects,
      proxies' = proxies,
    }
  }

  action proxyEnds = {
    val follower = if (mutant == "forgetsTheWaiting") "none" else waiting
    val starts = follower != "none"
    all {
      proxy == "stopping",
      mutant' = mutant,
      policy' = policy,
      proxy' = if (starts) "running" else "none",
      attached' = if (starts) 1 else 0,
      opened' = 0,
      online' = false,
      left' = false,
      everServed' = false,
      offered' = follower,
      waiting' = "none",
      greeted' = greeted,
      served' = served,
      turnedAway' = turnedAway,
      found' = starts,
      connects' = if (starts) connects + 1 else connects,
      disconnects' = if (mutant == "hidesTheEnd") disconnects else disconnects + 1,
      proxies' = if (starts and mutant != "revivesTheProxy") proxies + 1 else proxies,
    }
  }

  action step = any {
    connect,
    leave,
    proxyRuns,
    proxyEnds,
  }

  val onItsWay = (if (offered == "none") 0 else 1) + (if (waiting == "none") 0 else 1)

  val noConnectionIsForgotten = and {
    greeted == served + turnedAway + onItsWay,
    offered != "none" implies proxy == "running",
    waiting != "none" implies proxy == "stopping",
    proxy == "running" implies attached == opened + (if (offered == "none") 0 else 1),
  }

  val oneProxyAtATime = proxies == disconnects + (if (proxy == "none") 0 else 1)

  val anIdleProxyStops =
    proxy == "running" and not(online) and offered == "none" implies policy == "keepProxy" and everServed

  val aKeptProxyRuns = policy == "keepProxy" and everServed implies proxy == "running"

  val aStoppingProxyIsHidden = found == (proxy == "running")

  val onlyAServingProxyIsOnline = online implies proxy == "running" and everServed

  val invariant = and {
    noConnectionIsForgotten,
    oneProxyAtATime,
    anIdleProxyStops,
    aKeptProxyRuns,
    aStoppingProxyIsHidden,
    onlyAServingProxyIsOnline,
  }

  run deviceReturnsWhileItsProxyStopsTest = start("none", "stopProxy")
    .then(connectWith("valid"))
    .then(proxyRuns)
    .then(leave)
    .then(proxyRuns)
    .expect(proxy == "stopping" and not(found))
    .then(connectWith("valid"))
    .expect(connects == 1 and waiting == "valid")
    .then(proxyEnds)
    .then(proxyRuns)
    .expect(served == 2 and proxies == 2 and disconnects == 1)

  run promisedProxyIsNotStoppedTest = start("none", "stopProxy")
    .then(connectWith("valid"))
    .then(proxyRuns)
    .then(leave)
    .then(connectWith("valid"))
    .then(proxyRuns)
    .expect(served == 2 and proxies == 1 and found)

  run keptProxyServesTheNextConnectionTest = start("none", "keepProxy")
    .then(connectWith("broken"))
    .then(proxyRuns)
    .expect(proxy == "stopping" and turnedAway == 1)
    .then(proxyEnds)
    .then(connectWith("valid"))
    .then(proxyRuns)
    .then(leave)
    .then(proxyRuns)
    .expect(proxy == "running" and not(online))
}
