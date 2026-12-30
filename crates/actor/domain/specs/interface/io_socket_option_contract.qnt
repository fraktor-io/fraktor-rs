// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
// spec-version: 0.2.0
//
// A caller supplies standard socket options in order. Only the option name determines
// which hook applies it. Payload validation and host support are outside this contract.
//
// Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f
// impl: actor/src/main/scala/org/apache/pekko/io/Inet.scala:37-169
// impl: actor/src/main/scala/org/apache/pekko/io/Tcp.scala:67-103
// impl: actor/src/main/scala/org/apache/pekko/io/TcpListener.scala:69
// impl: actor/src/main/scala/org/apache/pekko/io/TcpOutgoingConnection.scala:55
// impl: actor/src/main/scala/org/apache/pekko/io/TcpConnection.scala:235
// spec: actor-tests/src/test/scala/org/apache/pekko/io/InetSocketOptionSpec.scala:33-56
// Differences: none.
module io_socket_option_contract {
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/Inet.scala:110-169
  pure val INET = Set(ReceiveBufferSize, ReuseAddress, ReusePort, SendBufferSize, TrafficClass)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/Tcp.scala:67-103
  pure val TCP = Set(KeepAlive, OobInline, TcpNoDelay)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/Inet.scala:110-169
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/Tcp.scala:67-103
  type Setting = ReceiveBufferSize | ReuseAddress | ReusePort | SendBufferSize | TrafficClass
    | KeepAlive | OobInline | TcpNoDelay

  // fraktor-added: the requested order and the two sequences observed by the host.
  type State = { requested: List[Setting], beforeBind: List[Setting], afterConnect: List[Setting] }

  // fraktor-added: the one state variable.
  var state: State

  // The same options override both beforeServerSocketBind and beforeConnect.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/Inet.scala:117-147
  pure def before(setting: Setting): bool = Set(ReceiveBufferSize, ReuseAddress, ReusePort).contains(setting)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/Inet.scala:155-169
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/Tcp.scala:76-102
  pure def after(setting: Setting): bool = Set(SendBufferSize, TrafficClass).union(TCP).contains(setting)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/TcpListener.scala:69
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/TcpConnection.scala:235
  pure def hooks(options: List[Setting]): State = {
    requested: options,
    beforeBind: options.select(x => before(x)),
    afterConnect: options.select(x => after(x)),
  }

  // fraktor-added: no options yet.
  action init: bool = state' = hooks([])

  // fraktor-added: each prefix is a complete request, including repeats of an option.
  action step: bool = {
    nondet setting = INET.union(TCP).oneOf()
    state' = hooks(state.requested.append(setting))
  }

  // fraktor-added: apply the listener's reuse option too late.
  action mutantLateReuse: bool = state' = { requested: [ReusePort], beforeBind: [], afterConnect: [ReusePort] }

  // fraktor-added: apply a TCP option before the socket is connected.
  action mutantEarlyNoDelay: bool = state' = { requested: [TcpNoDelay], beforeBind: [TcpNoDelay], afterConnect: [] }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/Inet.scala:117-169
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/Tcp.scala:76-102
  val invariant: bool = and {
    state.beforeBind.length() + state.afterConnect.length() == state.requested.length(),
    state.beforeBind.indices().forall(i => not(after(state.beforeBind.nth(i)))),
    state.afterConnect.indices().forall(i => not(before(state.afterConnect.nth(i)))),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-tests/src/test/scala/org/apache/pekko/io/InetSocketOptionSpec.scala:33-56
  run reuseTest = init.then(all { state' = hooks([ReusePort, KeepAlive, ReusePort]) })
    .expect(state.beforeBind == [ReusePort, ReusePort] and state.afterConnect == [KeepAlive] and invariant)

  // fraktor-added: both wrong hook selections violate the contract.
  run wrongHooksTest = init.then(mutantLateReuse).expect(not(invariant))
    .then(mutantEarlyNoDelay).expect(not(invariant))
}
