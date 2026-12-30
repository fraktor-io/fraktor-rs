// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
// spec-version: 0.2.0
//
// Receive and send buffers require a positive byte count. Each option name
// determines its hook. Host support is outside this contract.
//
// Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f
// impl: actor/src/main/scala/org/apache/pekko/io/Inet.scala:37-169
// impl: actor/src/main/scala/org/apache/pekko/io/Tcp.scala:67-103
// impl: actor/src/main/scala/org/apache/pekko/io/TcpListener.scala:69
// impl: actor/src/main/scala/org/apache/pekko/io/TcpOutgoingConnection.scala:55
// impl: actor/src/main/scala/org/apache/pekko/io/TcpConnection.scala:235
// spec: actor-tests/src/test/scala/org/apache/pekko/io/InetSocketOptionSpec.scala:33-56
// spec: actor-tests/src/test/scala/org/apache/pekko/io/TcpIntegrationSpec.scala:167-168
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

  // fraktor-added: a buffer construction attempt alongside each ordered request.
  type State = {
    requested: List[Setting], beforeBind: List[Setting], afterConnect: List[Setting],
    bytes: int, accepted: bool,
  }

  // fraktor-added: the one state variable.
  var state: State

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/Inet.scala:117-121
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/Inet.scala:155-157
  pure def validBufferSize(bytes: int): bool = bytes >= 1

  // The same options override both beforeServerSocketBind and beforeConnect.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/Inet.scala:117-147
  pure def before(setting: Setting): bool = Set(ReceiveBufferSize, ReuseAddress, ReusePort).contains(setting)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/Inet.scala:155-169
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/Tcp.scala:76-102
  pure def after(setting: Setting): bool = Set(SendBufferSize, TrafficClass).union(TCP).contains(setting)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/TcpListener.scala:69
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/TcpConnection.scala:235
  pure def hooks(options: List[Setting], bytes: int): State = {
    bytes: bytes,
    accepted: validBufferSize(bytes),
    requested: options,
    beforeBind: options.select(x => before(x)),
    afterConnect: options.select(x => after(x)),
  }

  // fraktor-added: no options yet.
  action init: bool = state' = hooks([], 0)

  // Only constructed options join the request, including repeats.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/Inet.scala:117-121
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/Inet.scala:155-157
  action step: bool = {
    nondet setting = INET.union(TCP).oneOf()
    nondet bytes = Set(-2147483648, -1, 0, 1, 1024, 2147483647).oneOf()
    val buffer = setting == ReceiveBufferSize or setting == SendBufferSize
    val requested = if (buffer and not(validBufferSize(bytes))) state.requested else state.requested.append(setting)
    state' = hooks(requested, bytes)
  }

  // fraktor-added: apply the listener's reuse option too late.
  action mutantLateReuse: bool = state' = { ...hooks([ReusePort], 1), beforeBind: [], afterConnect: [ReusePort] }

  // fraktor-added: apply a TCP option before the socket is connected.
  action mutantEarlyNoDelay: bool = state' = { ...hooks([TcpNoDelay], 1), beforeBind: [TcpNoDelay], afterConnect: [] }

  // fraktor-added: accept a zero-byte socket buffer.
  action mutantAcceptZero: bool = state' = { ...hooks([ReceiveBufferSize], 0), accepted: true }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/Inet.scala:117-169
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/Tcp.scala:76-102
  val invariant: bool = and {
    state.accepted == (state.bytes > 0),
    state.beforeBind.length() + state.afterConnect.length() == state.requested.length(),
    state.beforeBind.indices().forall(i => not(after(state.beforeBind.nth(i)))),
    state.afterConnect.indices().forall(i => not(before(state.afterConnect.nth(i)))),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-tests/src/test/scala/org/apache/pekko/io/InetSocketOptionSpec.scala:33-56
  run reuseTest = init.then(all { state' = hooks([ReusePort, KeepAlive, ReusePort], 1024) })
    .expect(state.beforeBind == [ReusePort, ReusePort] and state.afterConnect == [KeepAlive] and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/Inet.scala:117-121
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/Inet.scala:155-157
  run bufferSizeTest = init.expect(not(state.accepted) and invariant)
    .then(all { state' = hooks([ReceiveBufferSize], 1) }).expect(state.accepted and invariant)
    .then(all { state' = hooks([SendBufferSize], 2147483647) }).expect(state.accepted and invariant)
    .then(all { state' = hooks([], -2147483648) }).expect(not(state.accepted) and invariant)
    .then(mutantAcceptZero).expect(not(invariant))

  // fraktor-added: both wrong hook selections violate the contract.
  run wrongHooksTest = init.then(mutantLateReuse).expect(not(invariant))
    .then(mutantEarlyNoDelay).expect(not(invariant))
}
