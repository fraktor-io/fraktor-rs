# SPDX-License-Identifier: Apache-2.0
# language: en
Feature: Remote watching of nodes with watched actors

  @SCN-RWT-001 @EARS-RWT-001 @status:reverse-draft
  Scenario: Only nodes with watched actors receive heartbeats
    Given a remote node with no watched actors
    When a heartbeat tick runs, an actor on the node is watched, and the watch is removed again
    Then a heartbeat is sent only while the watch exists

  @SCN-RWT-002 @EARS-RWT-002 @status:reverse-draft
  Scenario: An unreachable node is announced and quarantined once
    Given a watched node whose UID is known
    When the failure detector reports the node unavailable on two reaps
    Then the first reap requests quarantine and publishes AddressTerminated, and the second reap publishes nothing

  @SCN-RWT-003 @EARS-RWT-002 @status:reverse-draft
  Scenario: A node can be announced again after a new first watch
    Given a watched node that was announced as AddressTerminated
    When its last watch is removed, an actor on the node is watched again, and the node stops answering
    Then AddressTerminated is published again

  @SCN-RWT-004 @EARS-RWT-003 @status:reverse-draft
  Scenario: Only a new first watch makes a node reachable again
    Given a watched node that was announced as AddressTerminated
    When the node answers late, is watched once more, and loses its last watch
    Then it stays unreachable without heartbeats until an actor on the node is watched again

  @SCN-RWT-006 @EARS-RWT-006 @status:reverse-draft
  Scenario: Local watchers learn that an unreachable or unknown node terminated
    Given local actors that watch actors on a node that never answers or whose host cannot be resolved
    When the node is reaped as unreachable or its host is reported unknown
    Then every local watcher receives Terminated with address termination

  @SCN-RWT-007 @EARS-RWT-007 @status:reverse-draft
  Scenario: Identify toward an unknown host yields an empty identity
    Given an Identify request sent to a host that cannot be resolved
    When the host is reported unknown
    Then the requester receives an ActorIdentity without an actor reference
