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
  Scenario: A recovered node can be announced again
    Given a watched node that was announced as AddressTerminated and is not quarantined
    When the node becomes reachable again
    Then heartbeats resume and a later outage is announced again

  @SCN-RWT-004 @EARS-RWT-003 @status:reverse-draft
  Scenario: Quarantine blocks recovery
    Given a watched node that was announced as AddressTerminated and then quarantined
    When the node is reported reachable again
    Then the node stays quarantined, receives no heartbeat, and is not announced again

  @SCN-RWT-005 @EARS-RWT-004 @EARS-RWT-005 @status:reverse-draft
  Scenario: Commands are deferred during publication and rejected after stop
    Given an AddressTerminated publication in progress
    When actors are watched and unwatched, the publication finishes, and the watcher is stopped
    Then commands during the publication are deferred, commands afterwards apply, and commands after stop are rejected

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
