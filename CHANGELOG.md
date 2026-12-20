# Changelog

All notable changes to SmartBFT are documented in this file.

## [Unreleased]

## [v1.1.2] - 2026-12-20

This release fixes a liveness bug of v1.1.0 and v1.1.1: a view that carries a
proposal may never decide it when f nodes are down. It is compatible with
v1.1.0 and v1.1.1, but, like them, **not compatible with v1.0.3**. See
[Upgrading to v1.1.2](#upgrading-to-v112) before you upgrade.

> **Upgrading from v1.0.3 is breaking.** v1.1.2 includes every breaking change
> of [v1.1.0](#v110---2026-12-16), so the whole cluster must be stopped and
> upgraded together, and the application must be updated to the new signing
> API. `go get -u` now moves you from v1.0.3 straight to v1.1.2. To stay on
> v1.0.3, pin it as described in the v1.1.0 notes.

### Fixed

- **A carried proposal is decided when a node starts the view late.** A node
  that was still changing the view dropped the prepares and commits that the
  others sent it for the new view, and they send them only once. If such a
  node was needed for the quorum, as when f nodes are down, the carried
  proposal wasn't decided in the view, and each later view could repeat this.
  A node now keeps the pre-prepares, prepares and commits it gets for a later
  view, at most three for each node, and passes them to that view when it
  starts it. (#842)
- A view that a sync already started with the carried proposal isn't
  restarted when the view changer then acts on the new view message for it, so
  it keeps the votes it collected. (#842)

### Known issues

The two known issues of v1.1.0 are still open (#831, #832), and there is one
more of the same kind (#843): a view that is restarted with the same number,
for example after a leader rotation or a sync, can lose the messages that
arrive while it restarts. In each of them a node can wait at a sequence until a
view change. They don't affect safety; see [v1.1.0](#v110---2026-12-16). Fixes
are planned for a later release.

### Upgrading to v1.1.2

**From v1.1.0 or v1.1.1.** No configuration changes are needed, and v1.1.0,
v1.1.1 and v1.1.2 nodes can run in the same cluster. Upgrade the nodes one at a
time, as described in [Upgrading to v1.1.1](#upgrading-to-v111). From v1.1.0,
also check the application for the v1.1.1 change: `VerifyProposal` isn't
called for a carried proposal.

**From v1.0.3 or older.** Follow the steps for v1.0.3 in
[Upgrading to v1.1.1](#upgrading-to-v111), with v1.1.2 in place of v1.1.1.

## [v1.1.1] - 2026-12-17

This release stops a view from asking the application to verify a proposal
again after a view change carried it in. It is compatible with v1.1.0, but, like
v1.1.0, **not compatible with v1.0.3**. See
[Upgrading to v1.1.1](#upgrading-to-v111) before you upgrade.

> **Upgrading from v1.0.3 is breaking.** v1.1.1 includes every breaking change
> of [v1.1.0](#v110---2026-12-16): protocol version 2, so the whole cluster must
> be stopped and upgraded together, and the new signing API, so an application
> built for v1.0.3 doesn't compile against v1.1.1. `go get -u` now moves you
> from v1.0.3 straight to v1.1.1. To stay on v1.0.3, pin it as described in the
> v1.1.0 notes.

### Changed

- **A carried proposal isn't verified again.** A proposal that a view change
  carries into the next view isn't passed to `Verifier.VerifyProposal` again;
  the view takes its requests from `Verifier.RequestsFromProposal`. An
  application whose verification depends on the time, and rejects the
  proposal later, no longer keeps the nodes from deciding it. More than f
  nodes held it in flight, so at least one honest node verified it. Other
  proposals are verified by more than f honest nodes before they are decided.
  With a `VerifyProposal` that gives the same result on every node, this makes
  no difference. Otherwise a carried proposal may be decided that most honest
  nodes would reject, and `RequestsFromProposal` and `Application.Deliver` may
  get a proposal that `VerifyProposal` wasn't called with on that node.
  (#833, #834)

### Known issues

The two known issues of v1.1.0 are still open (#831, #832). A node restored or
restarted in the middle of a proposal can wait at that sequence until a view
change. They don't affect safety; see [v1.1.0](#v110---2026-12-16). They don't
affect the upgrade from v1.0.3 either, which drains traffic and stops all nodes
first. They do affect a rolling upgrade from v1.1.0 under traffic, so follow
the steps in [Upgrading to v1.1.1](#upgrading-to-v111). Fixes are planned for a
later release.

### Upgrading to v1.1.1

**From v1.1.0.** No configuration changes are needed, and v1.1.0 and v1.1.1
nodes can run in the same cluster.

1. **Check the application.** `VerifyProposal` is no longer called for a
   carried proposal (see the change above), so `RequestsFromProposal` and
   `Deliver` can get a proposal that `VerifyProposal` wasn't called with on
   that node. Make sure the application doesn't rely on `VerifyProposal`
   having run first, for example on state that it caches there and uses in
   `Deliver`.
2. **Upgrade the nodes one at a time.** After you restart a node, wait until it
   decides again, or until its last decision matches the other nodes', before
   you upgrade the next one. A node restarted in the middle of a proposal can
   wait at that sequence until a view change (#831, #832). If you stop another
   node while it waits, a cluster that tolerates only one fault, such as four
   nodes, can't decide until a view change.

**From v1.0.3.** You don't need to upgrade to v1.1.0 first. Follow the v1.1.0
[Upgrade instructions](#upgrade-instructions), with v1.1.1 in place of v1.1.0.
In short:

1. **Update the application to the new signing API** of
   [v1.1.0](#commit-signatures-cover-the-commit-view-820-821). Also read the
   change above: `VerifyProposal` isn't called for a carried proposal.
2. **Stop all v1.0.3 nodes in a consistent state.** Drain submission traffic,
   verify that all nodes have reached the same last decision, and only then
   shut them all down. No v1.0.3 node can run while any v1.1.1 node is running.
3. **Back up the application layer.** This is recommended.
4. **Upgrade all nodes** to v1.1.1.
5. **Restart the network.**

**From a version older than v1.0.3.** First upgrade every node to v1.0.3 (a
rolling upgrade is fine for that step), then follow the steps for v1.0.3. Never
run a node older than v1.0.3 together with v1.1.1 nodes.

## [v1.1.0] - 2026-12-16

This release fixes how a proposal found during a view change is carried into
the next view and committed there. It also makes view changes, restarts and
reconfigurations more robust. It changes the consensus protocol and the public
API, so it is **not compatible with v1.0.3**. See
[Upgrade instructions](#upgrade-instructions) before you upgrade.

> **This minor release is breaking.** The module path stays
> `github.com/hyperledger/SmartBFT`, so Go treats v1.1.0 as compatible with
> v1.0.3, and `go get -u` moves you onto it. A `require` of v1.0.3 in your
> `go.mod` doesn't prevent that. `go get -u` upgrades to the latest minor
> version anyway, and under minimal version selection, a dependency that
> requires v1.1.0 wins. To stay on v1.0.3 until you are ready to make the
> application changes and follow the upgrade instructions below, do one of the
> following:
>
> - Run `go get github.com/hyperledger/SmartBFT@v1.0.3` after every
>   `go get -u`.
> - Add `replace github.com/hyperledger/SmartBFT => github.com/hyperledger/SmartBFT v1.0.3`
>   to your `go.mod`.

> **Application changes required.** The application must now sign a **new
> message type**, `types.ProposalInView`. It is the proposal together with the
> view in which the commit signature is made (`CommitView`).
> `Signer.SignProposal` receives it, and the signature must cover the commit
> view. `Verifier.VerifyConsenterSig` must return that view. An application
> built for v1.0.3 doesn't compile against v1.1.0 and must be updated. See
> [Commit signatures cover the commit view](#commit-signatures-cover-the-commit-view-820-821).

### Breaking changes

#### Protocol version 2; no rolling upgrade

- `types.ProtocolVersion` and `types.MinSupportedProtocolVersion` are both `2`.
  A v1.1.0 node ignores consensus messages without a version (nodes before
  v1.0.3) and messages of version 1 (v1.0.3 nodes), and v1.0.3 nodes ignore
  messages from v1.1.0 nodes. Ignored messages produce a warning once per
  sender. (#761)
- v1.0.3 and v1.1.0 nodes can't run in the same cluster. The whole cluster must
  be stopped and then upgraded.
- Nodes older than v1.0.3 don't check the version and process v1.1.0 messages
  with the old protocol, so they are not safe to run alongside v1.1.0 nodes.
  Upgrade them to v1.0.3 first (a rolling upgrade is fine for that step), then
  follow the instructions below.
- Only consensus messages carry the version. Forwarded client requests and
  decisions that the application syncs from other nodes don't, so the
  application has to keep those apart across versions.

#### Commit signatures cover the commit view (#820, #821)

A proposal carried into a later view keeps its bytes and metadata, so a commit
signature now covers the view in which it was made too. All signatures in a
decision certificate must be from one view.

- **The application signs a new message:
  `types.ProposalInView{Proposal, CommitView}`.** `api.Signer.SignProposal`
  takes it instead of a `types.Proposal`. The signature must cover
  `CommitView`, not the view in the proposal's metadata, and the view must be
  readable from the signature.
- **`api.Verifier.VerifyConsenterSig`** returns
  `(commitView uint64, auxiliaryInput []byte, err error)`. A signature that
  doesn't include a view is invalid.
- **`api.Verifier.AuxiliaryData`** must still extract the auxiliary data from
  signatures made before the upgrade. A node that restarts after sending such a
  commit signs it again with the old auxiliary data.
- **`api.Application.Deliver`**: the application should read the commit view
  from the signatures and store it with the proposal, but leave it out of the
  data it hashes. Nodes that commit a carried proposal in different views must
  store the same block.
- **`consensus.Consensus.LastCommitView`** (new, `*uint64`) is the view in which
  `LastSignatures` were made. Set it on every start whose last decision was made
  after the upgrade. Leave it `nil` only for decisions made before the upgrade.
  If a node restarts with `nil` at a post-upgrade decision, it keeps the old
  blacklist while the other nodes update theirs, which breaks leader rotation.
- **`types.Decision.CommitView`** (new, `*uint64`): the same rule applies to
  decisions returned from `api.Synchronizer.Sync`.
- **`types.Checkpoint.SetDecision`** and **`types.Checkpoint.WithoutCommitView`**
  (new). This matters to an application that sets the checkpoint itself.
  `SetDecision` treats a decision with a `nil` `CommitView` (other than the
  genesis proposal) as made before the upgrade, so its signatures aren't
  verified. `Set` treats the decision as made after the upgrade.
- **`api.Synchronizer.Sync`**: a fetched decision is valid only if a quorum of
  its signers signed it in one view. SmartBFT keeps only the signatures of that
  view, one per signer, and drops the rest. Decisions made before the upgrade
  have no view in their signatures, and the application verifies them as
  before. A node that was behind the others at upgrade time syncs such a
  decision.
- For the first decision after the upgrade, and after a membership change,
  SmartBFT doesn't verify the previous commit signatures in the proposal, and
  the blacklist stays unchanged. An application without a
  `MembershipNotifier` instead advances the verification sequence in a decision
  that changes the membership.
- Certificates received from other nodes are bounded. Signatures of non-members
  are dropped without being verified, and a certificate with more than twice as
  many signatures as there are nodes is rejected.

See `examples/naive_chain` for a minimal implementation of the new
`Signer`/`Verifier` contract.

#### Wire format

- `StateTransferResponse` has a new field, `carried` (3): the proposal that the
  responder's view carried into it at that sequence, if any. (#795)

### Changed

- **Carrying the in-flight proposal into the next view.** A proposal found
  during a view change, which may already be committed elsewhere, is no longer
  committed again in the view in which it was proposed. Every node starts the
  new view with it, bytes unchanged, and decides it there with the votes of the
  new view. A carried proposal doesn't count as a decision in the view it is
  carried into. (#784, #786, #790, #794, #800, #806, #811)
- **Joining a view change at f+1.** A node always joins a view change once it
  receives view change messages from f+1 nodes. It still sends its view data
  only after it has them from Q-1 nodes. `ViewChangeTimeout` now starts when a
  node starts or joins a view change. (#763)
- **Deprecated: `types.Configuration.SpeedUpViewChange`.** It is ignored, has
  been removed from `DefaultConfig`, and will be removed in a later release.
  (#763)

### Fixed

- A node never starts a view it has left again, including after a sync, a
  leader rotation, a restart in the middle of a view change, or a
  reconfiguration. (#766, #773, #775, #808)
- A node acts on at most one new view message per view, and ignores a new view
  message for the view it restarts in. (#770, #771)
- An in-flight proposal stays prepared across a restart, and the prepared flag
  is kept when the same proposal is stored again. (#777, #782)
- A node restarts in the view a proposal was carried into, and keeps its vote
  for a decided carried proposal across a restart. (#779, #814, #817)
- A sync no longer drops a newer decision from an earlier view. (#788)
- State transfer responses report the carried proposal, and responses are
  matched on it. (#795, #797)
- A sync into a view with a carried proposal doesn't write a new view record.
  (#804)
- After a reconfiguration, a node continues in the controller's view when that
  view is later than the checkpoint's. (#802)
- A node starts a later view afresh after a restore into an earlier one. (#809)
- A heartbeat timeout of a view that the controller has left is ignored. (#816)
- A view restarted at the same view and sequence goes on with the proposal it
  was in the middle of, and refuses a different pre-prepare at that sequence.
  (#830)

### Known issues

These are minor and don't affect safety: a node never votes twice at one
sequence. They don't affect the upgrade path either, since the upgrade
instructions drain traffic before the nodes are shut down, so no proposal is in
flight when they restart. A cluster with client traffic recovers on its own,
because the request timeouts trigger a view change. Only an idle cluster may
wait until new requests arrive. No operator action is needed. Fixes are planned
for a later release.

- A node restored or restarted in the middle of a proposal can wait at that
  sequence until a view change, since peers that already have its vote don't
  send theirs again. (#831)
- A restart restores a view in the middle of a proposal only from the last
  records of the write ahead log, so after some crashes the node waits at that
  sequence until a view change. (#832)

### Dependencies

- `golang.org/x/sync` from v0.24.0 to v0.25.0. (#768)
- CI: `google/osv-scanner-action` reusable workflows from v2.7.0 to v2.7.1.
  (#767)

### Upgrade instructions

v1.1.0 is not compatible with v1.0.3 (see
[Protocol version 2](#protocol-version-2-no-rolling-upgrade)), so the upgrade
requires downtime for the whole cluster.

**Prerequisite: nodes older than v1.0.3.** First upgrade every node running a
version older than v1.0.3 to v1.0.3. A rolling upgrade is fine for that step.
Never run a node older than v1.0.3 together with v1.1.0 nodes. Such a node
doesn't check the protocol version and processes v1.1.0 messages with the old
protocol, which is not safe.

1. **Update the application to the new signing API.** The application must now
   sign a new message type, which includes the view:
   - `Signer.SignProposal` receives a `types.ProposalInView`. Sign the proposal
     together with its `CommitView`, so that the view can be read back from the
     signature.
   - `Verifier.VerifyConsenterSig` returns the commit view read from the
     signature, and rejects a signature that has none.
   - `Verifier.AuxiliaryData` still reads signatures made before the upgrade.
   - On `Deliver`, store the commit view with the proposal, outside the data
     that is hashed into the block.
   - Set `Consensus.LastCommitView` on start, and `Decision.CommitView` in
     `Sync` results, for every decision made after the upgrade.

   See `examples/naive_chain/node.go` for a minimal example of the
   `Signer`/`Verifier` part. It doesn't store the commit view on `Deliver`,
   doesn't implement `Sync`, and doesn't set `LastCommitView`.
2. **Stop all nodes running SmartBFT v1.0.3 in a consistent state** before
   upgrading to v1.1.0. Drain submission traffic, verify that all nodes have
   reached the same state (the same last decision), and only then shut all the
   nodes down. No v1.0.3 node can run while any v1.1.0 node is running.
   In Hyperledger Fabric v3.x, for example, put all nodes into
   *maintenance mode*, verify that every node has reached that point, and only
   then shut them down.
3. **Back up the application layer** after you shut down the nodes. This is
   recommended.
4. **Upgrade all nodes** to v1.1.0.
5. **Restart the network.**

[Unreleased]: https://github.com/hyperledger/SmartBFT/compare/v1.1.2...HEAD
[v1.1.2]: https://github.com/hyperledger/SmartBFT/compare/v1.1.1...v1.1.2
[v1.1.1]: https://github.com/hyperledger/SmartBFT/compare/v1.1.0...v1.1.1
[v1.1.0]: https://github.com/hyperledger/SmartBFT/compare/v1.0.3...v1.1.0
