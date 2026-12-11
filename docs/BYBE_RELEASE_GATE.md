# BYBE paper validation — release gate

This branch is NOT approved for real trading. It requires a simulated trader,
valid fresh inputs, complete Signal -> Risk -> Allocation stages, matching
holdings at execution, validated absolute targets, and a one-use authorization.
Risk caps and cash reserves are checked; the temporary default is conservative.
The decision TTL is 300 seconds and order admission TTL 30 seconds. These values
are engineering test defaults, not proven profitable strategy parameters.

CoinDesk: HTTP 401/403 clears the affected feed cache and pauses that topic
for one hour; set BYBE_DISABLE_COINDESK=true to opt out. Missing feeds are not
replaced with fabricated values. Existing historical evaluator data may remain
in the matrix until freshness checks expire; verify full invalidation in runtime.

Updater: scripts/BYBE-Update.ps1 checks the latest immutable stable
bybe-vMAJOR.MINOR.PATCH release, verifies GitHub SHA256, tagged source commit,
flat allowlisted ZIP, per-file hashes, and version. -Stage explicitly downloads
to a new side-by-side directory. It NEVER replaces executables, starts a bot,
or modifies configuration, keys, logs, or history. The existing installation
is retained. No automatic activation or migration is approved yet. A release
must first be built, source-locked to its bundled tentacles, tested on Windows,
and published as immutable; no such release is published by this PR.

Outstanding before merge: full OctoBot integration tests including simulated
orders, initialized portfolio, all failure/stale paths, async race conditions,
actual Nemotron quota behavior, source-locked executable + local tentacles,
auth-feed invalidation and safe updater activation/rollback with a stopped node.
Offline tests are not production validation.
