# Retired — superseded or DRAFT plists kept for posterity

Plists here are **not deployed**. The `scryer deploy` script ignores
this subdirectory by design — top-level `ops/launchd/` is what gets
synced into `~/Library/LaunchAgents/`.

Three reasons a plist lands here:

1. **Superseded**: replaced by a scryer-managed equivalent. Preserved
   so the migration history is auditable in-repo (which Python script
   ran when, what was its cadence, what scryer plist replaced it).
2. **DRAFT**: the fetcher, CLI, or schema the plist depends on hasn't
   shipped yet. Keep the plist here until the fetcher lands, then move
   it back to top-level (and update the corresponding wishlist entry).
   `scryer deploy` also has a defense-in-depth guard that skips
   top-level plists containing the `DRAFT — pending` marker, but the
   load-bearing convention is "DRAFT lives here."
3. **Project shutdown (2026-08-17)**: the installed copy in
   `~/Library/LaunchAgents/` had drifted from its repo source, or had
   no repo source at all. The installed copy is the one that actually
   ran, so it is preserved here verbatim rather than deleted.

For superseded plists: the corresponding files in
`~/Library/LaunchAgents/` should also be unloaded — confirm with
`launchctl list | grep <label>` (no row = unloaded). Once you're
satisfied scryer's replacement is producing equivalent data, you can
delete the file from `~/Library/LaunchAgents/` (this directory keeps
the historical record).

## What's retired

| Retired plist | Replaced by | Migrated in |
|---------------|-------------|-------------|
| `com.adamnoonan.quant-work.geckoterminal-fetcher.plist` | `com.adamnoonan.scryer.geckoterminal-trades.plist` | Phase 25 (commit `d5f1013`) |
| `com.adamnoonan.scryer.jito-bundle-tape.plist` | `com.adamnoonan.scryer.runner-jito-bundle-tape.plist` (manifest-driven Phase-B) | Wishlist 51a launch (2026-05-02) |
| `com.adamnoonan.scryer.validator-client-refresh.plist` | `ops/sources/validator-client.toml` running on the multi-manifest `runner-tick.plist` | Wishlist 51b launch (2026-05-02) |
| `com.adamnoonan.scryer.clmm-pool-state-watch.plist` | DRAFT — wishlist 51c. References `scry solana clmm-pool-state watch` (nonexistent). Move back to top-level when the `scryer-fetch-solana-pool-state` crate ships. | Wishlist 51c prep (2026-05-02) |
| `com.adamnoonan.scryer.dlmm-pool-state-watch.plist` | DRAFT — wishlist 51d. Same shape as 51c above; references nonexistent CLI. | Wishlist 51d prep (2026-05-02) |
| `com.adamnoonan.scryer.dex-xstock-swaps.plist` | DRAFT — wishlist 51e. References `--once` / `--lookback-secs` mode that the existing CLI does not yet expose. | Wishlist 51e prep (2026-05-02) |
| `com.adamnoonan.scryer.alpha-cex-bbo.plist` | Nothing — project shutdown. This is the **installed** copy, which had drifted from `deferred/`: it points at the `bin/alpha-cohort/` install and `manifests-alpha-cohort`, not the debug cargo target. Keep this one, not the `deferred/` copy. | Shutdown (2026-08-17) |
| `com.adamnoonan.scryer.alpha-jupiter-quotes.plist` | Nothing — project shutdown. Same drift as `alpha-cex-bbo` above. Installed copy preserved. | Shutdown (2026-08-17) |
| `com.soothsayer.forward-coverage.plist` | Nothing — project shutdown. Had **no repo source anywhere**; it existed only in `~/Library/LaunchAgents/`. This file is the sole copy. | Shutdown (2026-08-17) |

## Shutdown — 2026-08-17

Scryer and soothsayer were wound down. All 30 loaded jobs were booted
out, both resident daemons (`scryer-proxy`, `scryer-portal-server`)
exited with them, and every `scryer`/`soothsayer` plist was removed
from `~/Library/LaunchAgents/`. Nothing fetches on a timer any more.

The dataset was deliberately **kept** at
`~/Library/Application Support/scryer/dataset` (16G). Most of it is
refetchable from upstream, but the live WebSocket captures are not:
`pyth-lazer` (200ms fixed-rate), `v5-tape`, `jito-bundle-tape`, and
`alpha-cex-bbo` are point-in-time recordings that no backfill can
reproduce. Delete those and the window is gone permanently.

All 24 top-level plists were then moved here too, so `ops/launchd/`
now holds **no** plists at top level. `ops/scripts/scryer deploy`
globs `ops/launchd/com.adamnoonan.scryer.*.plist` and does not
recurse, and it sets `shopt -s nullglob` first — so deploy now syncs
zero plists and exits clean instead of resurrecting the project.

To restart a single job: move its plist back to top-level
`ops/launchd/`, run `ops/scripts/scryer deploy`, or copy it straight
to `~/Library/LaunchAgents/` and `launchctl bootstrap gui/501 <plist>`.

Everything in this directory is now retired-by-shutdown except the six
rows above it in the table, which predate 2026-08-17 and were retired
for the superseded/DRAFT reasons given there.

Note on `com.adamnoonan.scryer.jito-bundle-tape.plist`: this plist
was a DRAFT, never installed in `~/Library/LaunchAgents/` and never
loaded. It referenced a `scry solana jito-bundle-tape watch`
subcommand that was never implemented; the actual CLI is flat
(`scry solana jito-bundle-tape --latest-slots N ...`). The runner
manifest at `ops/sources/jito-bundle-tape.toml` plus the per-manifest
plist `com.adamnoonan.scryer.runner-jito-bundle-tape.plist` are the
shipped path.
