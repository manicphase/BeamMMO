# 2026-12-10 — Nextcloud sync cleanup (Windows `C:\BeamMMO` ↔ Ubuntu `~/Documents/BeamMMO`)

Both folders sync to the same Nextcloud path `/windows backup/BeamMMO`
(Windows: its own sync folder, virtual files; Ubuntu: part of the `~/Documents`
sync). Nextcloud also syncs `.git/` and `p2p-engine/target/`, which is where
most conflicts came from.

## State found
- 16 tracked files differed; Windows was newer in every case and contained every
  Linux-side hunk (checked with `git apply --reverse --check` of the Linux
  `git diff HEAD`; the one `node.rs` line flagged was present in reworded form).
- Linux had no files of its own.
- 18 "(conflicted copy …)" files in the Windows tree. The 2026-12-02/03 copies (Cargo.toml/lock,
  control, BeamMMO.nsi, runtime.rs, local-player-spawn-gate.md) were all
  identical to blobs already in git; the 2026-12-09 runtime/web copies are kept
  in `backups/sync-merge-2026-12-10/`.
- `.git/index` / `.git/logs/*` conflicted copies, and ~320 stray rustc
  incremental files (`*.o`, `query-cache.bin`, …) inside `.git/objects/50`,
  `d2`, … on both sides (`git fsck` "bad sha1 file").
- Conflicted `*.o` copies in Linux `p2p-engine/target/debug/incremental`.

## Done
- Windows → Linux: copied the 16 newer files plus firewall.rs, postinst, postrm,
  two 2026-12-10 notes and `backups/sync-merge-2026-12-10/`.
- Cargo.toml, Cargo.lock, linux/control, BeamMMO.nsi converted back to LF (a
  `git checkout` with `core.autocrlf=true` had made them CRLF).
- Deleted the conflicted copies from the working tree; moved .git conflict copies and stray objects out
  of the synced tree:
  - Windows: `%USERPROFILE%\BeamMMO-sync-backup-2026-12-10\`
  - Ubuntu: `~/BeamMMO-sync-backup-2026-12-10/` (also `linux-before.tar` = the
    17 Linux files before they were overwritten)
- Result: manifests of both trees (excluding target/.git) byte-identical;
  `git fsck` clean on both; same `git status`, except that Windows shows a mode-only
  change on `standalone/scripts/install-menu-app.py` (filemode=true, 755 vs 644).

## Recommendation
Exclude `target/` from Nextcloud (it is 11 GB and is rebuilt per machine) and
preferably `.git/` too, syncing commits through a git remote instead. Two
machines sharing one `.git/index` through a file syncer will keep producing
conflicts.
