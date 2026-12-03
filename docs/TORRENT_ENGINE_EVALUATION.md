# BitTorrent Engine Evaluation

Evaluated on 2026-12-03 for the Phase 5 decision. No torrent dependency has
been added.

## Candidates

| Candidate | Maintenance and distribution | License and protocol coverage | Integration notes |
| --- | --- | --- | --- |
| [`librqbit`](https://crates.io/crates/librqbit) | Published on crates.io; version 9.1.0 was released on 2026-10-29. Its repository had recent activity and over 2,000 stars at evaluation time. | The crate and repository manifest declare Apache-2.0. The documented API supports `.torrent`/URL/magnet inputs, DHT, pause/resume, per-file selection, rate limits, and fast resume. The reviewed documentation lists BitTorrent v1 BEPs and `TorrentMetaV1`; v2/hybrid support was not verified. | A library API (`Session`) is available and the crate is used by the upstream desktop client. It brings its own Tokio session and peer-listening behavior, so it should run behind an isolated torrent adapter rather than inside the direct-download queue. |
| [`fbt-lib`](https://github.com/featherbitplatform/fbt-lib) | Active-looking, multi-crate repository, but it explicitly says it is not published to crates.io and that its API will change. | Apache-2.0. Its README describes v1, v2, hybrid torrents, magnets, DHT, uTP, persistence, file selection, limits, and resume data. | The workspace manifest requires Rust 1.99, above VWT Flow's current Rust 1.95 MSRV. It is a useful candidate to monitor for a stable release, but adopting it now would mean pinning an unpublished Git dependency or raising the project's MSRV. |

## Recommendation

Use `librqbit` as the first integration-spike candidate because it is published,
has an explicit Apache-2.0 license, and exposes the session, magnet, control,
file-selection, and rate-limit APIs needed for an initial torrent queue.
Before selecting it permanently, verify the exact v1/v2 requirements, its
transitive license set, and runtime compatibility in an isolated CI spike.
Revisit `fbt-lib` if v2/hybrid support becomes a release requirement and it
publishes a stable crate compatible with the project's MSRV.

Do not enable optional HTTP APIs, UPnP, mDNS, or automatic port mapping merely
by embedding a library. Torrent networking should be a separate, user-visible
feature with documented listening, DHT, upload, privacy, and shutdown behavior.

## Proposed integration boundary

- Add a `vwt-torrent` workspace crate that alone depends on `librqbit`.
- Keep `vwt-core` HTTP(S)-only. The desktop app sends commands to the torrent
  adapter and consumes VWT-owned snapshots; it must not expose `librqbit` types
  or hold its session directly.
- Keep torrent session persistence and data separate from the direct-download
  SQLite queue. Persist VWT queue metadata independently from the engine's
  fast-resume/session files.
- Start the torrent session only after an explicit user action. Configure
  UPnP forwarding off and local service discovery off; make DHT and tracker
  behavior visible in the torrent settings because they disclose network
  activity to peers and trackers.
- Treat upload and seeding behavior as a release-blocking decision: the
  library documents fast resume and requires overwrite permission to resume or
  seed existing data. Verify that VWT can honor a user's seeding choice across
  completion and restart before enabling automatic resume.
- Use the library's per-torrent pause/resume and file-selection APIs behind
  adapter commands. Keep queue ordering and priorities in VWT-owned state
  rather than coupling the direct-download scheduler to torrent internals.
- Do not claim BitTorrent v2 or hybrid support until protocol tests confirm it;
  the reviewed public API documentation confirms v1, not v2.

The first implementation spike should verify Windows CI, the complete
transitive license set, runtime/shutdown behavior, and whether upload can be
disabled reliably. Until those checks pass, this remains an architecture
decision, not a dependency or feature commitment.

## Sources

- [librqbit 9.1.0 on crates.io](https://crates.io/crates/librqbit)
- [librqbit 9.1.0 API documentation](https://docs.rs/librqbit/9.1.0/librqbit/)
- [librqbit session options](https://docs.rs/librqbit/9.1.0/librqbit/struct.SessionOptions.html)
- [librqbit torrent options](https://docs.rs/librqbit/9.1.0/librqbit/struct.AddTorrentOptions.html)
- [librqbit session API](https://docs.rs/librqbit/9.1.0/librqbit/struct.Session.html)
- [librqbit supported BEPs and features](https://github.com/ikatson/rqbit#features-not-exhaustive)
- [librqbit license](https://github.com/ikatson/rqbit/blob/main/LICENSE)
- [fbt-lib repository and README](https://github.com/featherbitplatform/fbt-lib)
- [fbt-lib workspace manifest](https://github.com/featherbitplatform/fbt-lib/blob/main/Cargo.toml)
