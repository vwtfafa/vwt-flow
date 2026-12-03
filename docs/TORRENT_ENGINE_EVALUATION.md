# BitTorrent Engine Evaluation

Evaluated on 2026-12-03 for the Phase 5 decision. `librqbit` 9.1.0 is now
pinned in the experimental `vwt-torrent` adapter for an initial integration
spike; this is not yet a release-engine commitment.

## Candidates

| Candidate | Maintenance and distribution | License and protocol coverage | Integration notes |
| --- | --- | --- | --- |
| [`librqbit`](https://crates.io/crates/librqbit) | Published on crates.io; version 9.1.0 was released on 2026-10-29. Its repository had recent activity and over 2,000 stars at evaluation time. | The crate and repository manifest declare Apache-2.0. The documented API supports `.torrent`/URL/magnet inputs, DHT, pause/resume, per-file selection, rate limits, and fast resume. The reviewed documentation lists BitTorrent v1 BEPs and `TorrentMetaV1`; v2/hybrid support was not verified. | A library API (`Session`) is available and the crate is used by the upstream desktop client. It brings its own Tokio session and peer-listening behavior, so it should run behind an isolated torrent adapter rather than inside the direct-download queue. |
| [`fbt-lib`](https://github.com/featherbitplatform/fbt-lib) | Active-looking, multi-crate repository, but it explicitly says it is not published to crates.io and that its API will change. | Apache-2.0. Its README describes v1, v2, hybrid torrents, magnets, DHT, uTP, persistence, file selection, limits, and resume data. | The workspace manifest requires Rust 1.99, above VWT Flow's current Rust 1.95 MSRV. It is a useful candidate to monitor for a stable release, but adopting it now would mean pinning an unpublished Git dependency or raising the project's MSRV. |

## Recommendation

The first prototype uses `librqbit` because it is published, has an explicit
Apache-2.0 license, and exposes the session, magnet, control, file-selection,
and rate-limit APIs needed for an initial torrent queue. Keep it behind the
isolated adapter until the runtime and Windows CI checks pass. Revisit
`fbt-lib` if v2/hybrid support becomes a release requirement and it publishes
a stable crate compatible with the project's MSRV.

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

## Initial adapter status

The prototype pins `librqbit` 9.1.0 with default features disabled and its
`rust-tls` feature enabled. It does not enable the optional HTTP API or the
`disable-upload` feature. The VWT adapter currently supports local torrent
files and v1 BTIH magnets, per-torrent pause/resume/removal/file selection,
snapshots, and session-wide rate limits. It disables the peer listener, local
service discovery, DHT persistence, and torrent-session persistence. DHT and
tracker use are enabled by default, and active torrents may upload to connected
peers. The adapter is not yet connected to the desktop UI and does not provide
a persistent VWT queue, startup recovery, or per-torrent priorities.

A manifest-license scan of the 295 active normal dependencies across target
platforms found mostly MIT, Apache-2.0, BSD, ISC, Zlib, Unlicense, and BSL-1.0
(Boost Software License) choices. It also includes `option-ext` under MPL-2.0
and `webpki-root-certs` under CDLA-Permissive-2.0. `r-efi` declares an
LGPL-2.1-or-later alternative alongside MIT and Apache-2.0 choices. The scan
records SPDX expressions, not a review of every upstream copyright notice;
retain notices and review these license terms before release.

The adapter still needs compilation, focused tests, Windows CI, and a review of
runtime/shutdown behavior before release adoption. Local builds and tests have
not been run.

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
