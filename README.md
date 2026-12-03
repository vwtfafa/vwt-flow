# VWT Flow

VWT Flow is an open-source download manager written in Rust. It starts with
direct HTTP/HTTPS downloads, with a separate torrent module planned for a
later phase.

> **Project status:** Early development. The app supports a persistent queue
> of direct HTTP/HTTPS downloads, resumable transfers, pause/resume/cancel,
> retries, progress, speed and ETA reporting, optional SHA-256 verification,
> configurable concurrency and bandwidth limits, named packages, multi-link
> import, and SQLite-backed history. BitTorrent support is planned for a later
> phase.

## Development

Install Rust 1.95 or newer, then run these commands from the repository root:

```powershell
cargo fmt --all -- --check
cargo clippy --workspace --all-targets -- -D warnings
cargo test --workspace --all-targets
```

Start the desktop app with:

```powershell
cargo run -p vwt-app
```

Enter an HTTP or HTTPS URL, optionally provide its SHA-256 checksum, select a
destination file, choose a package, and add it to the queue. You can also
import multiple URLs (one per line) into a package. Transfers resume when the
server supports byte ranges; if it does not, VWT Flow safely starts the
transfer over.
The workspace contains the `vwt-core` download library and the `vwt-app`
desktop UI. See [MVP.md](docs/MVP.md) for scope and [PLAN.md](PLAN.md) for the
roadmap. The planned host-specific resolver boundary is described in
[EXTENSIONS.md](docs/EXTENSIONS.md). See
[TORRENT_ENGINE_EVALUATION.md](docs/TORRENT_ENGINE_EVALUATION.md) for the
Phase 5 engine comparison and [ARCHIVE_FEATURE_EVALUATION.md](docs/ARCHIVE_FEATURE_EVALUATION.md)
for the optional archive assessment.

## License

Licensed under the MIT License. See [LICENSE](LICENSE).
