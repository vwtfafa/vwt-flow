# VWT Flow MVP

## First release

The first usable release targets direct HTTP and HTTPS downloads on Windows
10 and later. It is a desktop application with a Rust download engine that
can also be tested independently of the user interface.

The MVP is intentionally limited to individual files, named download packages,
and a local queue. Torrent support, host-specific integrations, browser
integration, and archive extraction are out of scope.

## User flows

1. Create a named package, then add a single HTTP(S) URL or import multiple
   URLs (one per line) into that package.
2. Select a destination file for a single URL or a destination folder for an
   import; colliding filenames receive a numbered suffix.
3. Optionally provide a trusted SHA-256 checksum for a single URL.
4. See package-grouped queue status and transfer progress.
5. Pause, resume, or cancel an active download.
6. Close and reopen the app without losing packages, queued items, or completed
   items.
7. Retry a failed download and see a useful explanation if it fails again.
8. Configure concurrent downloads, automatic retries, and an optional global
   bandwidth limit.

For multiline imports, blank lines and lines beginning with `#` are ignored.
Every other line must be a valid HTTP(S) URL; invalid lines are reported while
valid links are still added.

## Download states

- `Queued`: accepted and waiting for an available worker.
- `Downloading`: transferring bytes to a temporary file.
- `Paused`: stopped by the user and eligible to resume.
- `Completed`: finished and moved to its final destination.
- `Failed`: stopped after an error; the reason is retained for the user.
- `Cancelled`: explicitly stopped by the user.

Downloads resume from their previous offset when the server supports byte
ranges. If the server ignores a range request or returns an invalid range,
restart the partial transfer instead of appending to invalid data.

## Storage and error handling

- Download destination: selected by the user for each queued file.
- Queue and settings: a versioned SQLite database in the per-user application
  data directory.
- Packages and their download membership: persisted in the same SQLite queue.
- Partial files: stored beside their final destination; existing destination
  files are never overwritten.
- SHA-256: optional; a provided checksum must match before the file is finalized.
- Bandwidth limit: global across active downloads; zero means unlimited.
- Never report a download as complete until the response and destination file
  have been finalized successfully.
- Show actionable network and filesystem errors; do not silently discard failed
  queue updates or expose credentials in error messages.

## Initial engineering conventions

- Keep UI code in `vwt-app` and download/domain behavior in `vwt-core`.
- Keep dependencies in the crate that uses them and commit `Cargo.lock`.
- Add focused tests for new behavior, especially resume and restart recovery.
- Require formatting, Clippy with warnings denied, and workspace tests in CI.
- Start with Windows 10 and later as the supported desktop target; Linux CI is
  a portability check, not a first-release support promise.
