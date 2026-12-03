# VWT Flow — Project Plan

## Goal

Build an open-source download manager in Rust. Start with reliable direct
HTTP/HTTPS downloads, add link-management features over time, and introduce
BitTorrent as a separate module only after the direct-download core is stable.

## Principles

- Keep the download engine independent from the desktop UI.
- Prefer reliable pause, resume, and recovery over feature breadth.
- Use open standards and dependencies with compatible licenses.
- Do not copy proprietary code or bypass access controls.
- Keep each milestone testable and usable on Windows.

## Phase 0 — Project foundation

- [x] Create the public GitHub repository and Rust workspace.
- [x] Add the MIT license, project README, and tracked lockfile.
- [x] Add formatting, lint, and test checks for Windows and Ubuntu.

## Phase 1 — Define the MVP

- [x] Write down the first-release scope and key user flows.
- [x] Choose the desktop UI approach and document the decision.
- [x] Define supported Windows versions and the initial storage locations.
- [x] Define download states, error reporting, and queue persistence.
- [x] Set project conventions for dependencies, testing, and releases.

## Phase 2 — Direct-download engine

- [x] Add an application entry point and a minimal runnable build.
- [x] Accept and validate HTTP and HTTPS download URLs.
- [x] Download a file to a user-selected destination.
- [x] Report per-download progress, speed, and estimated time remaining.
- [x] Support pause and resume when the server supports HTTP range requests.
- [x] Recover safely when a server does not support resuming.
- [x] Add cancellation, timeouts, and configurable retry behavior.
- [x] Add a queue with configurable concurrency and bandwidth limits.
- [x] Persist queue state so downloads can continue after restarting the app.
- [x] Verify file integrity when a trusted checksum is provided.

## Phase 3 — Desktop experience

- [x] Add a window for entering or pasting download links.
- [x] Show queued, active, paused, completed, and failed downloads.
- [x] Add controls to pause, resume, cancel, retry, and remove downloads.
- [x] Add settings for concurrency and speed limits; choose a destination per download.
- [x] Show useful error details without exposing sensitive information.

## Phase 4 — Link-management features

- [x] Group related downloads into named packages.
- [x] Import multiple links from text or a supported link-list format.
- [x] Add a documented extension point for host-specific integrations.
- [ ] Implement host integrations only where permitted by the service.
- [x] Evaluate archive inspection or extraction as an optional feature.

## Phase 5 — BitTorrent module

- [x] Evaluate maintained Rust libraries, protocol coverage, and licenses.
- [x] Define an adapter boundary that keeps planned torrent support separate from the direct-download core.
- [ ] Implement torrent support in a separate adapter crate.
- [ ] Support opening torrent files and magnet links.
- [ ] Add torrent queueing, pause/resume, and per-torrent priorities.
- [ ] Add file selection, upload/download limits, and seeding controls.
- [ ] Persist torrent state and support rechecking data after restart.
- [ ] Document network behavior, privacy considerations, and lawful use.

## Phase 6 — Quality and releases

- [ ] Add unit and integration tests for interruption and recovery scenarios.
- [ ] Test clean installs and upgrades on supported Windows versions.
- [ ] Review dependencies, licenses, and error handling before each release.
- [ ] Document installation, configuration, troubleshooting, and contribution.
- [ ] Produce versioned Windows release packages and publish release notes.
