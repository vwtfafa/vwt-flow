# VWT Flow

VWT Flow is an open-source download manager written in Rust. The project is
starting with a reliable foundation for direct HTTP/HTTPS downloads, with a
separate torrent module planned for a later phase.

> **Project status:** Early development. The desktop shell is available; download functionality is not implemented yet.

## Development

Install Rust 1.95 or newer, then run these commands from the repository root:

```powershell
cargo fmt --all -- --check
cargo clippy --workspace --all-targets -- -D warnings
cargo test --workspace --all-targets
```

Start the desktop shell with:

```powershell
cargo run -p vwt-app
```

The workspace contains the `vwt-core` library crate and the `vwt-app` desktop
shell. See [MVP.md](docs/MVP.md) for the initial scope and [PLAN.md](PLAN.md)
for the project roadmap.

## License

Licensed under the MIT License. See [LICENSE](LICENSE).
