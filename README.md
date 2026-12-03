# VWT Flow

VWT Flow is an open-source download manager written in Rust. The project is
starting with a reliable foundation for direct HTTP/HTTPS downloads, with a
separate torrent module planned for a later phase.

> **Project status:** Initial scaffold. Download functionality is not implemented yet.

## Development

Install Rust, then run these commands from the repository root:

```powershell
cargo fmt --all -- --check
cargo clippy --workspace --all-targets -- -D warnings
cargo test --workspace --all-targets
```

The initial workspace contains the `vwt-core` library crate. Application and
download-engine functionality will be added in follow-up changes.

## License

Licensed under the MIT License. See [LICENSE](LICENSE).
