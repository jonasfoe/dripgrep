# Contributing to dripgrep

Thanks for your interest in contributing to `dripgrep`.

## AI-Assisted Contributions

`dripgrep` is built using an **AI-native workflow**. AI-assisted pull requests and issues are explicitly welcome.

The engineering bar is the same regardless of how a change was authored:

- **Keep changes focused:** One logical improvement or fix per PR.
- **Verify against real data:** Make sure formatting, linting, and tests pass locally before opening a PR.
- **Own what you submit:** Be ready to explain what changed, why it works, and what was tested — drive-by unreviewed slop will be closed.

If you prefer software developed strictly without AI assistance, this probably isn't the project for you — no hard feelings.

## Local Development

**Prerequisites:** Rust toolchain (`cargo`, `rustc`)

```bash
cargo test
cargo test --no-default-features
cargo run -- --help
```

## Pull Request Checklist

1. Ensure `cargo test` passes with no new warnings (`cargo clippy` if installed).
2. Add unit or integration tests for new flags, matchers, or format adapters.
3. Keep CLI ergonomics and `--json` NDJSON output backwards-compatible.
4. Add a brief user-facing bullet under `## [Unreleased]` in `CHANGELOG.md` for features or bug fixes (skip for CI/docs/test-only changes); PRs are typically squash-merged.
