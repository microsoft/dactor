# Releasing dactor

This document describes the branch and tag workflow for publishing new versions of dactor to crates.io.

## Prerequisites

- You are on the `main` branch with all changes merged.
- All CI checks pass.
- Version numbers in all `Cargo.toml` files are updated and consistent.

## Next coordinated release: 0.4.0

0.4.0 is the existing unpublished workspace version, following published 0.3.3.
Retain this minor bump for the breaking API, dependency and admission changes.
See [release and upgrade notes](releases/0.4.0.md). Release PRs prepare metadata
and documentation; merge and validate them before tagging or publishing.

## Release Workflow

### 1. Create a release branch

```bash
git checkout main
git pull origin main
git checkout -b release/vX.Y.Z
git push origin release/vX.Y.Z
```

### 2. Tag the release

```bash
git tag -a vX.Y.Z -m "Release vX.Y.Z - <brief description>"
git push origin vX.Y.Z
```

### 3. Publish to crates.io

Publish in dependency order (core first, then adapters):

```bash
cargo publish -p dactor
cargo publish -p dactor-test-harness
cargo publish -p dactor-ractor
cargo publish -p dactor-kameo
cargo publish -p dactor-coerce
cargo publish -p dactor-mock
cargo publish -p dactor-discover-k8s
cargo publish -p dactor-discover-aws
cargo publish -p dactor-discover-azure
```

Wait for each crate to be indexed before publishing the next one (crates.io may take a few seconds).

### 4. Create a GitHub release (optional)

```bash
gh release create vX.Y.Z --title "vX.Y.Z" --notes "Release notes here"
```

## Version Bumping

When starting work on the next version:

1. Bump `[workspace.package].version` and internal dependency requirements in
   the root `Cargo.toml`; members inherit these versions.
2. Update inter-crate dependency versions to match.
3. Commit: `chore: bump version to X.Y.Z`.

## Existing Releases

| Version | Branch | Tag | Date |
|---------|--------|-----|------|
| 0.2.0 | `release/v0.2.0` | `v0.2.0` | 2025 |
