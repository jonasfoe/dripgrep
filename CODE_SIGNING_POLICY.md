# Code Signing Policy

Free code signing provided by [SignPath.io](https://signpath.io/), certificate by [SignPath Foundation](https://signpath.org/).

## Status

- **Current Status:** Onboarding in progress — official Windows release signing via SignPath Foundation is configured in CI behind repository variables and awaiting SignPath Foundation application approval. Existing releases published prior to approval are unsigned; once active, official `dripgrep.exe` binaries will carry a valid Authenticode signature verifiable with:
  ```powershell
  Get-AuthenticodeSignature dripgrep.exe
  ```

## Scope

This policy covers official Windows `dripgrep.exe` binaries built from the canonical repository (`https://github.com/jonasfoe/dripgrep`) and distributed via:

- **GitHub Releases** (`dripgrep-win32-x64.zip`)
- **PyPI** (`dripgrep-*-win_amd64.whl`)
- **DripGrep VS Code extension** (`dripgrep.dripgrep`, bundling the signed `dripgrep.exe` from official `dripgrep` GitHub Releases)

Third-party binaries, forks, or unofficial local builds are outside the scope of this policy and will not be signed by SignPath Foundation.

## Team Roles (Single-Maintainer Project)

`dripgrep` is maintained as a single-maintainer open-source project. Per SignPath Foundation requirements, all operational roles are listed explicitly below:

| Role | GitHub Handle | Responsibilities |
| --- | --- | --- |
| **Author / Committer** | [@jonasfoe](https://github.com/jonasfoe) | Authors source code, maintains repository configuration, and tags releases. |
| **Reviewer** | [@jonasfoe](https://github.com/jonasfoe) | Reviews all external contributions submitted via pull requests before merging to `main`. |
| **Approver** | [@jonasfoe](https://github.com/jonasfoe) | Inspects tagged release builds and manually approves production `release-signing` requests in SignPath. |

External contributions are accepted exclusively via pull requests and are reviewed before merging. Multi-factor authentication (MFA) is enforced on both the maintainer's GitHub account and SignPath.io account.

## Build and Signing Provenance

- **Official Repository:** `https://github.com/jonasfoe/dripgrep`
- **Build System:** Official release binaries are compiled and packaged exclusively on GitHub-hosted runners via [`.github/workflows/release.yml`](.github/workflows/release.yml). No production binaries are built or signed on local developer machines.
- **Artifact Provenance & Approval:** During a release build, the unsigned `dripgrep.exe` is uploaded as a GitHub Actions workflow artifact (`unsigned-win32-x64`) and submitted directly to SignPath.io (`signpath/github-action-submit-signing-request`) so SignPath verifies its origin against the GitHub Actions run.
  - Tagged releases (`refs/tags/v*`) use the `release-signing` policy and require explicit manual approval by the designated Approver in SignPath before the SignPath Foundation certificate is applied.
  - Manual `workflow_dispatch` test runs (`sign_windows: true`) use only the non-production `test-signing` policy.
- **Key Protection:** Private signing keys are generated and stored exclusively inside Hardware Security Modules (HSMs) managed by SignPath.io. Project maintainers never have access to private signing keys.

## Privacy Policy

`dripgrep` is a local, offline command-line data search tool. It makes no network connections and does not collect, store, or transmit any telemetry, analytics, crash reports, or user data.

## Incident Response & Reporting

If a signed release artifact, release workflow, or maintainer account is suspected of being compromised:

1. Immediately halt publishing and signing activities.
2. Investigate the scope and root cause of the compromise and revoke affected API tokens/credentials.
3. Notify SignPath Foundation security immediately to request certificate revocation if needed.

If you discover a security issue, unexpected signature, or suspected tampering in an official release artifact, please report it via the [GitHub Issue Tracker](https://github.com/jonasfoe/dripgrep/issues).
