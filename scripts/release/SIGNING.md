# Repository release signing

The public certificate in `publisher.asc` is safe to commit and is registered on
`scylladb-publisher`. Keep it available to consumers; it does not belong in secrets.

* Certification fingerprint: `8B1F57F5CC1C8885123269BD51F8F5D28756A0C5`
* Signing fingerprint: `1DEE56548AA691E39E717034650D11682F0D8040`
* Identity: `ScyllaDB Publisher (scylladb/spark-scylladb-connector) <publish.code@scylladb.com>`
* Expiration: `2028-10-19T15:46:58+00:00`

Repository Actions secrets `PGP_SECRET` (ASCII-armored protected signing-subkey
export) and `PGP_PASSPHRASE` (single-line passphrase) supply release signing.
Never upload the full primary private-key backup to CI. Packages, release commits,
and annotated release tags use the same signing subkey, selected by its complete
fingerprint with `!`. The primary key certifies the signing subkey and remains offline.

`signing.py configure` checks that the imported private key is the protected signing
subkey without usable primary private material. It performs a fresh-agent signing
preflight and verifies the exact signing and certification fingerprints against a
separate public-only keyring. Anonymous pipes supply the key import and passphrase; neither credential is
written to a temporary file or included in command-line arguments. Each signing
step receives its secret explicitly; setup does not write it into `GITHUB_ENV`. Git configuration is job-specific
and inherited by release commands. Always run `signing.py cleanup` after a CI job.

## Release through a pull request

Releases are published from a merged, version-only pull request. Nothing is pushed
to `scylla-4.x`: the signed release commit is published through its tag.

1. From a clean checkout of current `scylla-4.x`, generate the version change and push
   it to a `release/VERSION` branch of this repository (not a fork):

   ```sh
   git switch -c release/4.1.5 origin/scylla-4.x
   python3 scripts/release/release_pr.py prepare --version 4.1.5
   git commit -am 'Release 4.1.5'
   git push origin release/4.1.5
   ```

2. Open the pull request against `scylla-4.x`. Keep exactly one commit. **Release PR**
   (`release-pr.yml`) recomputes the change from the base revision and rejects any other
   difference, checks release blockers, runs the unit and release helper tests, and
   builds the published artifacts unsigned. It has no release credentials. Also check
   the [release notes](../../doc/release-notes.md#before-publishing-new-notes).
3. After approval and a successful **Release PR validation** job, use **Squash and
   merge**. The organization requires signed commits, which GitHub's rebase merge does
   not create. If `scylla-4.x` advanced, update the branch and let validation run again
   first.
4. The merge starts **Release** (`release.yml`). Its `handoff` job checks the PR, the
   exact merged source and the successful validation of that PR head. The `release` job
   uses the `release` environment and repeats those checks before importing keys.
5. `make release-prepare` creates the signed release commit and tag from the parent of
   the merged commit. Publication stops unless the tagged source equals the merged PR
   exactly. After Central accepts the release, only the tag is pushed and the GitHub
   release is created. `scylla-4.x` may advance meanwhile without affecting the release.
6. Reopen development with an ordinary reviewed PR. Another release cannot be prepared
   until it merges:

   ```sh
   python3 scripts/release/release_pr.py prepare-next --version 4.1.6-SNAPSHOT
   ```

If a merged release never started publishing, dispatch **Release** from `scylla-4.x`
with its PR number. The same checks apply. Do not use this after a partial publication.
First check Central for the version and GitHub for the tag:

* If Central has the version but the tag was not pushed, do not publish it again. Create
  the signed tag for the source of the merged PR with the isolated invocation below,
  starting from the parent of the merged commit, and push only that tag.
* If only the GitHub release is missing, run
  `gh release create vX.Y.Z --title vX.Y.Z --generate-notes --verify-tag`.

**Release dry run** (`release-dry-run.yml`) signs and stages an unpublished deployment
from `scylla-4.x` or the predecessor of a historical `target-tag`. It has read-only
repository permissions and cannot push or publish.

## Signing policy

Before importing credentials, `signing.py check-target` loads the selected build
with SBT and validates the effective signing settings in every project. It checks
the signing fingerprint, GPG selection, disabled passphrase fallback, wrapper
environment lookup and that artifact signing is enabled. Inactive settings and
project overrides that violate this policy fail the check. Java and the target's
SBT dependencies must be available. The check has a ten-minute deadline and does
not publish or import signing keys.

For maintainer-driven release preparation, use an isolated invocation:

```sh
python3 scripts/release/signing.py check-target &&
RELEASE_GPG_PRIVATE_KEY_FILE=/private/path/signing-private.asc \
RELEASE_GPG_PASSPHRASE_FILE=/private/path/passphrase.txt \
python3 scripts/release/signing.py exec sh -c '
  make release-prepare &&
  python3 scripts/release/signing.py verify-release vX.Y.Z
'
```

Replace `vX.Y.Z` with the release tag. Run the policy check before importing
credentials. The isolated invocation creates both release commits and the annotated
release tag, then verifies all three against the public certificate while the
release baseline and verification keyring are available. It removes its temporary
signing files after verification. Do not change or replace existing release tags.
A failed verification blocks publication.

Consumers should obtain this public certificate from this repository at a reviewed
commit, check the certification fingerprint above through a trusted channel, and
verify release signatures. The Ubuntu keyserver can also serve the certificate:

```sh
gpg --keyserver hkps://keyserver.ubuntu.com --recv-keys 8B1F57F5CC1C8885123269BD51F8F5D28756A0C5
gpg --fingerprint 8B1F57F5CC1C8885123269BD51F8F5D28756A0C5
gpg --status-fd 1 --verify ARTIFACT.asc ARTIFACT
```

Require one `GOODSIG` and one `VALIDSIG` record with the signing fingerprint above
and the expected primary fingerprint; reject `EXPKEYSIG`, `REVKEYSIG`, `EXPSIG`,
`BADSIG` and `ERRSIG` records. `git verify-tag --raw TAG` and `git verify-commit --raw COMMIT`
provide the equivalent check for Git objects. Keyserver presence alone establishes
neither trust nor the expected repository identity.

Rotate by preparing a new independent certificate, validating its protected subkey,
registering its public certificate on the publisher account, publishing the public
certificate, reviewing fingerprint/public-certificate updates together, and updating
the secret pair in a coordinated release pause. Keep old public certificates available
for historical releases. Never revoke the previous key merely to rotate it. If a key
is compromised, stop releases and use the offline revocation certificate; fix the
exposure before resuming. Do not rerun publication after a partial release without
following the repository's recovery instructions.

## Spark publishing

`PGP_SECRET` is ASCII armor imported by `signing.py` through an anonymous pipe; the workflow
uses `publishSigned`, not `ci-release`'s base64 import. `pgpSelectPassphrase` is
explicitly `None`, preventing the sbt-pgp environment fallback from passing a
passphrase on argv. Its GPG command uses the wrapper and a separate passphrase pipe instead.
Historical targets without this configuration are rejected before key import.
