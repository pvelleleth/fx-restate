# Experimental releases

The CI workflow builds and tests the package against local Docker, without model credentials. It also exercises a 100 MiB history and runs a real scripted turn using a clean installation of the exact tarball it uploads. The optional live Codex smoke is skipped by default. Only run `FX_RESTATE_LIVE_CODEX=1 node --test tests/smoke/codex.test.mjs` after building if you intend to use your local Codex login and make real provider calls. Performance measurements are separate: run them on an idle host and compare like hardware and storage.

Publishing is deliberately manual. A maintainer must configure these outside the repository **before enabling the workflow**:

1. Protect release tags and the release branch. Create the GitHub environment `npm-release`, require reviewer approval, prevent self-review, and restrict allowed deployment tags. A YAML environment name by itself does **not** require approval.
2. Configure an npm trusted publisher for the package, matching the repository, workflow filename `publish.yml`, and environment `npm-release`. Confirm npm scope ownership and trusted publishing eligibility (including first-release setup). Do not put a publish token in CI.
3. Review the exact package version and recorded checks. From the corresponding protected `v<package.json version>` experimental tag, manually dispatch **Publish verified experimental package**. It reruns CI and waits for environment approval. Only the final job gets an OIDC token and it publishes the tested tarball under the `experimental` dist-tag, not `latest`.

These files do not create a repository, environment, trusted publisher, version tag, or npm release. Stable releases require a separate maintainer decision.
