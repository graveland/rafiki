---
name: releasing
description: Use when releasing rafiki, the Rafiki app (rafiki-client) or the push relay (rafiki-relay), when updating the public demo server, or when submitting an app version to TestFlight or the App Store.
---

# Releasing rafiki, the app and the public services

Each tag needs the operator's OK. The order is rafiki, demo server, app: the app pins the SDK of a
rafiki tag, and its reviewers sign in to the demo server.

## rafiki

1. `make check check-web check-sdk-rust check-sdk-swift`.
2. Set the version in `sdk/swift/README.md` and commit.
3. `git tag vX`, then `make proto-baseline` and commit what it changed.
4. `git push local vX main`. GitHub mirrors `local` and deletes tags that `local` lacks, so never push
   a tag to `gh` alone. The push of `main` redeploys the cluster daemon.
5. The `release` workflow builds and signs. Done when `gh release view vX -R graveland/rafiki` lists
   `checksums.txt.sig` and the `rafiki-demo_*` archives.

## Demo server

`pymodule_run rafiki_vps update-demo vX` (repo `local`, on greyshift). It installs the signed release,
plays every scene, and goes back to the old version when one fails. Do this before each app version
that uses rafiki X: the app refuses a server below its minimum API level. `rafiki_vps check` must
pass right before a version is submitted to Apple.

A tool whose arguments changed breaks a scene: fix `pkg/demo/scene.go`, which `TestDemoServer` plays.

## The app (`~/home/rafiki-client`)

1. For a new rafiki version, set it in `README.md`, `docs/development.md` and `RafikiKit/Package.swift`
   and resolve both `Package.resolved` files (`docs/development.md`, "Versions"), without
   `RAFIKI_SDK_PATH` in the environment.
2. Add the section of the next tag to `CHANGELOG.md`. The tag is `v<major.minor of rafiki>-<build>`,
   as in `v0.10-140`, and the build is `git rev-list --count HEAD` plus one for the commit to make. Stage named paths, write the message to
   `build/msg`.
3. `build/ship.sh build/msg` runs the gate, commits, tags, uploads to TestFlight and installs on
   this Mac. Its log ends with `ship done 0`. Do not edit the tree while it runs.
4. The public Mac app comes from the tag's workflow. Done when `gh release view <tag> -R
   graveland/rafiki-client` lists the zip and `appcast.xml`.

Every new version needs another review for external TestFlight. A new build of the same version often
passes without a full one, so a rafiki patch release costs no review and a new minor does.

## Push relay (`~/home/rafiki-relay`)

`make check`, then `git tag vA.B.C && git push origin main vA.B.C`. The machine installs the signed
release within five minutes and goes back when it does not answer. The workflow's `deployed` job
fails when the public relay does not report the tag. A tag cannot be moved: fix forward with the next.
A release that failed is not tried again by itself; `rafiki_vps update-relay vA.B.C` forces it.

## The machine

Terraform and installers: `~/graveland/terraform/rafiki-vps`. `demo/install.sh` and
`relay/install.sh` are for changes to units, Caddy or settings; releases do not need them.
