# Release

Only the owner starts a release. An agent does not push, tag, or publish.

## Gate

Run these checks on the exact commit that you release:

1. `npm run lint`, `npm run format:check`, `npm run lint:md`, `npm run check:docs`, and `npm run validate`.
2. `npm run test:local` (both nats versions and the full editor tier).
3. `npm audit --omit=dev`.
4. Run `npm pack`. Install that tarball in a clean Node-RED. Deploy the flows in `examples/`.
5. `node scripts/profile.js` (see [PROFILE.md](PROFILE.md)).

## Version and tag

1. Change `version` in `package.json`. Add the entry to `CHANGELOG.md`.
2. Merge to `main`.
3. Create a GitHub Release with the tag `v<version>`. The workflow `.github/workflows/release.yml` stops if the tag and `package.json` differ.

Publish only from that workflow, over OIDC trusted publishing with provenance. The job `pack` checks that the tagged commit is on `main`, runs the tests again and packs one tarball. The job `publish` waits for approval of the GitHub environment `release`, then publishes exactly that tarball and attaches it to the GitHub Release. It has no checkout. Do not publish from a laptop or an agent session. Do not put an `NPM_TOKEN` in GitHub.

The npm name is `@pauldeng/node-red-contrib-nats-suite`. The name without the scope belongs to another package.

## Trusted publisher

| Field             | Value                         |
| ----------------- | ----------------------------- |
| Organization/user | `pauldeng`                    |
| Repository        | `node-red-contrib-nats-suite` |
| Workflow filename | `release.yml`                 |
| Environment       | `release`                     |

If you rename `release.yml`, change this row on npmjs.com in the same change. In the GitHub repository settings, give the environment `release` a required reviewer.

## After the publish

Run `npm view @pauldeng/node-red-contrib-nats-suite@<version> dist`. A publish from the workflow has an `attestations` field. Install the published version in a clean Node-RED and deploy an example. The registry is the proof, not the workflow log.

## Rollback

Do not unpublish and do not move a tag. Run `npm deprecate @pauldeng/node-red-contrib-nats-suite@<version> "<reason>"` and publish a fixed version.
