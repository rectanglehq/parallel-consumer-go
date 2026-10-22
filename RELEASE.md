# Releasing

To publish a release:

1. Make sure the changes are merged to `main` and CI passes.
2. Update `CHANGELOG.md`: move the release notes out of `Unreleased` under a
   new version heading, then add a fresh `Unreleased` section.
3. Commit and push the changelog update.
4. From that commit, create and push an annotated tag. For example:

   ```sh
   git switch main
   git pull --ff-only
   git tag -a v0.1.0 -m "Release v0.1.0"
   git push origin v0.1.0
   ```

5. Check CircleCI for the tag. Once it passes, users can get the release with
   `go get github.com/rectanglehq/parallel-consumer-go@v0.1.0`.

## Choosing a version

Use tags in the form `vMAJOR.MINOR.PATCH`:

- Use `v0.x.y` while the API is still changing. For breaking changes before
  `v1.0.0`, increase the minor number.
- After `v1.0.0`, increase the major number for breaking changes, the minor
  number for new features, and the patch number for fixes.
- Before releasing `v2.0.0`, change the module path in `go.mod` to end in
  `/v2`, as required by Go.

Only tag commits already on `main`. CircleCI runs the tagged code, but has no
release credentials and does not publish or deploy anything.
