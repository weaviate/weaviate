# Acceptance test images

Testcontainer-based tests (`test/docker`), and the servers that `test/run.sh` starts with docker compose,
run the Weaviate image named in `TEST_WEAVIATE_IMAGE`. When it is unset, `test/run.sh` builds the image
once. Tests started with plain `go test` build it from the repository's `Dockerfile` once per package,
without the race detector. The build counts towards the test's own timeout. Testcontainers deletes the
image after the run.

## Running tests locally

To run the server with the race detector, or to run the tests that need `weaviate/test-server` (see below),
build the image first, then point the tests at it:

```bash
TEST_WEAVIATE_IMAGE=weaviate/test-server docker compose -f docker-compose-test.yml build weaviate
TEST_WEAVIATE_IMAGE=weaviate/test-server go test -count 1 -race -timeout 20m ./test/acceptance/reindex_multinode/...
```

Add `--build-arg EXTRA_BUILD_ARGS="-race -gcflags=all=-dwarf=false"` to the build to match CI, which runs
the server with the race detector. `-dwarf=false` only shortens the build.

Rebuild the image after every code change. Nothing checks that the image matches the working tree, so
a stale image runs the tests against old code.

Use the `weaviate/test-server` tag, not a custom one. Some recovery and replication tests call
`t.Setenv("TEST_WEAVIATE_IMAGE", "weaviate/test-server")` and ignore any other value, so they only
pick up your changes when that tag is fresh.

## Adding a CI job to `test/run.sh`

A new `run_acceptance_*` function must call `build_weaviate_test_image` before running its tests.
The helper builds `weaviate/test-server` with the race detector and exports `TEST_WEAVIATE_IMAGE`,
and returns early when the variable is already set, so jobs that run several groups build once:

```bash
function run_acceptance_my_new_tests() {
  build_weaviate_test_image
  run_aof_group "my-tests" test/acceptance/my_tests
}
```

In CI, the `Build-Test-Image` job of `.github/workflows/pull_requests.yaml` builds that image once per
run. A job that runs the function must wait for it and load the image, which sets `TEST_WEAVIATE_IMAGE`:

```yaml
    needs: Build-Test-Image
    steps:
      # after checkout
      - name: Load test image
        uses: ./.github/actions/load-test-image
```

Without these lines the job still passes, but spends two to three minutes building its own image.
