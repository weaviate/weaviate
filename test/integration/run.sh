#!/bin/bash

set -e 

function echo_yellow() {
  yellow='\033[0;33m'
  nc='\033[0m'
  echo -e "${yellow}${*}${nc}"
}

includeslow=false
onlyvectorpkg=false
withoutvectorpkg=false
onlyslowpkg=false
onlydbpkg=false
dbshard=""

for arg in "$@"; do
  if [[ $arg == --include-slow ]]; then
    includeslow=true
    shift
  fi
  if [[ $arg == --only-vector-pkg ]]; then
    onlyvectorpkg=true
    shift
  fi
  if [[ $arg == --without-vector-pkg ]]; then
    withoutvectorpkg=true
    shift
  fi
  if [[ $arg == --only-slow-pkg ]]; then
    onlyslowpkg=true
    shift
  fi
  if [[ $arg == --only-db-pkg=* ]]; then
    onlydbpkg=true
    dbshard=${arg#*=}
    shift
  fi
done

tags=integrationTest
if [[ $includeslow == true ]]; then
  echo_yellow "Found --include-slow flag, running all tests, including the slow ones"
  tags="$tags,integrationTestSlow"
else 
  echo_yellow "Found no --include-slow flag, skipping the slow ones"
fi

pkgs="./adapters/repos/... ./usecases/classification/..."
if [[ $withoutvectorpkg == true ]]; then
  echo_yellow "Running integration tests without the adapters/repos/db, adapters/repos/db/vector and adapters/repos/db/integrationslowtest packages"
  # a plain assignment so that set -e stops the script when the listing fails
  adapters_pkgs=$(go list ./adapters/repos/...)
  pkgs="$(grep -v -e "adapters/repos/db/vector" -e "adapters/repos/db/integrationslowtest" -e "adapters/repos/db$" <<<"$adapters_pkgs") ./usecases/classification/..."
elif [[ $onlyvectorpkg == true ]]; then
  echo_yellow "Running only adapters/repos/db/vector package integration tests"
  pkgs="./adapters/repos/db/vector/..."
elif [[ $onlyslowpkg == true ]]; then
  echo_yellow "Running only adapters/repos/db/integrationslowtest package integration tests"
  pkgs="./adapters/repos/db/integrationslowtest"
elif [[ $onlydbpkg == true ]]; then
  if [[ ! $dbshard =~ ^([1-9])/([1-9])$ ]] || (( BASH_REMATCH[1] > BASH_REMATCH[2] )); then
    echo "invalid shard '$dbshard', want e.g. --only-db-pkg=1/2" >&2
    exit 1
  fi
  echo_yellow "Running only adapters/repos/db package integration tests, shard $dbshard"
  pkgs="./adapters/repos/db"
fi


# Prints the test files of $pkgs that a build with the given flags compiles.
function test_files() {
  go list "$@" -f '{{$dir := slice .ImportPath (len .Module.Path)}}{{range .TestGoFiles}}.{{$dir}}/{{.}}{{"\n"}}{{end}}{{range .XTestGoFiles}}.{{$dir}}/{{.}}{{"\n"}}{{end}}' $pkgs
}

# The unit job already runs the untagged tests of every package with the race
# detector on, so only the tests in files that $tags adds to the build run here.
# plain assignments so that set -e stops the script when a listing fails
untagged_files=$(test_files -race)
tagged_files=$(test_files -race -tags=$tags)
integration_files=$(comm -13 <(sort <<<"$untagged_files") <(sort <<<"$tagged_files"))

if [[ -z $integration_files ]]; then
  echo_yellow "No package has integration tests that run with race detector ON"
else
  echo_yellow "Run the regular integration tests with race detector ON"
  race_pkgs=$(sed 's|/[^/]*$||' <<<"$integration_files" | sort -u)
  race_tests=$(xargs grep -hoE '^func (Test|Fuzz|Example)\w*' <<<"$integration_files" | sed 's/^func //' | LC_ALL=C sort -u)
  if [[ -n $dbshard ]]; then
    race_tests=$(awk -v i="${dbshard%/*}" -v n="${dbshard#*/}" 'NR % n == i % n' <<<"$race_tests")
  fi
  race_tests=$(paste -sd'|' - <<<"$race_tests")
  go test $race_pkgs -count 1 -timeout 3000s -coverpkg=./adapters/repos/... -coverprofile=coverage-integration.txt -race -tags=$tags -run "^($race_tests)\$" "$@"
fi

norace_files=$(test_files -tags=$tags)
norace_pkgs=$(xargs grep -l '^func Test_NoRace' <<<"$norace_files" | sed 's|/[^/]*$||' | sort -u)
if [[ -z $norace_pkgs ]]; then
  echo_yellow "No package has !race integration tests"
else
  echo_yellow "Run the !race integration tests with race detector OFF"
  go test $norace_pkgs -count 1 -coverpkg=./adapters/repos/... -tags=$tags "$@" -run Test_NoRace
fi
if [[ $onlyvectorpkg == false ]] && [[ $onlyslowpkg == false ]] && [[ $onlydbpkg == false ]]; then
  # only the tagged tests: the package's unit tests already run in the unit job
  echo_yellow "Run the apikey integration tests with race detector ON"
  apikey_tests=$(grep -lE '^//go:build .*integrationTest' ./usecases/auth/authentication/apikey/*_test.go | xargs grep -hoE '^func Test\w+' | sed 's/^func //' | paste -sd'|' -)
  go test -count 1 -race -tags=$tags "$@" -run "^($apikey_tests)\$" ./usecases/auth/authentication/apikey
fi
