//                           _       _
// __      _____  __ ___   ___  __ _| |_ ___
// \ \ /\ / / _ \/ _` \ \ / / |/ _` | __/ _ \
//  \ V  V /  __/ (_| |\ V /| | (_| | ||  __/
//   \_/\_/ \___|\__,_| \_/ |_|\__,_|\__\___|
//
//  Copyright © 2016 - 2026 Weaviate B.V. All rights reserved.
//
//  CONTACT: hello@weaviate.io
//

// Package serverlog finds Go panics and data races in the log of a Weaviate node.
package serverlog

import (
	"bufio"
	"errors"
	"fmt"
	"io"
	"regexp"
	"slices"
	"strings"
)

var (
	ErrPanic    = errors.New("weaviate node panicked")
	ErrDataRace = errors.New("data race in weaviate node")
)

// knownRaces lists the data races that Check ignores. An entry is a function as
// the race report prints it, without the trailing (). It covers every race with
// that function in race.funcs. Remove an entry once its race is fixed.
var knownRaces = []string{
	// https://github.com/weaviate/etienne-claude-issues/issues/139
	"github.com/tailor-platform/graphql.(*Enum).getNameLookup",
}

// maxReportLines caps a panic trace or race report in the error. Nothing marks
// the end of a trace, and a restarted node logs its next run right after it.
const maxReportLines = 200

// panicLine matches the first line of a panic or fatal error. The race detector
// writes some lines in two parts, and a panic can start between the two. A
// recovered panic does not match, since it is logged inside a log entry.
var panicLine = regexp.MustCompile(`^(WARNING: DATA RACE|[A-Za-z ]+ at 0x[0-9a-f]+ by )?(panic|fatal error): `)

// Check returns ErrPanic with the first runtime panic or fatal error in log, and
// ErrDataRace with each data race that is not in knownRaces.
func Check(log io.Reader) error {
	var (
		panicTrace []string
		races      []*race
		current    *race // current is nil outside a race report
		readErr    error
	)
	r := bufio.NewReader(log)
	for readErr == nil {
		var line string
		line, readErr = r.ReadString('\n')

		if len(panicTrace) > 0 || panicLine.MatchString(line) {
			panicTrace = appendCapped(panicTrace, line)
		}

		switch {
		case strings.HasPrefix(line, "WARNING: DATA RACE"):
			current = &race{}
			races = append(races, current)
		case strings.HasPrefix(line, "=================="):
			current = nil
		}
		if current != nil {
			current.add(line)
		}
	}

	var errs []error
	if len(panicTrace) > 0 {
		errs = append(errs, fmt.Errorf("%w:\n%s", ErrPanic, strings.Join(panicTrace, "")))
	}
	reported := map[string]bool{}
	for _, race := range races {
		name := race.name()
		if race.known() || reported[name] {
			continue
		}
		reported[name] = true
		errs = append(errs, fmt.Errorf("%w: %s\nIf this change did not cause it, file an issue and add the race to knownRaces in test/docker/serverlog.\n%s",
			ErrDataRace, name, strings.Join(race.report, "")))
	}
	if !errors.Is(readErr, io.EOF) {
		errs = append(errs, fmt.Errorf("cannot read log: %w", readErr))
	}
	return errors.Join(errs...)
}

// race is one report of the race detector.
type race struct {
	report []string
	// funcs holds the function that made each access. The report leaves it out for
	// an atomic access and for a map read v := m[k], so there it is the caller.
	funcs []string
	// inAccess is true from an access's first line until its function is found.
	inAccess bool
}

var accessLine = regexp.MustCompile(`^(Read|Write|Previous read|Previous write) at 0x`)

func (r *race) add(line string) {
	r.report = appendCapped(r.report, line)

	if accessLine.MatchString(line) {
		r.inAccess = true
		return
	}
	// The stack that follows started the goroutine and made no access.
	if strings.HasPrefix(line, "Goroutine ") {
		r.inAccess = false
		return
	}
	// A function is indented by two spaces, its file by six.
	fn, indented := strings.CutPrefix(line, "  ")
	if !r.inAccess || !indented || strings.HasPrefix(fn, " ") {
		return
	}
	// A map access has a runtime function such as mapaccess on top. An atomic one
	// has a sync/atomic function, with ?? above it on arm64.
	if strings.HasPrefix(fn, "runtime.") || strings.HasPrefix(fn, "sync/atomic.") || strings.HasPrefix(fn, "??") {
		return
	}
	r.funcs = append(r.funcs, strings.TrimSuffix(strings.TrimSpace(fn), "()"))
	r.inAccess = false
}

func (r *race) known() bool {
	return slices.ContainsFunc(r.funcs, func(fn string) bool { return slices.Contains(knownRaces, fn) })
}

// name is the same whichever of the two accesses came first.
func (r *race) name() string {
	return strings.Join(slices.Sorted(slices.Values(r.funcs)), " and ")
}

func appendCapped(lines []string, line string) []string {
	if len(lines) == maxReportLines {
		return lines
	}
	return append(lines, line)
}
