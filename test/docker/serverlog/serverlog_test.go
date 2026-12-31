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

package serverlog

import (
	"errors"
	"io"
	"strings"
	"testing"
	"testing/iotest"

	"github.com/stretchr/testify/require"
)

// report returns a race report as the race detector prints it. Each stack lists
// functions from the innermost one outwards.
func report(first, second []string) string {
	stack := func(funcs []string) string {
		var s strings.Builder
		for _, fn := range funcs {
			s.WriteString("  " + fn + "()\n      /src/file.go:12 +0x34\n")
		}
		return s.String()
	}
	return "==================\nWARNING: DATA RACE\n" +
		"Read at 0x00c00021f468 by goroutine 166:\n" + stack(first) +
		"\nPrevious write at 0x00c00021f468 by main goroutine:\n" + stack(second) +
		"\nGoroutine 166 (running) created at:\n" + stack([]string{"example.com/app.spawn"}) +
		"==================\n"
}

func TestCheck(t *testing.T) {
	const (
		jsonLine = `{"level":"info","msg":"serving"}` + "\n"
		trace    = "panic: boom\n\ngoroutine 7 [running]:\n"
		known    = "example.com/lib.(*Enum).lookup"
		read     = "example.com/app.read"
		write    = "example.com/app.(*Store).write"
		handler  = "example.com/app.handler"
	)
	original := knownRaces
	knownRaces = []string{known}
	t.Cleanup(func() { knownRaces = original })

	unknownRace := report([]string{read, handler}, []string{write, handler})
	knownRace := report([]string{known, handler}, []string{write})

	tests := []struct {
		name      string
		log       string
		wantPanic bool
		wantRaces []string
	}{
		{name: "clean log", log: jsonLine},
		{name: "race", log: jsonLine + unknownRace + jsonLine, wantRaces: []string{write + " and " + read}},
		{name: "panic after a race", log: unknownRace + jsonLine + trace, wantPanic: true, wantRaces: []string{write + " and " + read}},
		{name: "panic after a known race", log: knownRace + trace, wantPanic: true},
		{name: "panic after the first words of a known race's report", log: strings.Replace(knownRace, "RACE\n", "RACE"+trace, 1), wantPanic: true},
		{name: "panic inside an access line of a known race's report", log: strings.Replace(knownRace, "goroutine 166:\n", trace, 1), wantPanic: true},
		{name: "known function made the first access", log: knownRace},
		{name: "known function made the second access", log: report([]string{read}, []string{known})},
		{name: "known function accessed a map", log: report([]string{read}, []string{"runtime.mapassign_faststr", known})},
		{name: "known function called one that made an atomic access", log: report([]string{read}, []string{"??", "sync/atomic.AddInt64", known})},
		{name: "goroutine whose first function made an atomic access", log: report([]string{read}, []string{"sync/atomic.AddInt64", "sync/atomic.AddInt64"}), wantRaces: []string{read}},
		{name: "known function after a stack longer than the printed report", log: report(append([]string{read}, make([]string, maxReportLines)...), []string{known})},
		{name: "known function only called what raced", log: report([]string{read, known}, []string{write}), wantRaces: []string{write + " and " + read}},
		{name: "unknown race after a known one", log: knownRace + unknownRace, wantRaces: []string{write + " and " + read}},
		{name: "same race with the accesses swapped", log: unknownRace + report([]string{write}, []string{read}), wantRaces: []string{write + " and " + read}},
		{name: "two races", log: unknownRace + report([]string{read}, []string{handler}), wantRaces: []string{write + " and " + read, handler + " and " + read}},
		{name: "log lines inside a known race's report", log: strings.NewReplacer("RACE\n", "RACE"+jsonLine+"\n", "+0x34\n", "+0x34\n"+jsonLine).Replace(knownRace)},
		{name: "node killed while it printed the report", log: "==================\nWARNING: DATA RACE", wantRaces: []string{""}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			err := Check(strings.NewReader(tt.log))

			if !tt.wantPanic && len(tt.wantRaces) == 0 {
				require.NoError(t, err)
				return
			}
			require.Error(t, err)
			require.Equal(t, tt.wantPanic, errors.Is(err, ErrPanic))
			require.Equal(t, len(tt.wantRaces), strings.Count(err.Error(), ErrDataRace.Error()))
			for _, race := range tt.wantRaces {
				require.ErrorIs(t, err, ErrDataRace)
				require.ErrorContains(t, err, ErrDataRace.Error()+": "+race+"\n")
			}
		})
	}

	t.Run("node started again after the panic", func(t *testing.T) {
		err := Check(strings.NewReader(trace + strings.Repeat(jsonLine, 1000)))
		require.ErrorIs(t, err, ErrPanic)
		require.ErrorContains(t, err, trace)
		// The cap is 200 lines, and the trace takes 3 of them.
		require.Equal(t, 197, strings.Count(err.Error(), jsonLine))
	})

	t.Run("log that cannot be read to its end", func(t *testing.T) {
		errRead := errors.New("connection lost")
		err := Check(io.MultiReader(strings.NewReader(unknownRace), iotest.ErrReader(errRead)))
		require.ErrorIs(t, err, errRead)
		require.ErrorIs(t, err, ErrDataRace)
	})
}
