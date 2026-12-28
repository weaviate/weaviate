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

package tokenizer

import (
	"testing"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"
	dto "github.com/prometheus/client_model/go"
	"github.com/stretchr/testify/require"
	"github.com/weaviate/weaviate/entities/models"
	"github.com/weaviate/weaviate/usecases/monitoring"
)

// tokenCount reads the TokenCount counter for label.
func tokenCount(label string) float64 {
	return testutil.ToFloat64(monitoring.GetMetrics().TokenCount.WithLabelValues(label))
}

// tokensPerRequestObservations reads the number of TokenCountPerRequest
// histogram observations recorded for label.
func tokensPerRequestObservations(t *testing.T, label string) uint64 {
	t.Helper()
	var m dto.Metric
	observer := monitoring.GetMetrics().TokenCountPerRequest.WithLabelValues(label)
	require.NoError(t, observer.(prometheus.Metric).Write(&m))
	return m.GetHistogram().GetSampleCount()
}

// TestTokenizeMetricsRecordedAtDispatch pins that tokenization metrics are
// recorded once, under the dispatched tokenization's own label: a lowercase
// call must not also add to the whitespace count, even though lowercase
// tokenization delegates to the whitespace splitter internally.
func TestTokenizeMetricsRecordedAtDispatch(t *testing.T) {
	lowercaseBefore := tokenCount(models.PropertyTokenizationLowercase)
	whitespaceBefore := tokenCount(models.PropertyTokenizationWhitespace)

	tokens := Tokenize(models.PropertyTokenizationLowercase, "Hello World")
	require.Equal(t, []string{"hello", "world"}, tokens)

	require.Equal(t, lowercaseBefore+2, tokenCount(models.PropertyTokenizationLowercase),
		"lowercase must record its own token count")
	require.Equal(t, whitespaceBefore, tokenCount(models.PropertyTokenizationWhitespace),
		"lowercase must not count its internal whitespace delegation under the whitespace label")

	whitespaceBefore = tokenCount(models.PropertyTokenizationWhitespace)
	tokens = Tokenize(models.PropertyTokenizationWhitespace, "Hello World")
	require.Equal(t, []string{"Hello", "World"}, tokens)
	require.Equal(t, whitespaceBefore+2, tokenCount(models.PropertyTokenizationWhitespace),
		"direct whitespace tokenization still records under whitespace")

	// The lowercase() helper is shared by the word (and wildcard) tokenizers;
	// it must not record anything itself, or word tokenization pollutes the
	// "lowercase" label.
	lowercaseBefore = tokenCount(models.PropertyTokenizationLowercase)
	wordBefore := tokenCount(models.PropertyTokenizationWord)
	tokens = Tokenize(models.PropertyTokenizationWord, "Hello World")
	require.Equal(t, []string{"hello", "world"}, tokens)
	require.Equal(t, wordBefore+2, tokenCount(models.PropertyTokenizationWord),
		"word tokenization records under word")
	require.Equal(t, lowercaseBefore, tokenCount(models.PropertyTokenizationLowercase),
		"word tokenization must not count its lowercasing under the lowercase label")
}

// TestTrigramWithWildcardsMetricsAndOutput pins that a trigram-with-wildcards
// call records only under trigram_with_wildcards: its internal
// word-with-wildcards split must not also count under word_with_wildcards.
// Doubles as the only output assertion for the trigram-wildcards path.
func TestTrigramWithWildcardsMetricsAndOutput(t *testing.T) {
	wordBefore := tokenCount("word_with_wildcards")
	trigramBefore := tokenCount("trigram_with_wildcards")

	tokens := TokenizeWithWildcardsForClass(models.PropertyTokenizationTrigram, "Hello W?rld*", "")
	require.Equal(t, []string{"hel", "ell", "llo", "low", "ow?", "w?r", "?rl", "rld", "ld*"}, tokens)

	require.Equal(t, trigramBefore+float64(len(tokens)), tokenCount("trigram_with_wildcards"),
		"trigram wildcards must record its token count under its own label")
	require.Equal(t, wordBefore, tokenCount("word_with_wildcards"),
		"trigram wildcards must not count its internal word split under word_with_wildcards")
}

// TestGseChRecordsUnderOwnLabel pins that Chinese tokenization records under
// its own "gse_ch" label, not under "gse", so operators can tell the two
// tokenizers' volume apart.
func TestGseChRecordsUnderOwnLabel(t *testing.T) {
	t.Setenv("ENABLE_TOKENIZER_GSE_CH", "true")
	InitOptionalTokenizers()

	gseBefore := tokenCount(models.PropertyTokenizationGse)
	gseChBefore := tokenCount(models.PropertyTokenizationGseCh)

	tokens := Tokenize(models.PropertyTokenizationGseCh, "你好世界")
	require.NotEmpty(t, tokens)

	require.Equal(t, gseChBefore+float64(len(tokens)), tokenCount(models.PropertyTokenizationGseCh),
		"gse_ch tokenization must record under gse_ch")
	require.Equal(t, gseBefore, tokenCount(models.PropertyTokenizationGse),
		"gse_ch tokenization must not record under gse")
}

func tokenizerRequests(label string) float64 {
	return testutil.ToFloat64(monitoring.GetMetrics().TokenizerRequests.WithLabelValues(label))
}

// TestTokenizerRequestsCounted pins tokenizer_requests_total: one increment
// per recorded tokenization, under the dispatched label only, and one per
// batch regardless of how many values the batch holds.
func TestTokenizerRequestsCounted(t *testing.T) {
	const unknown = "no_such_tokenization"
	labels := []string{
		models.PropertyTokenizationWord,
		models.PropertyTokenizationLowercase,
		models.PropertyTokenizationWhitespace,
		models.PropertyTokenizationField,
		models.PropertyTokenizationTrigram,
		"word_with_wildcards",
		"trigram_with_wildcards",
		unknown,
	}

	tests := []struct {
		name string
		run  func(t *testing.T)
		want map[string]float64 // labels not listed must stay unchanged
	}{
		{
			name: "single value",
			run:  func(*testing.T) { Tokenize(models.PropertyTokenizationWord, "Hello World") },
			want: map[string]float64{models.PropertyTokenizationWord: 1},
		},
		{
			name: "every call counts",
			run: func(*testing.T) {
				Tokenize(models.PropertyTokenizationField, "a")
				TokenizeForClass(models.PropertyTokenizationField, "b", "C")
			},
			want: map[string]float64{models.PropertyTokenizationField: 2},
		},
		{
			name: "empty input still counts",
			run:  func(*testing.T) { Tokenize(models.PropertyTokenizationWhitespace, "") },
			want: map[string]float64{models.PropertyTokenizationWhitespace: 1},
		},
		{
			name: "lowercase does not count its whitespace split",
			run:  func(*testing.T) { Tokenize(models.PropertyTokenizationLowercase, "Hello World") },
			want: map[string]float64{models.PropertyTokenizationLowercase: 1},
		},
		{
			name: "word with wildcards",
			run: func(*testing.T) {
				TokenizeWithWildcardsForClass(models.PropertyTokenizationWord, "Hel?o W*", "")
			},
			want: map[string]float64{"word_with_wildcards": 1},
		},
		{
			name: "trigram with wildcards does not count its word split",
			run: func(*testing.T) {
				TokenizeWithWildcardsForClass(models.PropertyTokenizationTrigram, "Hello W?rld*", "")
			},
			want: map[string]float64{"trigram_with_wildcards": 1},
		},
		{
			name: "wildcard call on a tokenization without a wildcard variant",
			run: func(*testing.T) {
				TokenizeWithWildcardsForClass(models.PropertyTokenizationField, "Hel*", "")
			},
			want: map[string]float64{models.PropertyTokenizationField: 1},
		},
		{
			name: "batch counts once",
			run: func(t *testing.T) {
				_, err := AnalyzeBatch([]string{"one two", "three", "four"}, models.PropertyTokenizationWord, "C", nil, nil)
				require.NoError(t, err)
			},
			want: map[string]float64{models.PropertyTokenizationWord: 1},
		},
		{
			name: "empty batch counts nothing",
			run: func(t *testing.T) {
				_, err := AnalyzeBatch(nil, models.PropertyTokenizationWord, "C", nil, nil)
				require.NoError(t, err)
			},
		},
		{
			name: "unknown tokenization counts nothing",
			run: func(t *testing.T) {
				Tokenize(unknown, "Hello World")
				_, err := AnalyzeBatch([]string{"Hello World"}, unknown, "C", nil, nil)
				require.NoError(t, err)
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			before := make(map[string]float64, len(labels))
			for _, label := range labels {
				before[label] = tokenizerRequests(label)
			}

			tt.run(t)

			for _, label := range labels {
				require.Equal(t, before[label]+tt.want[label], tokenizerRequests(label), "label %q", label)
			}
		})
	}
}
