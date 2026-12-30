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

// The race detector makes the four dictionary loads of this test about ten times
// slower and has nothing to check, because the test runs in one goroutine.
//go:build !race

package tokenizer

import (
	"os/exec"
	"path/filepath"
	"strings"
	"testing"

	"github.com/go-ego/gse"
	"github.com/stretchr/testify/require"
)

var gseSampleTexts = map[string][]string{
	"ja": {
		"私は東京に住んでいます",
		"日本語のテキストを分割します",
		"ベクトルデータベース",
		"東京都庁は新宿区にあります",
		"トリック　オア　トリート",
	},
	"zh": {
		"我爱北京天安门",
		"中华人民共和国今天成立了",
		"繁體中文測試句子",
		"小明硕士毕业于中国科学院计算所，后在日本京都大学深造",
		"台灣的國語和大陸的普通話",
	},
}

// TestGseEmbeddedMatchesFileLoader pins that the segmenter built from the embedded
// dictionaries is identical to the one gse.New builds from the dictionary files: same
// tokens in the same order with the same frequency and part of speech, and the same
// segmentation. Indexes written by binaries that still used the file loader must keep
// matching queries tokenized by the embedded one.
func TestGseEmbeddedMatchesFileLoader(t *testing.T) {
	gseDir, err := exec.Command("go", "list", "-f", "{{.Dir}}", "github.com/go-ego/gse").Output()
	require.NoError(t, err)
	dictPath := filepath.Join(strings.TrimSpace(string(gseDir)), "segmenter.go")

	for _, lang := range []string{"ja", "zh"} {
		t.Run(lang, func(t *testing.T) {
			// LoadDict reads the data directory beside DictPath. Without DictPath a
			// -trimpath build, which test/run.sh uses for this test, cannot find it.
			want := gse.Segmenter{SkipLog: true, DictPath: dictPath}
			require.NoError(t, want.LoadDict(lang))
			got, err := newGseSegmenter(lang)
			require.NoError(t, err)

			require.Equal(t, len(want.Dict.Tokens), len(got.Dict.Tokens), "dictionary size")
			for i := range want.Dict.Tokens {
				w, g := want.Dict.Tokens[i], got.Dict.Tokens[i]
				if w.Text() != g.Text() || w.Freq() != g.Freq() || w.Pos() != g.Pos() {
					t.Fatalf("token %d: file loader %q/%v/%q, embedded %q/%v/%q",
						i, w.Text(), w.Freq(), w.Pos(), g.Text(), g.Freq(), g.Pos())
				}
			}
			require.Equal(t, want.Dict.TotalFreq(), got.Dict.TotalFreq(), "total frequency")
			require.Equal(t, want.Dict.MaxTokenLen(), got.Dict.MaxTokenLen(), "max token length")

			for _, text := range gseSampleTexts[lang] {
				require.Equal(t, want.CutAll(text), got.CutAll(text), "CutAll %q", text)
				require.Equal(t, want.Cut(text, true), got.Cut(text, true), "Cut %q", text)
			}
		})
	}
}
