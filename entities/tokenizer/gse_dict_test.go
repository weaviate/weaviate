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

	"github.com/stretchr/testify/require"

	"github.com/weaviate/weaviate/entities/models"
)

// TestGseTokenizersLoadWithoutDictionaryFiles pins that both gse tokenizers initialise
// from the embedded dictionaries and segment text. It is the regression test for
// release builds: run it with `go test -trimpath`, where the file loader cannot find the
// dictionaries, and it still has to pass.
func TestGseTokenizersLoadWithoutDictionaryFiles(t *testing.T) {
	t.Setenv("ENABLE_TOKENIZER_GSE", "true")
	t.Setenv("ENABLE_TOKENIZER_GSE_CH", "true")
	InitOptionalTokenizers()
	require.True(t, UseGse, "gse (ja) tokenizer must load")
	require.True(t, UseGseCh, "gse_ch tokenizer must load")

	cases := []struct {
		tokenization string
		in           string
		wantTokens   []string
	}{
		{models.PropertyTokenizationGse, "私は東京に住んでいます", []string{"東京", "住ん"}},
		{models.PropertyTokenizationGse, "ベクトルデータベース", []string{"ベクトル", "データベース"}},
		{models.PropertyTokenizationGseCh, "我爱北京天安门", []string{"北京", "天安门"}},
		{models.PropertyTokenizationGseCh, "繁體中文測試句子", []string{"繁體中文", "測試", "句子"}},
	}
	for _, tc := range cases {
		t.Run(tc.tokenization+"/"+tc.in, func(t *testing.T) {
			got := Tokenize(tc.tokenization, tc.in)
			require.NotEmpty(t, got)
			for _, w := range tc.wantTokens {
				require.Contains(t, got, w)
			}
		})
	}
}
