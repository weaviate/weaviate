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

// The race detector makes loading the gse dictionaries about ten times slower and has
// nothing to check, because these tests run in one goroutine. test/run.sh runs them
// without it and selects them by name, so a test added here needs Gse in its name.
//go:build !race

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
	// /tokenize refuses a tokenizer that is missing from Tokenizations.
	require.Subset(t, Tokenizations, []string{models.PropertyTokenizationGse, models.PropertyTokenizationGseCh})

	cases := []struct {
		tokenization string
		in           string
		want         []string
	}{
		{models.PropertyTokenizationGse, "私は東京に住んでいます", []string{"私", "は", "東京", "に", "住ん", "んで", "いま", "ます"}},
		{models.PropertyTokenizationGse, "ベクトルデータベース", []string{"ベクトル", "デー", "データ", "データベース", "ベース"}},
		{models.PropertyTokenizationGse, `春の夜の夢はうつつよりもかなしき
	夏の夜の夢はうつつに似たり
	秋の夜の夢はうつつを超え
	冬の夜の夢は心に響く

	山のあなたに小さな村が見える
	川の音が静かに耳に届く
	風が木々を通り抜ける音
	星空の下、すべてが平和である`, []string{"春の", "夜", "の", "夢", "はう", "うつ", "うつつ", "つつ", "つよ", "より", "も", "かな", "かなし", "かなしき", "なし", "しき", "\n", "\t", "夏", "の", "夜", "の", "夢", "はう", "うつ", "うつつ", "つつ", "に", "似", "たり", "\n", "\t", "秋", "の", "夜", "の", "夢", "はう", "うつ", "うつつ", "つつ", "を", "超え", "\n", "\t", "冬", "の", "夜", "の", "夢", "は", "心", "に", "響く", "\n", "\n", "\t", "山", "の", "あな", "あなた", "に", "小さ", "小さな", "村", "が", "見え", "見える", "える", "\n", "\t", "川", "の", "音", "が", "静か", "かに", "耳", "に", "届く", "\n", "\t", "風", "が", "木々", "を", "通り", "通り抜け", "通り抜ける", "抜け", "抜ける", "ける", "音", "\n", "\t", "星空", "の", "下", "、", "すべ", "すべて", "が", "平和", "で", "ある"}},
		{models.PropertyTokenizationGse, "素早い茶色の狐が怠けた犬を飛び越えた", []string{"素早", "素早い", "早い", "茶色", "の", "狐", "が", "怠け", "けた", "犬", "を", "飛び", "飛び越え", "越え", "た"}},
		{models.PropertyTokenizationGse, "すばやいちゃいろのきつねがなまけたいぬをとびこえた", []string{"すばや", "すばやい", "やい", "いち", "ちゃ", "ちゃい", "ちゃいろ", "いろ", "のき", "きつ", "きつね", "つね", "ねが", "がな", "なま", "なまけ", "まけ", "けた", "けたい", "たい", "いぬ", "を", "とび", "とびこえ", "こえ", "た"}},
		{models.PropertyTokenizationGse, "スバヤイチャイロノキツネガナマケタイヌヲトビコエタ", []string{"スバ", "ヤイ", "イチ", "チャイ", "チャイロ", "ノ", "キツ", "キツネ", "ツネ", "ネガ", "ナマ", "ケタ", "タイ", "イヌ", "ヲ", "トビ", "コ", "エ", "タ"}},
		{models.PropertyTokenizationGse, "The quick brown fox jumps over the lazy dog", []string{"t", "h", "e", "q", "u", "i", "c", "k", "b", "r", "o", "w", "n", "f", "o", "x", "j", "u", "m", "p", "s", "o", "v", "e", "r", "t", "h", "e", "l", "a", "z", "y", "d", "o", "g"}},
		{models.PropertyTokenizationGseCh, "我爱北京天安门", []string{"我", "爱", "北京", "天安", "天安门"}},
		{models.PropertyTokenizationGseCh, "繁體中文測試句子", []string{"繁體", "繁體中文", "中文", "測試", "句子"}},
		{models.PropertyTokenizationGseCh, "施氏食狮史石室诗士施氏，嗜狮，誓食十狮。氏时时适市视狮。十时，适十狮适市。是时，适施氏适市。氏视是十狮，恃矢势，使是十狮逝世。氏拾是十狮尸，适石室。石室湿，氏使侍拭石室。石室拭，氏始试食是十狮尸。食时，始识是十狮尸，实十石狮尸。试释是事。", []string{"施", "氏", "食", "狮", "史", "石室", "诗", "士", "施", "氏", "，", "嗜", "狮", "，", "誓", "食", "十", "狮", "。", "氏", "时时", "适", "市", "视", "狮", "。", "十时", "，", "适", "十", "狮", "适", "市", "。", "是", "时", "，", "适", "施", "氏", "适", "市", "。", "氏", "视", "是", "十", "狮", "，", "恃", "矢", "势", "，", "使", "是", "十", "狮", "逝世", "。", "氏", "拾", "是", "十", "狮", "尸", "，", "适", "石室", "。", "石室", "湿", "，", "氏", "使", "侍", "拭", "石室", "。", "石室", "拭", "，", "氏", "始", "试", "食", "是", "十", "狮", "尸", "。", "食", "时", "，", "始", "识", "是", "十", "狮", "尸", "，", "实", "十", "石狮", "尸", "。", "试", "释", "是", "事", "。"}},
	}
	for _, tc := range cases {
		t.Run(tc.tokenization+"/"+tc.in, func(t *testing.T) {
			require.Equal(t, tc.want, Tokenize(tc.tokenization, tc.in))
		})
	}
}

// TestGseLoadsFromUseGse pins that USE_GSE alone loads the Japanese tokenizer. Class
// validation accepts it as another name for ENABLE_TOKENIZER_GSE.
func TestGseLoadsFromUseGse(t *testing.T) {
	prevSeg, prevUseGse, prevTokenizations := gseTokenizer, UseGse, Tokenizations
	t.Cleanup(func() { gseTokenizer, UseGse, Tokenizations = prevSeg, prevUseGse, prevTokenizations })
	gseTokenizer, UseGse = nil, false

	t.Setenv("ENABLE_TOKENIZER_GSE", "false")
	t.Setenv("USE_GSE", "true")
	InitOptionalTokenizers()
	require.True(t, UseGse)
}
