package benchdata

import (
	"encoding/binary"
	"fmt"
	"math"
	"slices"
	"strings"

	"github.com/mayahiro/aether-go/internal/blake3"
)

const Seed uint64 = 0x5a17d3c961
const Documents = 100000
const Queries = 104

type Row struct {
	Key, Text string
	Number    int64
}
type Query struct {
	Text   string
	Lo, Hi int
}
type Stream uint64

func (s *Stream) Next() uint64 {
	x := uint64(*s)
	x ^= x << 13
	x ^= x >> 7
	x ^= x << 17
	*s = Stream(x)
	return x
}
func Vocabulary() []string {
	var words []string
	for _, prefix := range strings.Fields("東京 京都 大阪 秋田 青森 奈良 北陸 山形 札幌 仙台 千葉 神戸 松本 長野 金沢 福岡") {
		for _, topic := range strings.Fields("天気 交通 公園 映画 雑誌 農業 科学 生物 芸術 食品 歴史 気候 音楽 文学 通信 技術") {
			words = append(words, prefix+topic)
		}
	}
	slices.Sort(words)
	return words
}
func Corpus() ([]Row, []Query, [32]byte, [32]byte) {
	vocab := Vocabulary()
	rng := Stream(Seed)
	rows := make([]Row, Documents)
	var raw []byte
	for i := range rows {
		tokens := make([]string, 4)
		for j := range tokens {
			tokens[j] = vocab[(rng.Next()>>16)%uint64(len(vocab))]
		}
		r := Row{fmt.Sprintf("%06d", i), strings.Join(tokens, " "), int64(rng.Next()%1000) - 500}
		rows[i] = r
		raw = fmt.Appendf(raw, "%s\t%s\t%d\n", r.Key, r.Text, r.Number)
	}
	corpusHash := blake3.Sum256(raw)
	raw = raw[:0]
	queries := make([]Query, Queries)
	for i := range queries {
		j := int(rng.Next() % Documents)
		s := strings.Fields(rows[j].Text)
		words := 1 + i%3
		size := []int{Documents, 20000, 1000, 400}[i%4]
		lo := min(j, Documents-size)
		q := Query{strings.Join(s[:words], " "), lo, lo + size - 1}
		queries[i] = q
		raw = fmt.Appendf(raw, "%s\t%d\t%d\n", q.Text, q.Lo, q.Hi)
	}
	return rows, queries, corpusHash, blake3.Sum256(raw)
}
func Model(dim int) []byte {
	words := Vocabulary()
	rng := Stream(Seed + uint64(dim))
	le := binary.LittleEndian
	p := append([]byte("AEMB"), 1, 0, 0, 0)
	p = le.AppendUint32(p, uint32(dim))
	p = le.AppendUint32(p, uint32(len(words)))
	p = le.AppendUint64(p, 0)
	var data []byte
	for _, w := range words {
		data = le.AppendUint32(data, uint32(len(w)))
		data = le.AppendUint32(data, math.Float32bits(float32(1+rng.Next()%8)/128))
		data = append(data, w...)
		for range dim {
			data = append(data, byte(int8(int(rng.Next()%255)-127)))
		}
		for len(data)%8 != 0 {
			data = append(data, 0)
		}
		p = le.AppendUint64(p, uint64(len(data)))
	}
	return append(p, data...)
}
