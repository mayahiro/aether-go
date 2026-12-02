package fts

import (
	"cmp"
	"context"
	"errors"
	"math"
	"slices"
	"sort"
	"strings"
	"unicode/utf8"
)

const (
	ASCII uint8 = iota + 1
	Unigram
	Bigram
)

type Term struct {
	Kind uint8
	Word string
}
type Token struct {
	Term
	Pos uint32
}

func ascii(r rune) bool { return r >= 'a' && r <= 'z' || r >= '0' && r <= '9' }
func cjk(r rune) bool {
	i := sort.Search(len(japanese), func(i int) bool { return japanese[i][1] >= r })
	return i < len(japanese) && japanese[i][0] <= r
}
func Normalize(s string) string {
	out := make([]rune, 0, len(s)/2)
	space := false
	for _, r := range s {
		switch {
		case r >= 0xff61 && r <= 0xff9f:
			r = halfwidth[r-0xff61]
		case r >= 0xff10 && r <= 0xff19 || r >= 0xff21 && r <= 0xff3a || r >= 0xff41 && r <= 0xff5a:
			r -= 0xfee0
		}
		if r >= 'A' && r <= 'Z' {
			r += 'a' - 'A'
		}
		if !space && len(out) > 0 && (r == 0x3099 || r == 0x309a) {
			if v, ok := composition[[2]rune{out[len(out)-1], r}]; ok {
				out[len(out)-1] = v
				continue
			}
		}
		if !ascii(r) && !cjk(r) {
			space = true
			continue
		}
		if space && len(out) > 0 {
			out = append(out, ' ')
		}
		space = false
		out = append(out, r)
	}
	return string(out)
}
func Runs(normal string, yield func(string, uint32, bool)) {
	var start, position uint32
	begin := -1
	isASCII := false
	for i, r := range normal {
		a := ascii(r)
		if begin >= 0 && (r == ' ' || isASCII != a) {
			yield(normal[begin:i], start, isASCII)
			begin = -1
		}
		if r != ' ' && begin < 0 {
			begin = i
			start = position
			isASCII = a
		}
		position++
	}
	if begin >= 0 {
		yield(normal[begin:], start, isASCII)
	}
}
func Tokens(normal string, query bool, yield func(Token)) uint32 {
	var dl uint32
	Runs(normal, func(s string, start uint32, a bool) {
		if a {
			yield(Token{Term{ASCII, s}, start})
			dl++
			return
		}
		pos := start
		for i, r := range s {
			next := i + utf8.RuneLen(r)
			if !query || i == 0 && next == len(s) {
				yield(Token{Term{Unigram, s[i:next]}, pos})
			}
			if next < len(s) {
				_, w := utf8.DecodeRuneInString(s[next:])
				yield(Token{Term{Bigram, s[i : next+w]}, pos})
			}
			pos++
			dl++
		}
	})
	return dl
}
func Phrase(doc, q string) bool {
	if q == "" {
		return false
	}
	for from := 0; from < len(doc); {
		i := strings.Index(doc[from:], q)
		if i < 0 {
			return false
		}
		i += from
		end := i + len(q)
		if !(ascii(rune(q[0])) && i > 0 && ascii(rune(doc[i-1]))) && !(ascii(rune(q[len(q)-1])) && end < len(doc) && ascii(rune(doc[end]))) {
			return true
		}
		from = i + 1
	}
	return false
}

type Document struct {
	Key, Text string
	Length    uint32
}
type Posting struct {
	Doc       uint64
	TF        uint32
	Positions []uint32
	More      [][]uint32
}
type Index struct {
	Docs     []Document
	Terms    map[Term][]Posting
	N, Total uint64
}

func New() *Index { return &Index{Terms: make(map[Term][]Posting)} }

var ErrStatistics = errors.New("aether: full-text statistic overflow")

const positionsPerBlock = 1024

func (idx *Index) Add(key, s string) error {
	if uint64(len(s)) > math.MaxUint32 {
		return ErrStatistics
	}
	s = Normalize(s)
	id := uint64(len(idx.Docs))
	dl := Tokens(s, false, func(t Token) {
		list := idx.Terms[t.Term]
		if len(list) == 0 || list[len(list)-1].Doc != id {
			list = append(list, Posting{Doc: id})
		}
		last := &list[len(list)-1]
		if last.TF < positionsPerBlock {
			last.Positions = append(last.Positions, t.Pos)
		} else {
			if last.TF%positionsPerBlock == 0 {
				last.More = append(last.More, nil)
			}
			b := &last.More[len(last.More)-1]
			*b = append(*b, t.Pos)
		}
		last.TF++
		idx.Terms[t.Term] = list
	})
	idx.Docs = append(idx.Docs, Document{key, s, dl})
	if dl > 0 {
		if idx.N == math.MaxUint64 || math.MaxUint64-idx.Total < uint64(dl) {
			return ErrStatistics
		}
		idx.N++
		idx.Total += uint64(dl)
	}
	return nil
}

type Hit struct {
	Key   string
	Score float64
}

func Rank(hits []Hit, descending bool) {
	slices.SortFunc(hits, func(a, b Hit) int {
		c := cmp.Compare(a.Score, b.Score)
		if descending {
			c = -c
		}
		if c == 0 {
			return strings.Compare(a.Key, b.Key)
		}
		return c
	})
}
func (idx *Index) Search(ctx context.Context, input, mode string, eligible func(string) bool) ([]Hit, error) {
	q := Normalize(input)
	if q == "" || idx.N == 0 {
		return nil, nil
	}
	var terms []Term
	Tokens(q, true, func(t Token) { terms = append(terms, t.Term) })
	slices.SortFunc(terms, func(a, b Term) int {
		if a.Kind != b.Kind {
			return cmp.Compare(a.Kind, b.Kind)
		}
		return strings.Compare(a.Word, b.Word)
	})
	terms = slices.Compact(terms)
	if mode != "or" {
		return idx.intersection(ctx, terms, q, mode == "phrase", eligible)
	}
	matches := map[uint64]float64{}
	average := float64(idx.Total) / float64(idx.N)
	for _, t := range terms {
		posts := idx.Terms[t]
		df := float64(len(posts))

		idf := math.Log1p((float64(idx.N) - df + 0.5) / (df + 0.5))
		for j, p := range posts {
			if j%1024 == 0 {
				if err := ctx.Err(); err != nil {
					return nil, err
				}
			}
			m := matches[p.Doc]

			doc := idx.Docs[p.Doc]
			tf := float64(p.TF)
			m += idf * tf * 2.2 / (tf + 1.2*(0.25+0.75*float64(doc.Length)/average))
			matches[p.Doc] = m
		}
	}
	hits := make([]Hit, 0, len(matches))
	for id, m := range matches {
		doc := idx.Docs[id]
		if eligible != nil && !eligible(doc.Key) {
			continue
		}
		hits = append(hits, Hit{doc.Key, m})
	}
	Rank(hits, true)
	return hits, ctx.Err()
}

func (idx *Index) intersection(ctx context.Context, terms []Term, phrase string, requirePhrase bool, eligible func(string) bool) ([]Hit, error) {
	type cursor struct {
		posts []Posting
		at    int
		idf   float64
	}
	cursors := make([]cursor, len(terms))
	rare := 0
	avg := float64(idx.Total) / float64(idx.N)
	for i, t := range terms {
		posts := idx.Terms[t]
		if len(posts) == 0 {
			return nil, nil
		}
		df := float64(len(posts))
		cursors[i] = cursor{posts: posts, idf: math.Log1p((float64(idx.N) - df + .5) / (df + .5))}
		if len(posts) < len(cursors[rare].posts) {
			rare = i
		}
	}
	var hits []Hit
candidates:
	for j, p := range cursors[rare].posts {
		if j%256 == 0 {
			if e := ctx.Err(); e != nil {
				return nil, e
			}
		}
		doc := idx.Docs[p.Doc]
		if eligible != nil && !eligible(doc.Key) {
			continue
		}
		var score float64
		for i := range cursors {
			c := &cursors[i]
			if i == rare {
				c.at = j
			} else {
				for c.at < len(c.posts) && c.posts[c.at].Doc < p.Doc {
					c.at++
				}
				if c.at == len(c.posts) {
					break candidates
				}
				if c.posts[c.at].Doc != p.Doc {
					continue candidates
				}
			}
			tf := float64(c.posts[c.at].TF)
			score += c.idf * tf * 2.2 / (tf + 1.2*(.25+.75*float64(doc.Length)/avg))
		}
		if !requirePhrase || Phrase(doc.Text, phrase) {
			hits = append(hits, Hit{doc.Key, score})
		}
	}
	Rank(hits, true)
	return hits, ctx.Err()
}

func (idx *Index) Valid() bool {
	if idx == nil {
		return false
	}
	var n, total uint64
	for i, d := range idx.Docs {
		if d.Key == "" || i > 0 && idx.Docs[i-1].Key >= d.Key {
			return false
		}
		if d.Length > 0 {
			n++
			if math.MaxUint64-total < uint64(d.Length) {
				return false
			}
			total += uint64(d.Length)
		}
	}
	if idx.N != n || idx.Total != total {
		return false
	}
	for t, posts := range idx.Terms {
		if t.Kind < ASCII || t.Kind > Bigram || len(t.Word) == 0 {
			return false
		}
		for i, p := range posts {
			if p.Doc >= uint64(len(idx.Docs)) || p.TF == 0 || i > 0 && posts[i-1].Doc >= p.Doc || uint32(len(p.Positions)) != min(p.TF, positionsPerBlock) {
				return false
			}
			var count uint64 = uint64(len(p.Positions))
			for _, b := range p.More {
				if len(b) == 0 || len(b) > positionsPerBlock {
					return false
				}
				count += uint64(len(b))
			}
			if count != uint64(p.TF) {
				return false
			}
		}
	}
	return true
}
