package guard

import (
	"fmt"
	"strings"
	"sync"
	"testing"
)

func TestSensitiveFilterBasicAndEdgeCases(t *testing.T) {
	f := NewSensitiveFilter([]string{
		"傻逼",
		"大傻逼",
		"sb",
		"abcd",
		"bc",
		"ab",
		"wxyz",
		"xy",
		"加微信",
		"  ", // 空白词应自动忽略
	})

	cases := []struct {
		name    string
		input   string
		want    string
		wantHit bool
	}{
		{
			name:    "clean text unchanged",
			input:   "主播操作太秀了666！",
			want:    "主播操作太秀了666！",
			wantHit: false,
		},
		{
			name:    "empty string",
			input:   "",
			want:    "",
			wantHit: false,
		},
		{
			name:    "chinese sensitive word masked by rune count",
			input:   "你真是个傻逼吧",
			want:    "你真是个**吧",
			wantHit: true,
		},
		{
			name:    "overlapping prefix and longer word",
			input:   "别骂人大傻逼啊",
			want:    "别骂人***啊",
			wantHit: true,
		},
		{
			name:    "fail chain suffix propagation (wxyz + xy on 1wxy2)",
			input:   "1wxy2",
			want:    "1w**2",
			wantHit: true,
		},
		{
			name:    "overlapping adjacent words (ab + bc on abc)",
			input:   "1abc2",
			want:    "1***2",
			wantHit: true,
		},
		{
			name:    "case insensitive matching preserving original non-sensitive casing",
			input:   "Hello SB and Sb World",
			want:    "Hello ** and ** World",
			wantHit: true,
		},
		{
			name:    "multiple hits with emoji unicode alignment",
			input:   "🔥别加微信，也别发Sb弹幕🎉",
			want:    "🔥别***，也别发**弹幕🎉",
			wantHit: true,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got, hit := f.Filter(tc.input)
			if hit != tc.wantHit || got != tc.want {
				t.Fatalf("Filter(%q) = (%q, %v), want (%q, %v)", tc.input, got, hit, tc.want, tc.wantHit)
			}
			if f.Contains(tc.input) != tc.wantHit {
				t.Fatalf("Contains(%q) = %v, want %v", tc.input, !tc.wantHit, tc.wantHit)
			}
			if f.Replace(tc.input) != tc.want {
				t.Fatalf("Replace(%q) = %q, want %q", tc.input, f.Replace(tc.input), tc.want)
			}
		})
	}
}

func TestSensitiveFilterEmptyAndNilSafe(t *testing.T) {
	var nilFilter *SensitiveFilter
	if got, hit := nilFilter.Filter("傻逼"); hit || got != "傻逼" {
		t.Fatalf("nil filter should pass through, got (%q, %v)", got, hit)
	}

	emptyFilter := NewSensitiveFilter(nil)
	if got, hit := emptyFilter.Filter("傻逼"); hit || got != "傻逼" {
		t.Fatalf("empty filter should pass through, got (%q, %v)", got, hit)
	}
}

func TestParseSensitiveWords(t *testing.T) {
	got := ParseSensitiveWords(" 傻逼 , 外挂，刷单\n , 赌博 \r\n")
	want := []string{"傻逼", "外挂", "刷单", "赌博"}
	if len(got) != len(want) {
		t.Fatalf("ParseSensitiveWords len=%d, want %d (%v)", len(got), len(want), got)
	}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("word[%d]=%q, want %q", i, got[i], want[i])
		}
	}
}

func TestSensitiveFilterCleanZeroAllocs(t *testing.T) {
	f := NewSensitiveFilter(DefaultSensitiveWords())
	clean := "今晚直播间气氛拉满，主播太强了666666！"
	allocs := testing.AllocsPerRun(1000, func() {
		out, hit := f.Filter(clean)
		if hit || out != clean {
			t.Fatalf("unexpected hit on clean text: %q", out)
		}
	})
	if allocs != 0 {
		t.Fatalf("expected 0 allocs/op on clean fast path, got %.2f", allocs)
	}
}

func TestSensitiveFilterConcurrentReadSafe(t *testing.T) {
	f := NewSensitiveFilter(DefaultSensitiveWords())
	var wg sync.WaitGroup
	for g := 0; g < 32; g++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			for i := 0; i < 500; i++ {
				if (id+i)%2 == 0 {
					out, hit := f.Filter("正常弹幕加油加油")
					if hit || out != "正常弹幕加油加油" {
						t.Errorf("unexpected clean result: %q %v", out, hit)
						return
					}
				} else {
					out, hit := f.Filter("别开外挂了SB")
					if !hit || out != "别开**了**" {
						t.Errorf("unexpected dirty result: %q %v", out, hit)
						return
					}
				}
			}
		}(g)
	}
	wg.Wait()
}

func buildLargeWordList(n int) []string {
	words := make([]string, 0, n)
	words = append(words, DefaultSensitiveWords()...)
	for i := len(words); i < n; i++ {
		words = append(words, fmt.Sprintf("敏感违禁词%04d", i))
	}
	return words
}

func BenchmarkSensitiveFilter1000Words_Clean(b *testing.B) {
	f := NewSensitiveFilter(buildLargeWordList(1000))
	msg := "前排打卡！主播这波操作简直天花板，666666！"
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		_, _ = f.Filter(msg)
	}
}

func BenchmarkSensitiveFilter1000Words_Hit(b *testing.B) {
	f := NewSensitiveFilter(buildLargeWordList(1000))
	msg := "别发广告加微信了，还有人开外挂和发SB弹幕！"
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		_, _ = f.Filter(msg)
	}
}

func BenchmarkNaiveLoop1000Words_Clean(b *testing.B) {
	words := buildLargeWordList(1000)
	msg := "前排打卡！主播这波操作简直天花板，666666！"
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		out := msg
		for _, w := range words {
			if strings.Contains(out, w) {
				out = strings.ReplaceAll(out, w, strings.Repeat("*", len([]rune(w))))
			}
		}
		_ = out
	}
}
