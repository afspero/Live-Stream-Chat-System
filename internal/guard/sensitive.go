package guard

import (
	"strings"
	"unicode"
)

// trieNode 表示 AC 自动机中的单个状态节点
type trieNode struct {
	children map[rune]*trieNode // 子节点转移表（按归一化后的小写 rune 索引）
	fail     *trieNode          // 失配指针（指向当前路径最长可匹配后缀对应的节点）
	maxLen   int                // 以当前节点结尾（含其 fail 后缀链）的最长敏感词 rune 长度；0 表示无命中
}

// SensitiveFilter 基于 Aho-Corasick（AC 自动机）实现的多模式敏感词过滤器：
//   - 构建期（Build）：将所有敏感词插入 Trie 树，并通过 BFS 建立 fail 指针与 maxLen 后缀传播
//   - 运行期（Filter）：只读无锁，多协程并发安全，单条弹幕扫描摊还复杂度 O(N)（与词库规模无关）
//   - 内存优化：99% 无敏感词的正常弹幕走快路径直接扫描 string，零堆分配（0 allocs/op）
type SensitiveFilter struct {
	root *trieNode
}

// DefaultSensitiveWords 返回内置演示敏感词库（用于开箱即用的风控过滤与联调验收）
func DefaultSensitiveWords() []string {
	return []string{
		"傻逼",
		"弱智",
		"垃圾主播",
		"滚出去",
		"操你妈",
		"妈的",
		"sb",
		"fuck",
		"外挂",
		"刷单",
		"赌博",
		"加微信",
	}
}

// ParseSensitiveWords 将逗号/中文逗号/换行分隔的敏感词字符串解析为词表
func ParseSensitiveWords(raw string) []string {
	fields := strings.FieldsFunc(raw, func(r rune) bool {
		return r == ',' || r == '，' || r == '\n' || r == '\r'
	})
	words := make([]string, 0, len(fields))
	for _, w := range fields {
		if trimmed := strings.TrimSpace(w); trimmed != "" {
			words = append(words, trimmed)
		}
	}
	return words
}

// NewSensitiveFilter 根据敏感词列表构建不可变的 AC 自动机实例
func NewSensitiveFilter(words []string) *SensitiveFilter {
	f := &SensitiveFilter{
		root: &trieNode{children: make(map[rune]*trieNode)},
	}
	for _, w := range words {
		f.insert(w)
	}
	f.buildFail()
	return f
}

// insert 将单个敏感词按小写 rune 写入 Trie 树（空白词自动忽略）
func (f *SensitiveFilter) insert(word string) {
	word = strings.TrimSpace(word)
	if word == "" {
		return
	}
	node := f.root
	length := 0
	for _, r := range word {
		nr := unicode.ToLower(r)
		if node.children == nil {
			node.children = make(map[rune]*trieNode)
		}
		next, ok := node.children[nr]
		if !ok {
			next = &trieNode{}
			node.children[nr] = next
		}
		node = next
		length++
	}
	if length > node.maxLen {
		node.maxLen = length
	}
}

// buildFail 使用 BFS 逐层构建失配指针（fail），并将 fail 节点上的 maxLen 向下传播：
// 这样扫描到任意节点时，只需判断 node.maxLen > 0 即可 O(1) 判定是否命中（含后缀重叠词），无需再沿 fail 链回溯。
func (f *SensitiveFilter) buildFail() {
	queue := make([]*trieNode, 0, len(f.root.children))

	// 第一层节点的 fail 统一指向 root
	for _, child := range f.root.children {
		child.fail = f.root
		queue = append(queue, child)
	}

	for head := 0; head < len(queue); head++ {
		cur := queue[head]
		for r, child := range cur.children {
			// 沿父节点的 fail 链向上寻找存在相同字符 r 转移的最长后缀节点
			fail := cur.fail
			for fail != nil && fail.children[r] == nil {
				fail = fail.fail
			}
			if fail == nil {
				child.fail = f.root
			} else {
				child.fail = fail.children[r]
			}

			// 后缀命中传播：若 fail 节点对应一个敏感词结尾，且长度大于当前 maxLen，则继承之
			// 例：词库含 "abcd" 与 "bc"，走到 "abc" 的 'c' 时也能通过 maxLen=2 捕获后缀 "bc"
			if child.fail.maxLen > child.maxLen {
				child.maxLen = child.fail.maxLen
			}
			queue = append(queue, child)
		}
	}
}

// nextState 根据当前状态与输入字符 r 计算下一状态（摊还 O(1)）
func (f *SensitiveFilter) nextState(cur *trieNode, r rune) *trieNode {
	nr := unicode.ToLower(r)
	for cur != f.root && cur.children[nr] == nil {
		cur = cur.fail
	}
	if next, ok := cur.children[nr]; ok {
		return next
	}
	return f.root
}

// Contains 仅检测文本中是否包含任意敏感词（直接遍历 string，全程零堆分配）
func (f *SensitiveFilter) Contains(text string) bool {
	if f == nil || f.root == nil || len(f.root.children) == 0 || text == "" {
		return false
	}
	cur := f.root
	for _, r := range text {
		cur = f.nextState(cur, r)
		if cur.maxLen > 0 {
			return true
		}
	}
	return false
}

// Filter 检测并将文本中所有命中的敏感词按 rune 长度替换为 '*'，返回脱敏后文本及是否命中：
//   - 快路径：先零分配扫描 string；若未命中直接原样返回 (text, false)
//   - 慢路径：确认命中后再转 []rune，结合 maxLen 精确覆盖所有单次与重叠命中区间，保留非敏感文本原始大小写
func (f *SensitiveFilter) Filter(text string) (string, bool) {
	if !f.Contains(text) {
		return text, false
	}

	runes := []rune(text)
	cur := f.root
	for i, r := range runes {
		cur = f.nextState(cur, r)
		if cur.maxLen > 0 {
			start := i - cur.maxLen + 1
			if start < 0 {
				start = 0
			}
			// start <= i，仅覆写当前及之前的已读区间，后续 runes[i+1:] 不受影响，可原地打码
			for j := start; j <= i; j++ {
				runes[j] = '*'
			}
		}
	}
	return string(runes), true
}

// Replace 是 Filter 的便捷封装，仅返回脱敏后的字符串
func (f *SensitiveFilter) Replace(text string) string {
	filtered, _ := f.Filter(text)
	return filtered
}
