package streams

import "strings"

// BlockState хранит список заблокированных отправителей для конкретного пользователя.
type BlockState struct {
	Blocked map[string]bool `json:"blocked"`
}

func newBlockState() *BlockState {
	return &BlockState{Blocked: make(map[string]bool)}
}

func (s *BlockState) ensure() {
	if s.Blocked == nil {
		s.Blocked = make(map[string]bool)
	}
}

func (s *BlockState) IsBlocked(sender string) bool {
	if s == nil {
		return false
	}

	s.ensure()

	sender = strings.TrimSpace(sender)
	return sender != "" && s.Blocked[sender]
}

// WordSet содержит глобальный список стоп-слов для цензуры.
type WordSet struct {
	Words []string `json:"words"`
}

func newWordSet() *WordSet {
	return &WordSet{Words: make([]string, 0)}
}

func (s *WordSet) ensure() {
	if s.Words == nil {
		s.Words = make([]string, 0)
	}
}

func (s *WordSet) Add(word string) {
	if s == nil {
		return
	}

	s.ensure()

	word = normalizeWord(word)
	if word == "" {
		return
	}

	for _, existing := range s.Words {
		if existing == word {
			return
		}
	}

	s.Words = append(s.Words, word)
}

func (s *WordSet) Remove(word string) {
	if s == nil {
		return
	}

	s.ensure()

	word = normalizeWord(word)
	if word == "" {
		return
	}

	filtered := s.Words[:0]
	for _, existing := range s.Words {
		if existing != word {
			filtered = append(filtered, existing)
		}
	}
	s.Words = filtered
}

func (s *WordSet) List() []string {
	if s == nil {
		return nil
	}

	s.ensure()

	out := make([]string, len(s.Words))
	copy(out, s.Words)
	return out
}

func normalizeWord(word string) string {
	return strings.ToLower(strings.TrimSpace(word))
}
