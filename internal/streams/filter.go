package streams

import (
	"regexp"
	"strings"
	"time"

	"filtermessage/internal/model"
)

func maskText(text string, words []string) string {
	if text == "" || len(words) == 0 {
		return text
	}

	masked := text
	for _, word := range words {
		w := strings.TrimSpace(word)
		if w == "" {
			continue
		}
		pattern := regexp.MustCompile("(?i)\\b" + regexp.QuoteMeta(w) + "\\b")
		masked = pattern.ReplaceAllStringFunc(masked, func(match string) string {
			return strings.Repeat("*", len([]rune(match)))
		})
	}
	return masked
}

func buildFilteredMessage(src model.Message, filteredText string, blocked bool, reason string) model.FilteredMessage {
	ts := src.Ts
	if ts.IsZero() {
		ts = time.Now().UTC()
	}

	return model.FilteredMessage{
		From:         src.From,
		To:           src.To,
		OriginalText: src.Text,
		FilteredText: filteredText,
		Ts:           ts,
		Blocked:      blocked,
		BlockReason:  reason,
	}
}
