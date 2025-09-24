package streams

import "github.com/lovoo/goka"

// Список топиков Kafka, задействованных в сервисе.
var (
	TopicMessages         goka.Stream = "messages"
	TopicFilteredMessages goka.Stream = "filtered_messages"
	TopicBlockedUsers     goka.Stream = "blocked_users"
	TopicCensoredWords    goka.Stream = "censored_words"
)

// Идентификаторы групп Goka и связанных с ними таблиц.
var (
	groupFilter goka.Group = "filtermessage-filter"
	groupCensor goka.Group = "filtermessage-censor"

	wordSetTable goka.Table = goka.GroupTable(groupCensor)
)

const (
	wordSetKey = "__global__" // единственный ключ для хранения набора стоп-слов
)

// WordSetKey возвращает ключ, используемый для хранения списка стоп-слов.
func WordSetKey() string {
	return wordSetKey
}
