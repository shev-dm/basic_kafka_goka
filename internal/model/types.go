package model

import "time"

// Message — входящее пользовательское сообщение или управляющее.
type Message struct {
    From string    `json:"from"` // отправитель (user-id)
    To   string    `json:"to"`   // получатель (user-id). Ключ сообщения в Kafka = To
    Text string    `json:"text"`
    Ts   time.Time `json:"ts"`

    // Control — управляющие команды, передающиеся через тот же топик messages.
    // Если Control != nil, это не пользовательское сообщение.
    Control *Control `json:"control,omitempty"`
}

// Control — команды администрирования.
type Control struct {
	Type string `json:"type"` // "censor_add" | "censor_remove"
	Word string `json:"word"`
}

// BlockEvent — событие изменения блок-листа для владельца Owner.
// Ключ сообщения в топике blocked_users = Owner.
type BlockEvent struct {
    Owner   string `json:"owner"`  // у кого список
    Target  string `json:"target"` // кого блокируем/разблокируем
    Action  string `json:"action"` // "block" | "unblock"
    Comment string `json:"comment,omitempty"`
}

// CensorEvent — команда по изменению набора стоп-слов.
type CensorEvent struct {
    Word   string `json:"word"`
    Action string `json:"action"` // add|block|remove|allow
}

// FilteredMessage — результат обработки сообщений после блокировок и цензуры.
type FilteredMessage struct {
    From         string    `json:"from"`
    To           string    `json:"to"`
    OriginalText string    `json:"original_text"`
    FilteredText string    `json:"filtered_text"`
    Ts           time.Time `json:"ts"`
    Blocked      bool      `json:"blocked"`
    BlockReason  string    `json:"block_reason,omitempty"`
}
