package streams

import (
    "encoding/json"
    "fmt"

    "github.com/lovoo/goka"

    "filtermessage/internal/model"
)

// MessageCodec возвращает JSON-кодек для model.Message.
type MessageCodec struct{}

// BlockEventCodec сериализует model.BlockEvent.
type BlockEventCodec struct{}

// FilteredMessageCodec сериализует model.FilteredMessage.
type FilteredMessageCodec struct{}

// CensorEventCodec сериализует model.CensorEvent.
type CensorEventCodec struct{}

// BlockStateCodec сериализует состояние блок-листа.
type BlockStateCodec struct{}

// WordSetCodec сериализует набор стоп-слов.
type WordSetCodec struct{}

var _ goka.Codec = (*MessageCodec)(nil)
var _ goka.Codec = (*BlockEventCodec)(nil)
var _ goka.Codec = (*FilteredMessageCodec)(nil)
var _ goka.Codec = (*CensorEventCodec)(nil)
var _ goka.Codec = (*BlockStateCodec)(nil)
var _ goka.Codec = (*WordSetCodec)(nil)

func encodeJSON(value interface{}) ([]byte, error) {
    data, err := json.Marshal(value)
    if err != nil {
        return nil, err
    }
    return data, nil
}

func decodeJSON(data []byte, v interface{}) error {
    if len(data) == 0 {
        return nil
    }
    return json.Unmarshal(data, v)
}

func (MessageCodec) Encode(value interface{}) ([]byte, error) {
    switch v := value.(type) {
    case model.Message:
        return encodeJSON(v)
    case *model.Message:
        return encodeJSON(v)
    default:
        return nil, fmt.Errorf("недопустимый тип для MessageCodec: %T", value)
    }
}

func (MessageCodec) Decode(data []byte) (interface{}, error) {
    var msg model.Message
    if err := decodeJSON(data, &msg); err != nil {
        return nil, err
    }
    return &msg, nil
}

func (BlockEventCodec) Encode(value interface{}) ([]byte, error) {
    switch v := value.(type) {
    case model.BlockEvent:
        return encodeJSON(v)
    case *model.BlockEvent:
        return encodeJSON(v)
    default:
        return nil, fmt.Errorf("недопустимый тип для BlockEventCodec: %T", value)
    }
}

func (BlockEventCodec) Decode(data []byte) (interface{}, error) {
    var event model.BlockEvent
    if err := decodeJSON(data, &event); err != nil {
        return nil, err
    }
    return &event, nil
}

func (FilteredMessageCodec) Encode(value interface{}) ([]byte, error) {
    switch v := value.(type) {
    case model.FilteredMessage:
        return encodeJSON(v)
    case *model.FilteredMessage:
        return encodeJSON(v)
    default:
        return nil, fmt.Errorf("недопустимый тип для FilteredMessageCodec: %T", value)
    }
}

func (FilteredMessageCodec) Decode(data []byte) (interface{}, error) {
    var msg model.FilteredMessage
    if err := decodeJSON(data, &msg); err != nil {
        return nil, err
    }
    return &msg, nil
}

func (CensorEventCodec) Encode(value interface{}) ([]byte, error) {
    switch v := value.(type) {
    case model.CensorEvent:
        return encodeJSON(v)
    case *model.CensorEvent:
        return encodeJSON(v)
    default:
        return nil, fmt.Errorf("недопустимый тип для CensorEventCodec: %T", value)
    }
}

func (CensorEventCodec) Decode(data []byte) (interface{}, error) {
    var event model.CensorEvent
    if err := decodeJSON(data, &event); err != nil {
        return nil, err
    }
    return &event, nil
}

func (BlockStateCodec) Encode(value interface{}) ([]byte, error) {
    switch v := value.(type) {
    case BlockState:
        v.ensure()
        return encodeJSON(v)
    case *BlockState:
        v.ensure()
        return encodeJSON(v)
    default:
        return nil, fmt.Errorf("недопустимый тип для BlockStateCodec: %T", value)
    }
}

func (BlockStateCodec) Decode(data []byte) (interface{}, error) {
    state := new(BlockState)
    if err := decodeJSON(data, state); err != nil {
        return nil, err
    }
    state.ensure()
    return state, nil
}

func (WordSetCodec) Encode(value interface{}) ([]byte, error) {
    switch v := value.(type) {
    case WordSet:
        v.ensure()
        return encodeJSON(v)
    case *WordSet:
        v.ensure()
        return encodeJSON(v)
    default:
        return nil, fmt.Errorf("недопустимый тип для WordSetCodec: %T", value)
    }
}

func (WordSetCodec) Decode(data []byte) (interface{}, error) {
    set := new(WordSet)
    if err := decodeJSON(data, set); err != nil {
        return nil, err
    }
    set.ensure()
    return set, nil
}
