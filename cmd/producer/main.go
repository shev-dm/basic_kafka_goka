package main

import (
	"encoding/json"
	"flag"
	"fmt"
	"log"
	"os"
	"strings"
	"time"

	"github.com/lovoo/goka"

	"filtermessage/internal/model"
	"filtermessage/internal/streams"
)

var (
	brokers = flag.String("brokers", env("KAFKA_BROKERS", "localhost:9092"), "Kafka bootstrap servers, через запятую")
	mode    = flag.String("mode", "msg", "msg | block | unblock | censor_add | censor_remove")
	sender  = flag.String("from", "u1", "отправитель сообщения или объект блокировки")
	recpt   = flag.String("to", "u2", "получатель сообщения или владелец блок-списка")
	text    = flag.String("text", "hello", "текст сообщения или слово для цензуры")
)

func main() {
	flag.Parse()

	servers := split(*brokers)
	if len(servers) == 0 {
		log.Fatal("не указаны брокеры Kafka")
	}

	switch *mode {
	case "msg":
		emitMessage(servers)
	case "block":
		emitBlockEvent(servers, "block")
	case "unblock":
		emitBlockEvent(servers, "unblock")
	case "censor_add":
		emitCensorEvent(servers, "add")
	case "censor_remove":
		emitCensorEvent(servers, "remove")
	default:
		log.Fatalf("неизвестный режим: %s", *mode)
	}
}

func emitMessage(brokers []string) {
	msg := &model.Message{From: *sender, To: *recpt, Text: *text, Ts: time.Now().UTC()}
	if err := emit(brokers, streams.TopicMessages, msg.To, msg, new(streams.MessageCodec)); err != nil {
		log.Fatalf("не удалось отправить сообщение: %v", err)
	}
	dump(msg)
}

func emitBlockEvent(brokers []string, action string) {
	event := &model.BlockEvent{Owner: *recpt, Target: *sender, Action: action}
	key := event.Owner
	if key == "" {
		key = *recpt
	}
	if err := emit(brokers, streams.TopicBlockedUsers, key, event, new(streams.BlockEventCodec)); err != nil {
		log.Fatalf("не удалось отправить событие блокировки: %v", err)
	}
	dump(event)
}

func emitCensorEvent(brokers []string, action string) {
	event := &model.CensorEvent{Word: *text, Action: action}
	if err := emit(brokers, streams.TopicCensoredWords, streams.WordSetKey(), event, new(streams.CensorEventCodec)); err != nil {
		log.Fatalf("не удалось отправить событие цензуры: %v", err)
	}
	dump(event)
}

func emit(brokers []string, topic goka.Stream, key string, payload interface{}, codec goka.Codec) error {
	emitter, err := goka.NewEmitter(brokers, topic, codec)
	if err != nil {
		return err
	}
	defer emitter.Finish()

	return emitter.EmitSync(key, payload)
}

func dump(v any) {
	b, _ := json.MarshalIndent(v, "", "  ")
	fmt.Println(string(b))
}

func env(k, def string) string {
	if v := os.Getenv(k); v != "" {
		return v
	}
	return def
}

func split(v string) []string {
	parts := strings.Split(v, ",")
	out := make([]string, 0, len(parts))
	for _, part := range parts {
		trimmed := strings.TrimSpace(part)
		if trimmed != "" {
			out = append(out, trimmed)
		}
	}
	return out
}
