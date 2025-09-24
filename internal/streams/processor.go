package streams

import (
	"context"
	"errors"
	"fmt"
	"strings"

	"github.com/lovoo/goka"

	"filtermessage/internal/model"
)

// Service инкапсулирует все потоковые компоненты на базе Goka.
type Service struct {
	filter *goka.Processor
	censor *goka.Processor
	words  *goka.View
}

// NewService инициализирует процессоры фильтрации сообщений и управления цензурой.
func NewService(brokers []string) (*Service, error) {
	joined := strings.Join(brokers, ",")
	if strings.TrimSpace(joined) == "" {
		return nil, errors.New("kafka brokers are required")
	}

	if err := ensureInternalTopics(brokers); err != nil {
		return nil, err
	}

	wordsView, err := goka.NewView(brokers, wordSetTable, new(WordSetCodec))
	if err != nil {
		return nil, fmt.Errorf("create words view: %w", err)
	}

	filterGraph := defineFilterGraph(wordsView)
	filterProc, err := goka.NewProcessor(brokers, filterGraph)
	if err != nil {
		return nil, fmt.Errorf("create filter processor: %w", err)
	}

	censorGraph := defineCensorGraph()
	censorProc, err := goka.NewProcessor(brokers, censorGraph)
	if err != nil {
		return nil, fmt.Errorf("create censor processor: %w", err)
	}

	return &Service{
		filter: filterProc,
		censor: censorProc,
		words:  wordsView,
	}, nil
}

// Run запускает процессоры и блокируется до ошибки или отмены контекста.
func (s *Service) Run(ctx context.Context) error {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()

	errCh := make(chan error, 3)

	go func() { errCh <- s.words.Run(ctx) }()
	go func() { errCh <- s.censor.Run(ctx) }()
	go func() { errCh <- s.filter.Run(ctx) }()

	var runErr error
	for i := 0; i < 3; i++ {
		select {
		case <-ctx.Done():
			runErr = ctx.Err()
		case err := <-errCh:
			if err != nil && !errors.Is(err, context.Canceled) {
				runErr = err
				cancel()
			}
		}
	}

	if errors.Is(runErr, context.Canceled) {
		return nil
	}

	return runErr
}

// Close реализован для совместимости с предыдущим API.
func (s *Service) Close() {}

func defineFilterGraph(words *goka.View) *goka.GroupGraph {
	return goka.DefineGroup(groupFilter,
		goka.Input(TopicBlockedUsers, new(BlockEventCodec), handleBlockEvent),
		goka.Input(TopicMessages, new(MessageCodec), handleMessage(words)),
		goka.Output(TopicFilteredMessages, new(FilteredMessageCodec)),
		goka.Persist(new(BlockStateCodec)),
	)
}

func defineCensorGraph() *goka.GroupGraph {
	return goka.DefineGroup(groupCensor,
		goka.Input(TopicCensoredWords, new(CensorEventCodec), handleCensorEvent),
		goka.Output(TopicCensoredWords, new(CensorEventCodec)),
		goka.Persist(new(WordSetCodec)),
	)
}

func handleBlockEvent(ctx goka.Context, msg interface{}) {
	event, ok := msg.(*model.BlockEvent)
	if !ok || event == nil {
		return
	}

	owner := ctx.Key()
	if owner == "" && event.Owner != "" {
		owner = event.Owner
	}
	if owner == "" {
		return
	}

	target := strings.TrimSpace(event.Target)
	if target == "" {
		return
	}

	action := strings.ToLower(strings.TrimSpace(event.Action))
	if action == "" {
		return
	}

	state, _ := ctx.Value().(*BlockState)
	if state == nil {
		state = newBlockState()
	}

	switch action {
	case "block":
		state.Blocked[target] = true
	case "unblock":
		delete(state.Blocked, target)
	default:
		return
	}

	ctx.SetValue(state)
}

func handleMessage(wordsView *goka.View) func(ctx goka.Context, msg interface{}) {
	return func(ctx goka.Context, msg interface{}) {
		incoming, ok := msg.(*model.Message)
		if !ok || incoming == nil {
			return
		}

		if incoming.To == "" {
			incoming.To = ctx.Key()
		}
		if incoming.To == "" {
			return
		}

		state, _ := ctx.Value().(*BlockState)
		if state == nil {
			state = newBlockState()
		}

		blocked := state.IsBlocked(incoming.From)
		if blocked {
			filtered := buildFilteredMessage(*incoming, "", true, fmt.Sprintf("sender %s blocked", incoming.From))
			ctx.Emit(TopicFilteredMessages, incoming.To, &filtered)
			return
		}

		words := loadWords(wordsView)
		filteredText := maskText(incoming.Text, words)
		filtered := buildFilteredMessage(*incoming, filteredText, false, "")
		ctx.Emit(TopicFilteredMessages, incoming.To, &filtered)
	}
}

func handleCensorEvent(ctx goka.Context, msg interface{}) {
	event, ok := msg.(*model.CensorEvent)
	if !ok || event == nil {
		return
	}

	if key := ctx.Key(); key != "" && key != wordSetKey {
		ctx.Emit(TopicCensoredWords, wordSetKey, event)
		return
	}

	set, _ := ctx.Value().(*WordSet)
	if set == nil {
		set = newWordSet()
	}

	action := strings.ToLower(strings.TrimSpace(event.Action))

	switch action {
	case "add", "block":
		set.Add(event.Word)
	case "remove", "allow":
		set.Remove(event.Word)
	default:
		return
	}

	ctx.SetValue(set)
}

func loadWords(view *goka.View) []string {
	if view == nil {
		return nil
	}

	value, err := view.Get(wordSetKey)
	if err != nil {
		return nil
	}

	set, ok := value.(*WordSet)
	if !ok || set == nil {
		return nil
	}

	return set.List()
}

func ensureInternalTopics(brokers []string) error {
	config := goka.NewTopicManagerConfig()
	config.Table.Replication = 1
	config.Stream.Replication = 1
	config.CreateTopicTimeout = 0

	tm, err := goka.NewTopicManager(brokers, goka.DefaultConfig(), config)
	if err != nil {
		return fmt.Errorf("create topic manager: %w", err)
	}
	defer tm.Close()

	if err := tm.EnsureTableExists(string(goka.GroupTable(groupFilter)), 1); err != nil {
		return fmt.Errorf("ensure filter table: %w", err)
	}
	if err := tm.EnsureTableExists(string(wordSetTable), 1); err != nil {
		return fmt.Errorf("ensure censor table: %w", err)
	}

	streams := []goka.Stream{
		TopicMessages,
		TopicBlockedUsers,
		TopicCensoredWords,
		TopicFilteredMessages,
	}
	for _, stream := range streams {
		if err := tm.EnsureStreamExists(string(stream), 1); err != nil {
			return fmt.Errorf("ensure stream %s: %w", stream, err)
		}
	}

	return nil
}
