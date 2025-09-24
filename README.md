# Потоковая фильтрация сообщений на Kafka

Сервис на Go применяет `github.com/lovoo/goka` для обработки пользовательских сообщений: хранит блок-листы адресатов в group table, поддерживает единый набор запрещённых слов и выдаёт результат цензуры в отдельный топик.

## Архитектура
- `messages` — входящие сообщения (ключ = получатель).
- `blocked_users` — события блокировки/разблокировки (ключ = владелец списка).
- `censored_words` — обновление стоп-слов (ключ неважен, состояние пишется под `__global__`).
- `filtered_messages` — результат работы фильтра.
- `filtermessage-filter-table` — group table с блок-листами.
- `filtermessage-censor-table` — таблица с глобальным набором стоп-слов.

При старте сервис автоматически проверяет наличие всех топиков (при необходимости создаёт их через Goka TopicManager), затем поднимает два процессора: фильтр сообщений и обработчик стоп-слов. Для чтения списка запрещённых слов фильтр использует Goka View, что обеспечивает согласованность данных между несколькими инстансами.

## Запуск через Docker Compose
```bash
docker compose up --build -d
```

### Просмотр результата
В отдельном терминале подпишитесь на итоговый поток:
```bash
docker compose exec kafka \
  kafka-console-consumer --bootstrap-server kafka:9092 \
  --topic filtered_messages --from-beginning
```
### Отправка тестовых событий
В другом терминале используйте утилиту продюсера для отправки различных событий.

#### 1. Базовое сообщение
```bash
docker compose run --rm producer \
  --mode msg --from dima --to ivan --text "hello world"
```
В консюмере появится запись с `blocked=false` и неизменным `filtered_text`.

#### 2. Проверка блокировки
Добавляем dima в блок-лист ivan
```bash
docker compose run --rm producer --mode block --from dima --to ivan
```

Сообщение от dima к ivan теперь помечается как заблокированное
```bash
docker compose run --rm producer \
  --mode msg --from dima --to ivan --text "should be blocked"
```
В потоке `filtered_messages` сообщение будет иметь `blocked=true` и пустой `filtered_text`;

Разблокировка:
```bash
docker compose run --rm producer --mode unblock --from dima --to ivan
```
После разблокировки флаг вернётся к `false`.

#### 3. Проверка цензуры
Добавляем слово "spam" в глобальный стоп-лист
```bash
docker compose run --rm producer --mode censor_add --text spam
```
Сообщение, содержащее "spam", маскируется
```bash
docker compose run --rm producer \
  --mode msg --from dima --to ivan --text "this is spam message"
```
Удаляем слово из стоп-листа
```bash
docker compose run --rm producer --mode censor_remove --text spam
```
После добавления стоп-слова поле `filtered_text` будет содержать `this is **** message`, а `blocked=false`.
