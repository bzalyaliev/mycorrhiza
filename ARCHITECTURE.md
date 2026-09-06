# Архитектура Mycorrhiza

## Путь одного запроса

```text
HTTP client
    │ JSON request / SSE response
    ▼
ProxyController
    │ validate, keep original ObjectNode
    ▼
StreamingProxy ── total deadline / retry boundary
    │
    ▼
BackendPool ── health filter ── least-in-flight ── bounded FIFO
    │ Lease owns one backend slot
    ▼
WebClient ── POST /v1/chat/completions ──► configured backend
    ▲                                      │
    └──────────── incremental SSE ◄────────┘
```

`ProxyController` не вызывает `block()`, `collectList()` или ручной `subscribe()`. Он возвращает `Flux<ServerSentEvent<String>>`; Spring подписывается на него в рамках HTTP-запроса. Поэтому закрытие клиентского соединения отменяет ту же цепочку, которая читает upstream.

## Главные инварианты

1. Slot резервируется и освобождается ровно один раз. `BackendPool.Lease` идемпотентен, а `Flux.using` закрывает его при complete, error и cancel.
2. Выбор backend и `active++` выполняются под одним lock. Два запроса не могут забрать последний slot одновременно.
3. Ранее поставленный в очередь запрос не обгоняется новым запросом. Общая очередь строго FIFO.
4. В очередь попадает маленький `Waiter`, а не заблокированный Java thread.
5. Все попытки используют один monotonic deadline. Retry не обнуляет бюджет времени.
6. Retry разрешён только до первого SSE-события и только на другом backend.
7. Нормальный EOF без `[DONE]` считается незавершённым upstream stream.
8. Неизвестные JSON-поля запроса не отбрасываются: после валидации проксируется исходный `ObjectNode`.
9. Блокирующее чтение файлов dashboard вынесено с Netty event-loop в ограниченный scheduler.

## Profiles

`proxy` — основной режим. Он поднимает endpoint клиента, backend pool, health monitor, counters, dashboard и read-only каталог измерений.

`fake` — локальный synthetic backend. Он выдаёт role event, последовательность content events, finish event и `[DONE]` с настраиваемыми задержками. `max_tokens` здесь означает число фрагментов и не моделирует tokenizer.

## Перегрузка

У каждого backend есть явный `maxConcurrent`. Если все подходящие slots заняты, запрос ожидает в общей очереди до `queueTimeout`. Полная очередь даёт HTTP 429; отсутствие здорового подходящего backend — HTTP 503. Общий `maxConcurrentStreams` ограничивает число логических запросов одной JVM, включая ожидающие.

Ограниченная очередь — часть управления SLA: неограниченная очередь превращает перегрузку в растущую latency и потребление памяти. Текущие численные значения — стартовый локальный профиль, а не универсально оптимальные настройки.

## Отказ и retry

Health monitor периодически проверяет отдельный path каждого backend. Ошибка соединения, timeout или HTTP 502/503/504 до первого события может пометить выбранный backend недоступным и вызвать попытку на другом origin. HTTP 429 допускает выбор альтернативы, но не помечает origin сломанным.

После первого SSE retry запрещён: смешивание двух генераций нарушило бы идентификаторы, metadata и смысл потока. Mid-stream failure остаётся видимой клиенту ошибкой/обрывом.

## Точки расширения

- provider adapter: auth, endpoint mapping и различия SSE-протоколов;
- routing policy: отделить оценку кандидатов от атомарного admission;
- request cost estimator: учитывать context/output work, не меняя lifecycle `Lease`;
- distributed capacity: внешний lease/budget для нескольких proxy replicas;
- richer protocol: tools, multimodal messages, usage events и non-streaming path;
- metrics exporter: Micrometer/OpenTelemetry поверх уже определённых событий lifecycle.

Расширение не должно нарушать cancellation, bounded memory и запрет retry после начала ответа.
