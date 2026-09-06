# Reactor в Mycorrhiza

Этот текст объясняет ровно тот реактивный код, который есть в проекте. Для изменения routing policy не обязательно писать всё в реактивном стиле: расчёт score, выбор кандидата и проверки конфигурации могут оставаться обычными синхронными Java-функциями. Reactor нужен на границах, где есть длительное ожидание сети, таймеров и client cancellation.

## `Mono` и `Flux`

`Mono<T>` описывает будущие 0 или 1 значения, `Flux<T>` — будущие 0..N значений. Это не готовые данные и не автоматически запущенные фоновые задачи. Цепочка начинает работу после подписки.

В HTTP handler подписчиком является Spring WebFlux:

```java
return proxy.forward(request);
```

Ручной `subscribe()` здесь был бы ошибкой: он отделил бы upstream-запрос от lifecycle клиентского HTTP-соединения. `block()` занял бы поток Netty, а `collectList()` уничтожил бы streaming, ожидая весь ответ.

## Ленивое создание через `defer`

```java
return Flux.defer(() -> {
    StreamMetrics.Session session = metrics.start();
    return actualStream.doFinally(session::finish);
});
```

Без `defer` session создалась бы при построении recipe, до реального запроса. С `defer` отдельное состояние появляется для каждой подписки.

## Ресурсный scope через `using`

Backend slot — ресурс, аналогичный файлу в `try-with-resources`:

```java
Flux.using(
    () -> new Waiter(...),
    waiter -> acquire(waiter).flatMapMany(lease -> operation.apply(lease)),
    this::cancel,
    true
);
```

Cleanup выполняется при complete, error и cancel. Последний случай особенно важен: пользователь может закрыть соединение посередине generation. `Lease.close()` идемпотентен, поэтому гонка двух сигналов не уменьшит counter дважды.

## Почему очередь не блокирует thread

`Mono.create` адаптирует callback: сегодня slot отсутствует, позже `drain()` вызовет `sink.success(lease)`. Пока запрос ожидает, Java thread свободен. `synchronized` защищает только короткие изменения структуры данных; внутри lock нет сети, сна или ожидания результата.

Это важное различие:

- короткий lock для атомарности допустим;
- `Thread.sleep`, blocking file I/O или `.block()` на event-loop недопустимы;
- задержка моделируется `Mono.delay`, timeout — оператором `timeout`/deadline chain.

## Последовательное преобразование

Synthetic backend использует `concatMap(..., 1)`, чтобы content fragments приходили строго по порядку. `flatMap` с concurrency больше единицы позволил бы внутренним publishers завершаться в другом порядке.

## Ошибка как сигнал

В Reactor timeout, HTTP failure и validation failure идут по error-channel. `onErrorResume` выбирает запасной поток только для явно retryable ошибок. Он не означает «проглотить любую ошибку».

```java
source.onErrorResume(error -> canRetry(error)
    ? attemptOnAnotherBackend()
    : Flux.error(error));
```

В Mycorrhiza retry дополнительно требует, чтобы upstream ещё не выдал ни одного SSE-события и чтобы общий deadline не истёк.

## `doFinally` и cancellation

`doOnComplete` не вызывается при error/cancel. `doFinally` получает любой terminal signal и подходит для counters/cleanup. Однако тяжёлую блокирующую работу в нём выполнять нельзя.

Cancellation идёт сверху вниз:

```text
клиент закрыл HTTP
  → WebFlux отменил response publisher
  → WebClient перестал читать upstream
  → using закрыл Lease
  → doFinally завершил logical session
```

## Где всё же нужен scheduler

Чтение `results/` через `java.nio.file` блокирующее. `EvidenceController` оборачивает его в `Mono.fromCallable(...).subscribeOn(boundedElastic)`. Важно переключить scheduler вокруг самого вызова, а не сначала прочитать файл и затем положить готовое значение в `Mono.just`.

## Практические правила изменения кода

1. Не добавлять `block()`, `subscribe()` или `collectList()` в server request path.
2. Создавать per-request state внутри `defer`.
3. Любой занятый ресурс должен иметь путь освобождения для cancel.
4. Сетевые вызовы не выполнять под `synchronized`.
5. Не путать первый SSE с первым текстовым content fragment.
6. Проверять operators тестами с complete, error, timeout и cancellation.
7. Обычные вычисления оставлять обычными Java-методами — реактивность не должна проникать туда, где нет асинхронной границы.
