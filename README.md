# Mycorrhiza

Mycorrhiza — экспериментальный потоковый прокси для LLM на Java 21, Spring WebFlux и Reactor. Имя отсылает к микоризе: интерфейсу обмена ресурсами между грибом и корнями растения. Это образ для связующего слоя, а не попытка перенести биологический алгоритм в код.

Проект принимает подмножество OpenAI Chat Completions API, выбирает доступный backend, передаёт исходный JSON и пересылает ответ SSE без накопления всего ответа в памяти. Локальное окружение с двумя управляемыми synthetic backend позволяет воспроизводимо проверять очередь, перегрузку, таймауты, отмену и отказ одного узла без внешнего API.

## Что уже работает

- `POST /v1/chat/completions` с `stream=true` и текстовыми `messages`;
- потоковая передача SSE до обязательного маркера `[DONE]`;
- least-in-flight routing с round-robin разрешением ничьей;
- атомарное резервирование per-backend slot;
- ограниченная общая FIFO-очередь и быстрый отказ при перегрузке;
- health probes и одна повторная попытка на другом backend до первого SSE-события;
- единый deadline на очередь и все попытки запроса;
- распространение client cancellation к upstream и освобождение slot;
- локальный open-loop генератор нагрузки с сохранением trace, raw results и SHA-256 manifest;
- read-only dashboard состояния и сохранённых измерений;
- unit- и integration-тесты транспорта, scheduler, cancellation, измерений и UI-логики.

## Быстрый старт

Нужны JDK 21, Bash, `curl` и Node.js 18+ для JS/HTTP-проверок. Gradle устанавливать не нужно: используется wrapper.

```bash
./gradlew test uiTest bootJar
./gradlew lab
```

Команда `lab` запускает proxy на `127.0.0.1:18080` и два synthetic backend на портах `18081` и `18082`. Она владеет только созданными ею процессами; `Ctrl+C` завершает все три. Dashboard доступен по адресу <http://127.0.0.1:18080/>.

В другом терминале можно прочитать один поток:

```bash
./gradlew -q client
```

Проверка уже запущенного окружения делает только GET-запросы и не создаёт inference traffic:

```bash
node scripts/ui-smoke.cjs
```

## Локальное измерение

Генератор работает в open-loop: arrivals запланированы заранее и не ждут завершения предыдущих ответов.

```bash
./gradlew load \
  -Pscenario=normal \
  -Pseed=101 \
  -PdurationSeconds=12 \
  -PbaseRps=1 \
  -PlongFraction=0.25
```

Результат появится в `results/`. Содержимое этой папки намеренно не коммитится. Подробности и правила честного сравнения описаны в [BENCHMARKING.md](BENCHMARKING.md).

## Границы текущей версии

- Это transport/scheduling proxy, а не самостоятельный inference server.
- Поддерживается только описанное выше подмножество Chat Completions; tools, multimodal input и нестриминговые ответы ещё не реализованы.
- Авторизация провайдера, преобразование протоколов и управление секретами ещё не реализованы. Настроенные backend должны принимать совместимый JSON/SSE-контракт.
- Состояние нагрузки локально для одной JVM. Несколько proxy replicas не имеют общего distributed admission budget.
- Retry запрещён после любого SSE-события. Seamless recovery потока после отправки данных клиенту не заявляется.
- Synthetic backend доказывает свойства транспорта и очередей, но не качество ответа, KV-cache и поведение настоящего inference runtime.
- Dashboard только читает состояние и артефакты; control plane и изменение конфигурации через UI отсутствуют.

## Карта репозитория

- `src/main/java/dev/mycorrhiza/proxy` — routing, admission, health и streaming transport;
- `src/main/java/dev/mycorrhiza/fake` — детерминируемый synthetic SSE backend;
- `src/main/java/dev/mycorrhiza/load` — trace, open-loop runner и метрики;
- `src/main/java/dev/mycorrhiza/observability` — counters и read-only evidence API;
- `src/main/resources/static` — локальный dashboard без npm-зависимостей;
- `src/test` — unit- и HTTP integration-тесты;
- `scripts` — безопасный локальный launcher и smoke-проверка.

Архитектурные решения собраны в [ARCHITECTURE.md](ARCHITECTURE.md), а введение в используемый реактивный подход — в [REACTIVE_GUIDE.md](REACTIVE_GUIDE.md).
