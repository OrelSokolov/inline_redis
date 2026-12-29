# inline_redis

Redis-сервер внутри приложения: RESP2 по TCP, хранилище в памяти, без
персистентности. Создан для встроенных очередей — **kiq.cr** (Sidekiq-
семантика) получает «настоящий» Redis в своём же процессе и одинаково
работает на машине с Redis и без него (телефон, dev-машина без
контейнера): очередь `LPUSH/BRPOP`, retry-сеты `ZADD`, heartbeat,
статистика — весь путь, никаких заглушек.

## Использование

```crystal
require "inline_redis"

server = InlineRedis::Server.new("127.0.0.1").start
url = server.url # "redis://127.0.0.1:<порт>/0" — отдать клиенту/kiq

# любой RESP2-клиент, например jgaskins/redis:
redis = Redis::Client.new(URI.parse(url))
redis.lpush("queue:default", job_json)
```

Kiq подключается подменой адреса до старта лаунчера:

```crystal
config = Kiq.default_configuration
config.redis_url = InlineRedis::Server.new.start.url
launcher = Kiq::Launcher.new(config).run
```

## Покрытие команд

Только то, чем пользуется kiq.cr (плюс базовые): строки
(`GET/SET` c `EX/NX/XX/GET/KEEPTTL`, `EXISTS/DEL/INCRBY/EXPIRE/TTL`),
хэши (`HGET/HSET/HGETALL/HINCRBY`), сеты
(`SADD/SREM/SMEMBERS/SCARD`), списки
(`LPUSH/RPUSH/LPOP/RPOP/LLEN/LRANGE/LREM/BLPOP/BRPOP`), сортированные
множества (`ZADD/ZCARD/ZRANGE/ZRANGEBYSCORE/ZREM/ZREMRANGEBYSCORE/
ZREMRANGEBYRANK`), серверные (`PING/ECHO/INFO/SELECT/AUTH/DBSIZE/
KEYS/FLUSHDB`), транзакции (`MULTI/EXEC/DISCARD` — kiq.cr пишет
batch-атрибуты и dags-стейт через `redis.multi`). Незнакомая команда —
честный `ERR`.

Нет и не будет: pub/sub, скрипты, `SCAN`-итераторы, персистентность
(RDB/AOF) — очередь живёт ровно столько, сколько процесс. Это то же
поведение, что у dev-Redis без настроенных снапшотов.

## Гарантии и ограничения

- **Однопоточность**: соединения обслуживаются файберами, команды не
  прерываются посередине — блокировки не нужны. `BRPOP` ждёт поллингом
  20 мс: для in-process очереди задержка незаметна.
- **Всё в памяти**: перезапуск процесса теряет очередь, retry- и
  dead-сеты. Для встраиваемого сценария (сессия живого приложения)
  это семантика по умолчанию.
- **RESP2**: клиент jgaskins/redis при `redis://host:port/0` не шлёт
  ни `AUTH`, ни `SELECT` — обе команды всё равно отвечают `+OK`.
- **Транзакции без WATCH**: `WATCH/UNWATCH` отвечают `+OK`, но
  оптимистичных блокировок нет — kiq.cr их не шлёт. Ошибка команды
  внутри `EXEC` не отменяет остальные (каждая отвечает своим ответом),
  в отличие от Redis, где ошибка на этапе постановки в очередь отменяет
  всю транзакцию.

## Спеки

```
crystal spec
```

Гоняются реальным клиентом jgaskins/redis против сервера — включая
`BRPOP`-пробуждение из другого файбера и формы вызовов в точности как
в kiq.cr (мульти-члены `SADD`, `limit` у `ZRANGEBYSCORE`, `SET EX NX`
процесс-клинапа).
