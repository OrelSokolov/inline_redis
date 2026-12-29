require "spec"
require "../src/inline_redis"
require "redis"

# Клиент jgaskins/redis против нашего сервера: спеки гоняют ровно те
# команды и формы вызовов, которые использует kiq.cr (см. integration
# с kiq — в потребителе шарда).
def with_server(&)
  server = InlineRedis::Server.new("127.0.0.1").start
  client = Redis::Client.new(URI.parse(server.url))
  begin
    yield server, client
  ensure
    client.close
    server.stop
  end
end

describe "inline_redis" do
  it "PING/INFO/ECHO/SELECT" do
    with_server do |server, r|
      r.ping.should eq("PONG")
      r.info("server").to_s.should contain("inline_redis")
      r.run({"echo", "hello"}).should eq("hello")
    end
  end

  it "строки: SET/GET/EXISTS/DEL/INCRBY/EXPIRE/TTL" do
    with_server do |server, r|
      r.set("k", "v").should eq("OK")
      r.get("k").should eq("v")
      r.get("missing").should be_nil
      r.exists("k").should eq(1)
      r.exists("missing").should eq(0)
      r.set("k", "v2", nx: true).should be_nil # NX на существующем
      r.get("k").should eq("v")
      r.set("cleanup", "1", ex: 60, nx: true).should eq("OK") # как launcher
      r.incrby("stat:processed", 5).should eq(5)
      r.incrby("stat:processed", 2).should eq(7)
      r.expire("k", 1).should eq(1)
      r.ttl("k").should eq(1)
      r.del("k").should eq(1)
      r.get("k").should be_nil
      r.exists("k").should eq(0)
    end
  end

  it "хэши: HSET/HGET/HGETALL/HINCRBY" do
    with_server do |server, r|
      r.hset("identity", {"info" => "x", "quiet" => "true"}).should eq(2)
      r.hget("identity", "info").should eq("x")
      r.hget("identity", "nope").should be_nil
      r.hgetall("identity").should contain("info")
      r.hset("identity", {"info" => "y"}).should eq(0) # поле уже было
      r.hincrby("stat", "processed", 3).should eq(3)
      r.hincrby("stat", "processed", 4).should eq(7)
    end
  end

  it "сеты: SADD/SREM/SMEMBERS/SCARD (в т.ч. мульти-члены)" do
    with_server do |server, r|
      r.sadd("queues", ["default", "low"]).should eq(2) # как Client#push
      r.sadd("processes", "pid-1").should eq(1)
      r.sadd("queues", ["default"]).should eq(0)
      r.smembers("queues").map(&.to_s).sort.should eq(["default", "low"])
      r.scard("processes").should eq(1)
      r.srem("processes", ["pid-1"]).should eq(1)
      r.scard("processes").should eq(0)
      r.srem("processes", ["pid-1"]).should eq(0)
    end
  end

  it "списки: LPUSH/RPUSH/LLEN/LRANGE/RPOP/LREM" do
    with_server do |server, r|
      r.lpush("queue:default", "job-1").should eq(1)
      r.rpush("queue:default", "job-2").should eq(2)
      r.llen("queue:default").should eq(2)
      r.lrange("queue:default", 0, -1).should eq(["job-1", "job-2"])
      r.lrange("queue:default", -1, -1).should eq(["job-2"])
      r.rpop("queue:default").should eq("job-2")
      r.rpop("queue:default").should eq("job-1")
      r.rpop("queue:default").should be_nil
      # повтор-перепостановка процессора: RPUSH обратно в очередь
      r.rpush("queue:default", "requeued").should eq(1)
      r.lrem("queue:default", 0, "requeued").should eq(1)
      r.llen("queue:default").should eq(0)
    end
  end

  it "BRPOP: отдаёт [key, value], по таймауту — nil" do
    with_server do |server, r|
      r.lpush("queue:work", "job-9")
      r.brpop(["queue:work"], timeout: 1).try(&.map(&.to_s)).should eq(["queue:work", "job-9"])
      t0 = Time.utc
      r.brpop("queue:work", timeout: 0.1).should be_nil
      (Time.utc - t0).total_seconds.should be >= 0.09
      # несколько ключей: приоритет слева направо (как fetch процессора)
      r.rpush("queue:b", "bb")
      r.rpush("queue:a", "aa")
      r.brpop(["queue:a", "queue:b"], timeout: 1).try(&.map(&.to_s)).should eq(["queue:a", "aa"])
    end
  end

  it "BRPOP просыпается на значении, запушенном в другой файбер" do
    with_server do |server, r|
      spawn do
        sleep 50.milliseconds
        r.lpush("queue:late", "payload")
      end
      r.brpop(["queue:late"], timeout: 2).try(&.map(&.to_s)).should eq(["queue:late", "payload"])
    end
  end

  it "zset: ZADD/ZCARD/ZRANGE/ZRANGEBYSCORE/ZREM/ZREMRANGE*" do
    with_server do |server, r|
      r.zadd("schedule", 100.0, "a").should eq(1)
      r.zadd("schedule", 50.0, "b").should eq(1)
      r.zadd("schedule", 75.0, "c").should eq(1)
      r.zadd("schedule", 75.0, "c").should eq(0) # обновление очка
      r.zcard("schedule").should eq(3)
      # порядок (score, member)
      r.zrange("schedule", 0, -1).should eq(["b", "c", "a"])
      r.zrange("schedule", 0, 1).should eq(["b", "c"])
      # poller scheduled-сета: «достал один готовый, остальные потом»
      r.zrangebyscore("schedule", "-inf", 80.0, limit: ["0", "1"]).should eq(["b"])
      r.zrangebyscore("schedule", "-inf", "+inf").should eq(["b", "c", "a"])
      r.zrem("schedule", "b").should eq(1)
      r.zrem("schedule", "b").should eq(0)
      # dead-сет: трим по очкам и по рангу
      r.zadd("dead", 1.0, "d1")
      r.zadd("dead", 2.0, "d2")
      r.zadd("dead", 3.0, "d3")
      r.zremrangebyscore("dead", "-inf", 2.0).should eq(2)
      r.zremrangebyrank("dead", 0, 0).should eq(1)
      r.zcard("dead").should eq(0)
    end
  end

  it "TTL: EXPIRE убивает ключ" do
    with_server do |server, r|
      r.set("gone", "soon")
      r.expire("gone", 1).should eq(1)
      server.store.expires["gone"].should_not be_nil
      # подменяем дедлайн — не ждать секунду в спеке
      server.store.expires["gone"] = Time.utc - 1.second
      r.get("gone").should be_nil
      r.exists("gone").should eq(0)
    end
  end

  it "SET EX истекает (как heartbeat-ключи)" do
    with_server do |server, r|
      r.set("beat", "1", ex: 60).should eq("OK")
      server.store.expires["beat"].should_not be_nil
    end
  end

  it "FLUSHDB/DBSIZE/KEYS" do
    with_server do |server, r|
      r.set("a", "1")
      r.lpush("q", "x")
      r.dbsize.should eq(2)
      r.keys("*").map(&.to_s).sort.should eq(["a", "q"])
      r.flushdb.should eq("OK")
      r.dbsize.should eq(0)
    end
  end

  it "незнакомая команда — ERR (клиент бросает исключение)" do
    with_server do |server, r|
      expect_raises Redis::Error do
        r.run({"nosuchcommand"})
      end
    end
  end

  it "MULTI/EXEC: буфер применяется целиком, ответы — по числу команд" do
    with_server do |server, r|
      # форма вызова в точности как redis.multi в kiq.cr (batch/callback)
      results = r.multi do |tx|
        tx.set("m:1", "a")
        tx.lpush("m:queue", "job")
        tx.hset("m:h", {"f" => "v"})
        tx.incrby("m:stat", 2)
      end
      results = results.not_nil! # EXEC обязан вернуть массив ответов
      results.size.should eq(4)
      r.get("m:1").should eq("a")
      r.llen("m:queue").should eq(1)
      r.hget("m:h", "f").should eq("v")
      r.get("m:stat").should eq("2")
      # повторный MULTI на том же соединении работает
      r.multi do |tx|
        tx.set("m:1", "b")
      end
      r.get("m:1").should eq("b")
    end
  end

  it "DISCARD отбрасывает буфер; EXEC вне MULTI — ERR" do
    with_server do |server, r|
      r.multi do |tx|
        tx.set("m:gone", "x")
        tx.discard
      end
      r.get("m:gone").should be_nil
      expect_raises Redis::Error, /without MULTI/ do
        r.run({"exec"})
      end
    end
  end
end
