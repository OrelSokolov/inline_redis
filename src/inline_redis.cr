# inline_redis — Redis-сервер внутри приложения.
#
# RESP2 по TCP (127.0.0.1, эфемерный порт), данные — в памяти, без
# персистентности. Назначение — встроенные очереди: kiq.cr (и прочие
# клиенты с Sidekiq-семантикой) указывают на server.url и не знают, что
# «Redis» живёт в том же процессе. Полный путь очереди работает как с
# настоящим Redis: LPUSH/BRPOP, retry-сеты (ZADD), heartbeat, статистика.
#
# Покрываются только стандартные команды, которыми пользуются kiq.cr и
# его окружение (строки, хэши, сеты, списки с блокирующим BRPOP,
# сортированные множества, TTL) плюс транзакции MULTI/EXEC/DISCARD
# (WATCH/UNWATCH — +OK-заглушки: оптимистичных блокировок нет) — без
# pub/sub и скриптов. Незнакомая команда честно отвечает ERR.
#
# Однопоточность: каждое соединение обслуживается своим файбером, но
# файберы кооперативны — команда не прерывается посередине, поэтому
# хранилищу не нужны блокировки.

require "socket"

module InlineRedis
  VERSION = "0.1.1"

  class Error < Exception
  end

  # ── модель ответа: ровно RESP2 ────────────────────────────────────
  # Int64  → :N            целое
  # String → $bulk         bulk-строка
  # Array  → *N            массив (рекурсивно)
  # Nil    → *-1           nil-массив (BRPOP по таймауту)
  # BulkNil→ $-1           nil-bulk (GET отсутствующего ключа)
  # Status → +OK / +PONG   простой статус
  # Err    → -ERR …        ошибка
  record Status, text : String
  record Err, message : String
  record BulkNil

  alias Reply = Int64 | String | Array(Reply) | Nil | Status | Err | BulkNil

  # ── хранилище в памяти ───────────────────────────────────────────
  class Store
    record ZMember, score : Float64, member : String

    @strings = {} of String => String
    @lists = {} of String => Array(String)
    @hashes = {} of String => Hash(String, String)
    @sets = {} of String => Set(String)
    @zsets = {} of String => Array(ZMember)
    @expires = {} of String => Time

    def clear : Nil
      {@strings, @lists, @hashes, @sets, @zsets, @expires}.each &.clear
    end

    # TTL: просроченный ключ удаляется лениво, прямо при обращении
    def alive?(key : String) : Bool
      if (deadline = @expires[key]?) && deadline <= Time.utc
        drop(key)
        false
      else
        true
      end
    end

    def present?(key : String) : Bool
      return false unless alive?(key)
      @strings.has_key?(key) || @lists.has_key?(key) || @hashes.has_key?(key) ||
        @sets.has_key?(key) || @zsets.has_key?(key)
    end

    def drop(key : String) : Nil
      {@strings, @lists, @hashes, @sets, @zsets, @expires}.each &.delete(key)
    end

    def keys : Array(String)
      keys = [] of String
      {@strings, @lists, @hashes, @sets, @zsets}.each { |h| keys.concat(h.keys) }
      keys.uniq.select { |k| alive?(k) }
    end

    # TTL в секундах: -2 — ключа нет, -1 — бессрочный
    def ttl(key : String) : Int64
      return -2_i64 unless present?(key)
      deadline = @expires[key]?
      return -1_i64 unless deadline
      ((deadline - Time.utc).total_seconds.ceil).clamp(0_i64..).to_i64
    end

    getter strings : Hash(String, String)
    getter lists : Hash(String, Array(String))
    getter hashes : Hash(String, Hash(String, String))
    getter sets : Hash(String, Set(String))
    getter zsets : Hash(String, Array(ZMember))
    getter expires : Hash(String, Time)

    # отсортированная копия zset: порядок Redis — (score, member)
    def zsorted(key : String) : Array(ZMember)
      (zsets[key]? || [] of ZMember).sort_by { |m| {m.score, m.member} }
    end
  end

  # ── сервер ───────────────────────────────────────────────────────
  class Server
    getter host : String
    getter port : Int32
    getter store : Store

    @tcp : TCPServer
    @closed = false

    # сокет открывается сразу — port известен ещё до start
    def initialize(@host : String = "127.0.0.1", @store : Store = Store.new)
      @tcp = TCPServer.new(@host, 0)
      @port = @tcp.local_address.port
    end

    def start : self
      tcp = @tcp
      spawn(name: "inline_redis/accept") do
        loop do
          break if @closed
          begin
            client = tcp.accept? || break
            spawn(name: "inline_redis/conn") { serve(client) }
          rescue IO::Error
            break
          end
        end
      end
      self
    end

    # адрес для клиента (jgaskins/redis): db 0, без пароля —
    # Connection не шлёт ни AUTH, ни SELECT
    def url : String
      "redis://#{host}:#{port}/0"
    end

    def stop : Nil
      @closed = true
      @tcp.close
    end

    def closed? : Bool
      @closed
    end

    # ── цикл соединения ───────────────────────────────────────────

    private def serve(client : TCPSocket) : Nil
      client.sync = false
      # MULTI-режим соединения: nil — вне транзакции, иначе буфер команд
      # этого соединения до EXEC/DISCARD
      queued : Array(Array(String))? = nil
      loop do
        cmd = read_command(client)
        break if cmd.nil?
        name = cmd[0]?.try(&.downcase) || ""
        if (buffer = queued)
          case name
          when "exec"
            # проигрывается без sleep/IO — файбер не переключается,
            # транзакция атомарна для остальных соединений
            reply = buffer.map { |c| execute(c, in_tx: true) }
            queued = nil
          when "discard"
            reply = Status.new("OK")
            queued = nil
          when "multi"
            reply = Err.new("ERR MULTI calls can not be nested")
          else
            buffer << cmd
            reply = Status.new("QUEUED")
          end
        elsif name == "multi"
          queued = [] of Array(String)
          reply = Status.new("OK")
        else
          reply = execute(cmd)
        end
        begin
          write_reply(client, reply)
          client.flush
        rescue IO::Error
          break
        end
      end
    rescue InlineRedis::Error | IO::Error
      # битый протокол/обрыв соединения — закрываем, сервер живёт
    ensure
      client.close rescue nil
    end

    private def read_command(io : IO) : Array(String)?
      marker = io.read_byte
      return nil if marker.nil? # EOF: клиент ушёл
      raise Error.new("expected *N, got #{marker.chr}") unless marker.chr == '*'
      count = read_int_line(io)
      return [] of String if count < 0
      Array(String).new(count) do
        m = io.read_byte
        raise Error.new("expected $len, got #{m.try(&.chr).inspect}") unless m.try(&.chr) == '$'
        len = read_int_line(io)
        len < 0 ? "" : io.read_string(len).tap { io.skip 2 }
      end
    end

    private def read_int_line(io : IO) : Int64
      io.read_line.chomp.to_i64
    rescue
      raise Error.new("malformed integer")
    end

    private def write_reply(io : IO, reply : Reply) : Nil
      case reply
      when Int64   then io << ':' << reply << "\r\n"
      when String  then io << '$' << reply.bytesize << "\r\n" << reply << "\r\n"
      when Array   then io << '*' << reply.size << "\r\n"; reply.each { |r| write_reply(io, r) }
      when Nil     then io << "*-1\r\n"
      when BulkNil then io << "$-1\r\n"
      when Status  then io << '+' << reply.text << "\r\n"
      when Err     then io << '-' << reply.message << "\r\n"
      else              io << "-ERR serialization\r\n"
      end
    end

    # ── диспетчер команд ──────────────────────────────────────────

    def execute(cmd : Array(String), in_tx : Bool = false) : Reply
      name = cmd[0]?.try(&.downcase) || ""
      args = cmd[1..]
      case name
      when "ping"     then args.empty? ? Status.new("PONG") : args.first
      when "echo"     then bulk(args, 1) { |a| a[0] }
      when "select"   then Status.new("OK") # одно пространство имён
      when "auth"     then Status.new("OK")
      when "info"     then "redis_version:7.4.0\r\ninline_redis:#{VERSION}\r\n"
      when "dbsize"   then store.keys.size.to_i64
      when "flushdb"  then store.clear; Status.new("OK")
      when "watch", "unwatch" then Status.new("OK") # заглушки: блокировок нет
      when "exec"     then Err.new("ERR EXEC without MULTI")
      when "discard"  then Err.new("ERR DISCARD without MULTI")
      when "keys"
        pattern = args[0]? || "*"
        r = [] of Reply
        store.keys.select { |k| File.match?(pattern, k) }.each { |k| r << k }
        r
      when "ttl"      then bulk(args, 1) { |a| store.ttl(a[0]) }

      # строки
      when "get"      then bulk(args, 1) { |a| (store.alive?(a[0]) ? store.strings[a[0]]? : nil) || BulkNil.new }
      when "set"      then cmd_set(args)
      when "exists"   then args.count { |k| store.present?(k) }.to_i64
      when "del"      then cmd_del(args)
      when "expire"   then cmd_expire(args)
      when "incrby"   then cmd_incrby(args[0]?, (args[1]? || raise(Error.new("wrong arguments"))).to_i64)
      when "incr"     then cmd_incrby(args[0]?, 1_i64)
      when "decrby"   then cmd_incrby(args[0]?, -((args[1]? || raise(Error.new("wrong arguments"))).to_i64))
      when "mget"
        r = [] of Reply
        args.each { |k| r << ((store.alive?(k) ? store.strings[k]? : nil) || BulkNil.new) }
        r

      # хэши
      when "hget"     then bulk(args, 2) { |a| (h = (store.alive?(a[0]) ? store.hashes[a[0]]? : nil)) ? h[a[1]]? || BulkNil.new : BulkNil.new }
      when "hset"     then cmd_hset(args)
      when "hgetall"  then cmd_hgetall(args)
      when "hincrby"  then cmd_hincrby(args)

      # сеты
      when "sadd"     then cmd_sadd(args)
      when "srem"     then cmd_srem(args)
      when "smembers" then bulk(args, 1) do |a|
        r = [] of Reply
        (store.sets[a[0]]? || Set(String).new).to_a.sort.each { |m| r << m }
        r
      end
      when "scard"    then bulk(args, 1) { |a| (store.sets[a[0]]? || Set(String).new).size.to_i64 }

      # списки
      when "lpush"    then cmd_push(args, left: true)
      when "rpush"    then cmd_push(args, left: false)
      when "lpop", "rpop" then cmd_pop(args, name == "lpop")
      when "llen"     then bulk(args, 1) { |a| (store.lists[a[0]]? || [] of String).size.to_i64 }
      when "lrange"   then cmd_lrange(args)
      when "lrem"     then cmd_lrem(args)
      when "brpop"    then cmd_bpop(args, left: false, in_tx: in_tx)
      when "blpop"    then cmd_bpop(args, left: true, in_tx: in_tx)

      # сортированные множества
      when "zadd"             then cmd_zadd(args)
      when "zcard"            then bulk(args, 1) { |a| (store.zsets[a[0]]? || [] of Store::ZMember).size.to_i64 }
      when "zrange"           then cmd_zrange(args)
      when "zrangebyscore"    then cmd_zrangebyscore(args)
      when "zrem"             then cmd_zrem(args)
      when "zremrangebyscore" then cmd_zremrangebyscore(args)
      when "zremrangebyrank"  then cmd_zremrangebyrank(args)

      else Err.new("ERR unknown command '#{name}'")
      end
    rescue ex : InlineRedis::Error
      Err.new("ERR #{ex.message}")
    rescue ex : ArgumentError
      Err.new("ERR #{ex.message}")
    end

    # arity-проверка: ответ собирается из args ровно нужной длины
    private def bulk(args : Array(String), n : Int32, &) : Reply
      raise Error.new("wrong number of arguments") unless args.size == n
      yield args
    end

    # ── строки ────────────────────────────────────────────────────

    private def cmd_set(args : Array(String)) : Reply
      raise Error.new("wrong number of arguments") unless args.size >= 2
      key, value = args[0], args[1]
      nx = xx = get = keepttl = false
      ex : Time::Span? = nil
      i = 2
      while i < args.size
        case args[i].downcase
        when "nx"      then nx = true
        when "xx"      then xx = true
        when "get"     then get = true
        when "keepttl" then keepttl = true
        when "ex", "px"
          v = args[i + 1]?
          n = v.try(&.to_i64?)
          raise Error.new("syntax error") unless v && n
          ex = args[i].downcase == "ex" ? n.not_nil!.seconds : n.not_nil!.milliseconds
          i += 1
        else raise Error.new("syntax error: #{args[i]}")
        end
        i += 1
      end
      exists = store.present?(key)
      return BulkNil.new if nx && exists
      return BulkNil.new if xx && !exists
      old = store.strings[key]?
      store.strings[key] = value
      store.expires.delete(key) unless keepttl
      store.expires[key] = Time.utc + ex.not_nil! if ex
      get ? (old || BulkNil.new) : Status.new("OK")
    end

    private def cmd_del(args : Array(String)) : Reply
      deleted = 0
      args.each do |k|
        if store.present?(k)
          store.drop(k)
          deleted += 1
        end
      end
      deleted.to_i64
    end

    private def cmd_expire(args : Array(String)) : Reply
      raise Error.new("wrong number of arguments") unless args.size == 2
      seconds = args[1].to_i64
      return 0_i64 unless store.present?(args[0])
      if seconds <= 0
        store.drop(args[0])
      else
        store.expires[args[0]] = Time.utc + seconds.seconds
      end
      1_i64
    end

    private def cmd_incrby(key : String?, n : Int64) : Reply
      raise Error.new("wrong number of arguments") unless key
      raw = store.strings[key]?
      raise Error.new("value is not an integer or out of range") if raw && raw.to_i64?.nil?
      cur = (raw.try(&.to_i64?) || 0_i64) + n
      store.strings[key] = cur.to_s
      cur
    end

    # ── хэши ──────────────────────────────────────────────────────

    private def cmd_hset(args : Array(String)) : Reply
      # HSET key f v [f v …]: key + пары → нечётное число аргументов
      raise Error.new("wrong number of arguments") if args.size < 3 || args.size.even?
      h = store.hashes[args[0]] ||= {} of String => String
      added = 0
      i = 1
      while i < args.size
        added += 1 unless h.has_key?(args[i])
        h[args[i]] = args[i + 1]
        i += 2
      end
      added.to_i64
    end

    private def cmd_hgetall(args : Array(String)) : Reply
      raise Error.new("wrong number of arguments") unless args.size == 1
      h = (store.alive?(args[0]) ? store.hashes[args[0]]? : nil) || {} of String => String
      flat = [] of Reply
      h.to_a.sort.each { |field, value| flat << field << value }
      flat
    end

    private def cmd_hincrby(args : Array(String)) : Reply
      raise Error.new("wrong number of arguments") unless args.size == 3
      key, field, n = args[0], args[1], args[2].to_i64
      h = store.hashes[key] ||= {} of String => String
      raw = h[field]?
      raise Error.new("hash value is not an integer") if raw && raw.to_i64?.nil?
      cur = (raw.try(&.to_i64?) || 0_i64) + n
      h[field] = cur.to_s
      cur
    end

    # ── сеты ──────────────────────────────────────────────────────

    private def cmd_sadd(args : Array(String)) : Reply
      raise Error.new("wrong number of arguments") unless args.size >= 2
      s = store.sets[args[0]] ||= Set(String).new
      added = 0
      args[1..].each do |m|
        unless s.includes?(m)
          s.add(m)
          added += 1
        end
      end
      added.to_i64
    end

    private def cmd_srem(args : Array(String)) : Reply
      raise Error.new("wrong number of arguments") unless args.size >= 2
      s = store.sets[args[0]]?
      return 0_i64 unless s
      removed = 0
      args[1..].each do |m|
        if s.includes?(m)
          s.delete(m)
          removed += 1
        end
      end
      removed.to_i64
    end

    # ── списки ────────────────────────────────────────────────────

    private def cmd_push(args : Array(String), left : Bool) : Reply
      raise Error.new("wrong number of arguments") unless args.size >= 2
      list = store.lists[args[0]] ||= [] of String
      args[1..].each { |v| left ? list.unshift(v) : list.push(v) }
      list.size.to_i64
    end

    private def cmd_pop(args : Array(String), left : Bool) : Reply
      raise Error.new("wrong number of arguments") unless args.size == 1
      list = store.lists[args[0]]?
      return BulkNil.new unless list && store.alive?(args[0]) && !list.empty?
      left ? list.shift : list.pop
    end

    private def cmd_lrange(args : Array(String)) : Reply
      raise Error.new("wrong number of arguments") unless args.size == 3
      list = store.lists[args[0]]? || [] of String
      start, stop = norm_range(list.size, args[1].to_i64, args[2].to_i64)
      r = [] of Reply
      list[start..stop].each { |v| r << v } if start <= stop
      r
    end

    # индексы как в Redis: отрицательные — с конца, stop включительно
    private def norm_range(size : Int32, start : Int64, stop : Int64) : {Int32, Int32}
      return {0, -1} if size == 0
      s = start < 0 ? {start + size, 0}.max : {start, size - 1}.min
      e = stop < 0 ? stop + size : {stop, size - 1}.min
      {s.clamp(0, size - 1).to_i32, e.clamp(0, size - 1).to_i32}
    end

    private def cmd_lrem(args : Array(String)) : Reply
      raise Error.new("wrong number of arguments") unless args.size == 3
      count = args[1].to_i64
      value = args[2]
      list = store.lists[args[0]]?
      return 0_i64 unless list
      removed = 0
      if count >= 0
        list.reject! do |v|
          if v == value && (count == 0 || removed < count)
            removed += 1
            true
          else
            false
          end
        end
      else
        idx = list.size - 1
        while idx >= 0 && removed < count.abs
          if list[idx] == value
            list.delete_at(idx)
            removed += 1
          end
          idx -= 1
        end
      end
      removed.to_i64
    end

    # BRPOP/BLPOP: поллинг 20 мс — очередь in-process, задержка
    # незаметна; timeout = 0 → ждать бесконечно (семантика Redis)
    private def cmd_bpop(args : Array(String), left : Bool, in_tx : Bool = false) : Reply
      raise Error.new("wrong number of arguments") unless args.size >= 2
      keys = args[0..-2]
      timeout = args[-1].to_f64
      # внутри MULTI не блокирует: есть элемент — забрать, нет — nil
      deadline = timeout > 0 && !in_tx ? Time.utc + timeout.seconds : nil
      loop do
        keys.each do |k|
          next unless (list = store.lists[k]?) && store.alive?(k) && !list.empty?
          value = left ? list.shift : list.pop
          pair = [] of Reply
          pair << k << value
          return pair
        end
        break if in_tx || (deadline && Time.utc >= deadline)
        sleep 20.milliseconds
      end
      nil
    end

    # ── сортированные множества ───────────────────────────────────

    private record ScoreBound, value : Float64, exclusive : Bool

    private def parse_bound(s : String) : ScoreBound
      return ScoreBound.new(-Float64::INFINITY, false) if s == "-inf"
      return ScoreBound.new(Float64::INFINITY, false) if s == "+inf" || s == "inf"
      s.starts_with?('(') ? ScoreBound.new(s[1..].to_f64, true)
                          : ScoreBound.new(s.to_f64, false)
    end

    # 3.0 → "3" (как печатает Redis), 3.5 → "3.5"
    private def format_score(score : Float64) : String
      score == score.trunc ? score.to_i64.to_s : score.to_s
    end

    private def cmd_zadd(args : Array(String)) : Reply
      raise Error.new("wrong number of arguments") unless args.size >= 3
      key = args[0]
      rest = args[1..]
      # флаги NX/XX/GT/LT/CH/INCR kiq не шлёт; молча игнорировать их
      # семантику нельзя — отдаём ошибку
      raise Error.new("ZADD flags not supported") if rest.first?.in?("nx", "xx", "gt", "lt", "ch", "incr")
      raise Error.new("odd number of score/member args") unless rest.size.even?
      members = store.zsets[key] ||= [] of Store::ZMember
      added = 0
      i = 0
      while i < rest.size
        member = rest[i + 1]? || raise(Error.new("odd number of score/member args"))
        score = rest[i].to_f64
        if (idx = members.index(&.member.==(member)))
          members[idx] = Store::ZMember.new(score, member)
        else
          members << Store::ZMember.new(score, member)
          added += 1
        end
        i += 2
      end
      added.to_i64
    end

    # ZRANGE key start stop [REV] [WITHSCORES]
    private def cmd_zrange(args : Array(String)) : Reply
      raise Error.new("wrong number of arguments") unless args.size >= 3
      key = args[0]
      withscores = false
      reverse = false
      args[3..].each do |tok|
        case tok.downcase
        when "withscores" then withscores = true
        when "rev"        then reverse = true
        else                   raise Error.new("syntax error: #{tok}")
        end
      end
      members = store.zsorted(key)
      members.reverse! if reverse
      start, stop = norm_range(members.size, args[1].to_i64, args[2].to_i64)
      slice = start > stop ? [] of Store::ZMember : members[start..stop]
      zreply(slice, withscores)
    end

    # ZRANGEBYSCORE key min max [WITHSCORES] [LIMIT offset count]
    private def cmd_zrangebyscore(args : Array(String)) : Reply
      raise Error.new("wrong number of arguments") unless args.size >= 3
      key = args[0]
      min = parse_bound(args[1])
      max = parse_bound(args[2])
      withscores = false
      offset = 0_i64
      count = -1_i64
      i = 3
      while i < args.size
        case args[i].downcase
        when "withscores" then withscores = true
        when "limit"
          offset = (args[i + 1]? || raise(Error.new("syntax error"))).to_i64
          count = (args[i + 2]? || raise(Error.new("syntax error"))).to_i64
          i += 2
        else raise Error.new("syntax error: #{args[i]}")
        end
        i += 1
      end
      selected = store.zsorted(key).select do |m|
        ok_min = min.exclusive ? m.score > min.value : m.score >= min.value
        ok_max = max.exclusive ? m.score < max.value : m.score <= max.value
        ok_min && ok_max
      end
      selected = selected[offset..] if offset > 0
      selected = selected[0, count] if count >= 0
      zreply(selected, withscores)
    end

    private def cmd_zrem(args : Array(String)) : Reply
      raise Error.new("wrong number of arguments") unless args.size >= 2
      members = store.zsets[args[0]]?
      return 0_i64 unless members
      removed = 0
      args[1..].each do |member|
        if (idx = members.index(&.member.==(member)))
          members.delete_at(idx)
          removed += 1
        end
      end
      removed.to_i64
    end

    private def cmd_zremrangebyscore(args : Array(String)) : Reply
      raise Error.new("wrong number of arguments") unless args.size == 3
      min = parse_bound(args[1])
      max = parse_bound(args[2])
      members = store.zsets[args[0]]?
      return 0_i64 unless members
      keep, drop = members.partition do |m|
        ok_min = min.exclusive ? m.score > min.value : m.score >= min.value
        ok_max = max.exclusive ? m.score < max.value : m.score <= max.value
        !(ok_min && ok_max)
      end
      store.zsets[args[0]] = keep
      drop.size.to_i64
    end

    private def cmd_zremrangebyrank(args : Array(String)) : Reply
      raise Error.new("wrong number of arguments") unless args.size == 3
      members = store.zsorted(args[0])
      start, stop = norm_range(members.size, args[1].to_i64, args[2].to_i64)
      if start > stop
        0_i64
      else
        removed = members[start..stop]
        store.zsets[args[0]] = (store.zsets[args[0]]? || [] of Store::ZMember)
          .reject { |m| removed.includes?(m) }
        removed.size.to_i64
      end
    end

    # элементы (и, с WITHSCORES, очки после каждого) — как в Redis
    private def zreply(members : Array(Store::ZMember), withscores : Bool) : Reply
      r = [] of Reply
      members.each do |m|
        r << m.member
        r << format_score(m.score) if withscores
      end
      r
    end
  end
end
