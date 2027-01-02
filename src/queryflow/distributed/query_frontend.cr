require "sync"
require "wait_group"
require "./distributed"

module QueryFlow
  module Distributed
    # A single half-open time sub-window `[start_ns, end_ns)` produced by `TimeRangeSplitter`.
    #
    # ```
    # win = QueryFlow::Distributed::TimeWindow.new(0_i64, 3_600_000_000_000_i64)
    # win.immutable?(now_ns: 7_200_000_000_000_i64, safety_lag_ns: 300_000_000_000_i64) # => true
    # ```
    struct TimeWindow
      # Inclusive start timestamp of the window in Unix nanoseconds.
      getter start_ns : Int64

      # Exclusive end timestamp of the window in Unix nanoseconds.
      getter end_ns : Int64

      # Returns `true` when both boundaries fall cleanly on the split interval grid.
      getter? aligned : Bool

      # Creates a half-open `[start_ns, end_ns)` time window.
      def initialize(@start_ns : Int64, @end_ns : Int64, @aligned : Bool = true)
      end

      # Returns `true` when this bucket is strictly older than the cache safety
      # horizon (`now_ns - safety_lag_ns`) and therefore immutable & safe to cache.
      def immutable?(now_ns : Int64, safety_lag_ns : Int64) : Bool
        @end_ns < (now_ns - safety_lag_ns)
      end
    end

    # Splits a long time-range query `[start_ns, end_ns)` into interval-aligned
    # sub-windows (e.g. 1 hour or 1 day) so interior historical buckets share
    # identical cache keys across overlapping queries and execute in parallel.
    #
    # ```
    # windows = QueryFlow::Distributed::TimeRangeSplitter.split(
    #   start_ns: 0_i64,
    #   end_ns: 7_200_000_000_000_i64,
    #   split_interval: 1.hour,
    # )
    # windows.size # => 2
    # ```
    module TimeRangeSplitter
      extend self

      # Splits `[start_ns, end_ns)` into interval-aligned `TimeWindow`s using a `Time::Span` bucket size.
      def split(start_ns : Int64, end_ns : Int64, split_interval : Time::Span) : Array(TimeWindow)
        split(start_ns, end_ns, split_interval.total_nanoseconds.to_i64)
      end

      # Splits `[start_ns, end_ns)` into interval-aligned `TimeWindow`s using a nanosecond bucket size.
      #
      # Raises `ArgumentError` if `split_interval_ns <= 0`. Returns an empty array
      # when `end_ns <= start_ns`.
      def split(start_ns : Int64, end_ns : Int64, split_interval_ns : Int64) : Array(TimeWindow)
        raise ArgumentError.new("split_interval_ns must be > 0, got #{split_interval_ns}") if split_interval_ns <= 0_i64
        return [] of TimeWindow if end_ns <= start_ns

        windows = [] of TimeWindow
        cursor = start_ns

        while cursor < end_ns
          next_aligned = ((cursor // split_interval_ns) + 1_i64) * split_interval_ns
          win_end = next_aligned < end_ns ? next_aligned : end_ns
          is_aligned = (cursor % split_interval_ns == 0_i64) && (win_end % split_interval_ns == 0_i64)
          windows << TimeWindow.new(cursor, win_end, aligned: is_aligned)
          cursor = win_end
        end

        windows
      end
    end

    # Deterministic composite cache key for `QueryResultCache`.
    #
    # Combines tenant scope, normalized query hash, half-open bucket bounds,
    # time column name, and cold-tier inclusion into a pre-hashed value type.
    #
    # ```
    # hash = QueryFlow::Distributed::QueryFrontend.normalize_query_hash("SELECT COUNT(*) FROM logs")
    # key = QueryFlow::Distributed::QueryCacheKey.new("tenant-a", hash, 0_i64, 3_600_000_000_000_i64)
    # ```
    struct QueryCacheKey
      # Tenant identifier isolating cached query results across tenants.
      getter tenant_id : String

      # Deterministic 64-bit hash of the whitespace-normalized SQL template.
      getter normalized_query_hash : UInt64

      # Inclusive start timestamp of the cached sub-window in Unix nanoseconds.
      getter bucket_start_ns : Int64

      # Exclusive end timestamp of the cached sub-window in Unix nanoseconds.
      getter bucket_end_ns : Int64

      # Name of the timestamp column bounded by this sub-window.
      getter time_column : String

      # Whether cold-storage workers were included when producing this cached entry.
      getter? include_cold : Bool
      @cached_hash : UInt64

      # Creates a composite cache key and precomputes its 64-bit hash value.
      def initialize(
        @tenant_id : String,
        @normalized_query_hash : UInt64,
        @bucket_start_ns : Int64,
        @bucket_end_ns : Int64,
        @time_column : String = "ts",
        @include_cold : Bool = false,
      )
        h = @normalized_query_hash
        h = (h ^ @bucket_start_ns.to_u64!) &* 0x9E3779B97F4A7C15_u64
        h = (h ^ @bucket_end_ns.to_u64!) &* 0xBF58476D1CE4E5B9_u64
        h = (h ^ (@include_cold ? 1_u64 : 0_u64)) &* 0x94D049BB133111EB_u64
        @tenant_id.each_byte do |b|
          h ^= b.to_u64
          h &*= 0x100000001b3_u64
        end
        h ^= 0xFF_u64
        @time_column.each_byte do |b|
          h ^= b.to_u64
          h &*= 0x100000001b3_u64
        end
        @cached_hash = h ^ (h >> 31)
      end

      # Returns `true` when all key fields match `other`.
      def ==(other : QueryCacheKey) : Bool
        @cached_hash == other.cached_hash_value &&
          @normalized_query_hash == other.normalized_query_hash &&
          @bucket_start_ns == other.bucket_start_ns &&
          @bucket_end_ns == other.bucket_end_ns &&
          @include_cold == other.include_cold? &&
          @tenant_id == other.tenant_id &&
          @time_column == other.time_column
      end

      # Returns the precomputed 64-bit hash value used for fast equality short-circuiting.
      protected def cached_hash_value : UInt64
        @cached_hash
      end

      # Feeds the precomputed 64-bit hash into `hasher`.
      def hash(hasher)
        @cached_hash.hash(hasher)
      end
    end

    # Thread-safe, byte-bounded LRU cache for immutable historical sub-window
    # query results with deterministic off-GC `RecordBatch#retain` / `#release`
    # ownership and hit/miss/eviction metrics.
    #
    # ```
    # cache = QueryFlow::Distributed::QueryResultCache.new(
    #   max_bytes: 64_i64 * 1024 * 1024,
    #   cache_safety_lag: 5.minutes,
    # )
    # begin
    #   puts "Hit rate: #{cache.hit_rate}"
    # ensure
    #   cache.close
    # end
    # ```
    class QueryResultCache
      # Default maximum cache memory budget in bytes (256 MiB).
      DEFAULT_MAX_BYTES = 256_i64 * 1024 * 1024

      # Default age horizon before a time bucket is considered immutable and cacheable (5 minutes).
      DEFAULT_CACHE_SAFETY_LAG = 5.minutes

      # Intrusive doubly-linked LRU cache node owning retained `Arrow::RecordBatch`es.
      private class CacheEntry
        # Composite cache key identifying this entry.
        getter key : QueryCacheKey
        # Arrow schema of the cached `#batches`.
        getter schema : Arrow::Schema
        # Retained off-GC `Arrow::RecordBatch`es owned by this cache entry.
        getter batches : Array(Arrow::RecordBatch)
        # Estimated byte size accounted against `QueryResultCache#max_bytes`.
        getter byte_size : Int64
        # Previous (less-recently used) node in the intrusive LRU list.
        property prev : CacheEntry? = nil
        # Next (more-recently used) node in the intrusive LRU list.
        property next : CacheEntry? = nil

        # Creates a `CacheEntry` storing retained `batches` with estimated `byte_size`.
        def initialize(
          @key : QueryCacheKey,
          @schema : Arrow::Schema,
          @batches : Array(Arrow::RecordBatch),
          @byte_size : Int64,
        )
        end

        # Releases all retained off-GC `Arrow::RecordBatch`es held by this entry.
        def release : Nil
          @batches.each(&.release)
          @batches.clear
        end
      end

      # Maximum byte budget allowed for cached entries before LRU eviction triggers.
      getter max_bytes : Int64

      # Minimum duration a sub-window's end timestamp must lag behind `now` before caching.
      getter cache_safety_lag : Time::Span

      @mutex = Sync::Mutex.new
      @entries = {} of QueryCacheKey => CacheEntry
      @lru_head : CacheEntry? = nil
      @lru_tail : CacheEntry? = nil
      @current_bytes : Int64 = 0_i64
      @hits = Atomic(Int64).new(0_i64)
      @misses = Atomic(Int64).new(0_i64)
      @evictions = Atomic(Int64).new(0_i64)
      @skipped_mutable = Atomic(Int64).new(0_i64)

      # Creates a byte-bounded LRU `QueryResultCache`.
      #
      # Raises `ArgumentError` if `max_bytes < 0`.
      def initialize(
        @max_bytes : Int64 = DEFAULT_MAX_BYTES,
        @cache_safety_lag : Time::Span = DEFAULT_CACHE_SAFETY_LAG,
      )
        raise ArgumentError.new("max_bytes must be >= 0") if @max_bytes < 0_i64
      end

      # Returns the total number of cache hits recorded via `#get`.
      def hit_count : Int64
        @hits.get(:relaxed)
      end

      # Returns the total number of cache misses recorded via `#get`.
      def miss_count : Int64
        @misses.get(:relaxed)
      end

      # Returns the total number of LRU evictions performed to stay within `#max_bytes`.
      def eviction_count : Int64
        @evictions.get(:relaxed)
      end

      # Returns the number of `#put` calls skipped because the sub-window was still mutable.
      def skipped_mutable_count : Int64
        @skipped_mutable.get(:relaxed)
      end

      # Returns the number of entries currently stored in the cache.
      def entry_count : Int32
        @mutex.synchronize { @entries.size }
      end

      # Returns the estimated total bytes currently held by cached entries.
      def current_bytes : Int64
        @mutex.synchronize { @current_bytes }
      end

      # Returns the cache hit ratio in `0.0..1.0` (or `0.0` if no lookups have occurred).
      def hit_rate : Float64
        h = @hits.get(:relaxed)
        total = h + @misses.get(:relaxed)
        total == 0_i64 ? 0.0 : h.to_f64 / total.to_f64
      end

      # Returns `true` when `bucket_end_ns < now_ns - cache_safety_lag`.
      def cacheable?(bucket_end_ns : Int64, now_ns : Int64 = Time.utc.to_unix_ns.to_i64) : Bool
        lag_ns = @cache_safety_lag.total_nanoseconds.to_i64
        bucket_end_ns < (now_ns - lag_ns)
      end

      # Looks up `key` in the LRU cache. On hit, promotes `key` to MRU in O(1)
      # via intrusive doubly-linked list (no hash deletion/reinsertion) and
      # returns `{schema, retained_batches}` owned by caller (caller must `#release`).
      def get(key : QueryCacheKey) : {Arrow::Schema, Array(Arrow::RecordBatch)}?
        result = @mutex.synchronize do
          if entry = @entries[key]?
            move_to_tail_locked(entry)
            src = entry.batches
            n = src.size
            retained = Array(Arrow::RecordBatch).new(n)
            i = 0
            while i < n
              retained << src.unsafe_fetch(i).retain
              i += 1
            end
            {entry.schema, retained}
          else
            nil
          end
        end

        if result
          @hits.add(1_i64, :relaxed)
        else
          @misses.add(1_i64, :relaxed)
        end
        result
      end

      # Inserts retained copies of `batches` into the cache if `bucket_end_ns`
      # is immutable (`< now_ns - cache_safety_lag`) and `byte_size <= max_bytes`,
      # evicting LRU entries as needed to stay within `max_bytes`.
      # Does NOT take ownership of the caller's references.
      def put(
        key : QueryCacheKey,
        schema : Arrow::Schema,
        batches : Array(Arrow::RecordBatch),
        now_ns : Int64 = Time.utc.to_unix_ns.to_i64,
      ) : Bool
        unless cacheable?(key.bucket_end_ns, now_ns)
          @skipped_mutable.add(1_i64, :relaxed)
          return false
        end

        byte_size = 0_i64
        batches.each { |b| byte_size += ColumnarSpillCodec.estimate_batch_bytes(b) }
        # Account for small fixed metadata overhead for empty-batch entries so
        # unbounded empty entries cannot grow without limit.
        effective_bytes = Math.max(byte_size, 64_i64)
        return false if effective_bytes > @max_bytes

        retained = batches.map(&.retain)
        evicted_list = [] of CacheEntry

        begin
          @mutex.synchronize do
            if old = @entries.delete(key)
              unlink_locked(old)
              @current_bytes -= old.byte_size
              evicted_list << old
            end

            while (@current_bytes + effective_bytes) > @max_bytes && (oldest = @lru_head)
              unlink_locked(oldest)
              @entries.delete(oldest.key)
              @current_bytes -= oldest.byte_size
              @evictions.add(1_i64, :relaxed)
              evicted_list << oldest
            end

            new_entry = CacheEntry.new(key, schema, retained, effective_bytes)
            append_tail_locked(new_entry)
            @entries[key] = new_entry
            @current_bytes += effective_bytes
          end
        rescue ex
          retained.each(&.release)
          raise ex
        ensure
          evicted_list.each(&.release)
        end

        true
      end

      # Evicts and deterministically releases all cached entries belonging to
      # `tenant_id`, returning the number of evicted entries.
      def invalidate_tenant(tenant_id : String) : Int32
        evicted = [] of CacheEntry
        @mutex.synchronize do
          cur = @lru_head
          while cur
            nxt = cur.next
            if cur.key.tenant_id == tenant_id
              unlink_locked(cur)
              @entries.delete(cur.key)
              @current_bytes -= cur.byte_size
              evicted << cur
            end
            cur = nxt
          end
        end
        evicted.each(&.release)
        evicted.size
      end

      # Clears all cached entries and deterministically releases all off-GC batches.
      def clear : Nil
        evicted = @mutex.synchronize do
          list = @entries.values
          @entries.clear
          @lru_head = nil
          @lru_tail = nil
          @current_bytes = 0_i64
          list
        end
        evicted.each(&.release)
      end

      # Closes the cache and releases all retained off-GC `Arrow::RecordBatch`es.
      def close : Nil
        clear
      end

      # Appends `entry` at the MRU tail of the intrusive doubly-linked list (caller holds `@mutex`).
      private def append_tail_locked(entry : CacheEntry) : Nil
        entry.prev = @lru_tail
        entry.next = nil
        if tail = @lru_tail
          tail.next = entry
        else
          @lru_head = entry
        end
        @lru_tail = entry
      end

      # Unlinks `entry` from the intrusive doubly-linked list in O(1) (caller holds `@mutex`).
      private def unlink_locked(entry : CacheEntry) : Nil
        prev_e = entry.prev
        next_e = entry.next
        if prev_e
          prev_e.next = next_e
        else
          @lru_head = next_e
        end
        if next_e
          next_e.prev = prev_e
        else
          @lru_tail = prev_e
        end
        entry.prev = nil
        entry.next = nil
      end

      # Promotes `entry` to the MRU tail of the LRU list in O(1) (caller holds `@mutex`).
      private def move_to_tail_locked(entry : CacheEntry) : Nil
        return if entry.same?(@lru_tail)
        unlink_locked(entry)
        append_tail_locked(entry)
      end
    end

    # Result returned by `QueryFrontend#execute_time_range`.
    #
    # Callers own the returned `#batches` and must invoke `#release` once done
    # to deterministically free off-GC Arrow memory.
    class FrontendQueryResult
      # Output Arrow schema of the merged query result.
      getter schema : Arrow::Schema

      # Merged `Arrow::RecordBatch`es across all executed and cached sub-windows.
      getter batches : Array(Arrow::RecordBatch)

      # Partial-failure warnings collected from workers during sub-window execution.
      getter warnings : Array(DistributedWarning)

      # Ordered list of `TimeWindow` sub-windows evaluated for the query.
      getter windows : Array(TimeWindow)

      # Number of sub-windows served directly from `QueryResultCache`.
      getter cache_hits : Int32

      # Number of sub-windows executed on distributed workers due to cache misses.
      getter cache_misses : Int32

      @released = Atomic(Bool).new(false)

      # Creates a `FrontendQueryResult` wrapping merged batches and cache telemetry.
      def initialize(
        @schema : Arrow::Schema,
        @batches : Array(Arrow::RecordBatch),
        @warnings : Array(DistributedWarning),
        @windows : Array(TimeWindow),
        @cache_hits : Int32,
        @cache_misses : Int32,
      )
      end

      # Returns the total number of rows across all `#batches`.
      def row_count : Int64
        @batches.sum(&.row_count).to_i64
      end

      # Deterministically releases all `#batches` (idempotent and thread-safe).
      def release : Nil
        return if @released.swap(true)
        @batches.each(&.release)
        @batches.clear
      end
    end

    # Query frontend combining `TimeRangeSplitter`, thread-safe LRU
    # `QueryResultCache`, and parallel sub-window execution over
    # `DistributedCoordinator` with exact multi-window result merging.
    #
    # ```
    # frontend = QueryFlow::Distributed::QueryFrontend.new(
    #   coordinator,
    #   split_interval: 1.hour,
    #   max_parallel_splits: 4,
    # )
    # result = frontend.execute_time_range(
    #   "SELECT service, COUNT(*) AS cnt FROM logs GROUP BY service",
    #   start_ns: start_ns,
    #   end_ns: end_ns,
    #   time_column: "ts",
    # )
    # result.release
    # frontend.close
    # ```
    class QueryFrontend
      # Default time bucket width used when splitting time-range queries (1 hour).
      DEFAULT_SPLIT_INTERVAL = 1.hour

      # Default maximum number of sub-window queries executed concurrently.
      DEFAULT_MAX_PARALLEL_SPLITS = 8

      # Underlying distributed coordinator used to execute cache-miss sub-windows.
      getter coordinator : DistributedCoordinator

      # LRU cache storing immutable sub-window results.
      getter cache : QueryResultCache

      # Default bucket duration used by `#execute_time_range` when not overridden.
      getter split_interval : Time::Span

      # Maximum concurrency limit for parallel sub-window execution fibers.
      getter max_parallel_splits : Int32

      @owns_cache : Bool

      # Creates a `QueryFrontend` over `coordinator`.
      #
      # When `cache` is omitted, creates and owns a dedicated `QueryResultCache`
      # configured with `max_cache_bytes` and `cache_safety_lag`.
      # Raises `ArgumentError` if `max_parallel_splits < 1`.
      def initialize(
        @coordinator : DistributedCoordinator,
        cache : QueryResultCache? = nil,
        @split_interval : Time::Span = DEFAULT_SPLIT_INTERVAL,
        @max_parallel_splits : Int32 = DEFAULT_MAX_PARALLEL_SPLITS,
        max_cache_bytes : Int64 = QueryResultCache::DEFAULT_MAX_BYTES,
        cache_safety_lag : Time::Span = QueryResultCache::DEFAULT_CACHE_SAFETY_LAG,
      )
        raise ArgumentError.new("max_parallel_splits must be >= 1") if @max_parallel_splits < 1
        if c = cache
          @cache = c
          @owns_cache = false
        else
          @cache = QueryResultCache.new(max_bytes: max_cache_bytes, cache_safety_lag: cache_safety_lag)
          @owns_cache = true
        end
      end

      # Closes and releases the internal `QueryResultCache` if owned by this frontend.
      def close : Nil
        @cache.close if @owns_cache
      end

      # Normalizes SQL text (collapsing whitespace and stripping outer spaces)
      # and computes a deterministic 64-bit FNV-1a hash for `QueryCacheKey`.
      def self.normalize_query_hash(sql : String) : UInt64
        normalized = sql.strip.gsub(/\s+/, " ")
        h = 0xcbf29ce484222325_u64
        normalized.each_byte do |b|
          h ^= b.to_u64
          h &*= 0x100000001b3_u64
        end
        h
      end

      # Injects `[start_ns, end_ns)` bounds into `sql_template`.
      # Supports explicit `{{start_ns}}` / `{{end_ns}}` placeholders, or
      # automatically adds `time_column >= start_ns AND time_column < end_ns`
      # to the query's `WHERE` clause.
      def self.inject_time_range(
        sql_template : String,
        time_column : String,
        start_ns : Int64,
        end_ns : Int64,
      ) : String
        if sql_template.includes?("{{start_ns}}") || sql_template.includes?("{{end_ns}}")
          return sql_template
            .gsub("{{start_ns}}", start_ns.to_s)
            .gsub("{{end_ns}}", end_ns.to_s)
        end

        pred = "#{time_column} >= #{start_ns} AND #{time_column} < #{end_ns}"
        if span = find_top_level_clause(sql_template, /\bWHERE\b/i)
          insert_pos = span[1]
          "#{sql_template[0...insert_pos]} (#{pred}) AND #{sql_template[insert_pos..]}"
        elsif span = find_top_level_clause(sql_template, /\b(GROUP\s+BY|HAVING|ORDER\s+BY|LIMIT|OFFSET)\b/i)
          insert_pos = span[0]
          "#{sql_template[0...insert_pos]} WHERE #{pred} #{sql_template[insert_pos..]}"
        else
          "#{sql_template} WHERE #{pred}"
        end
      end

      # Locates the byte span `{start, end}` of the first top-level (depth 0, outside quotes)
      # SQL clause matching `pattern`, or `nil` if absent.
      private def self.find_top_level_clause(sql : String, pattern : Regex) : {Int32, Int32}?
        depth = 0
        in_single = false
        in_double = false
        i = 0
        len = sql.bytesize

        while i < len
          b = sql.byte_at(i)
          if in_single
            in_single = false if b == '\''.ord
            i += 1
            next
          elsif in_double
            in_double = false if b == '"'.ord
            i += 1
            next
          end

          case b
          when '\''.ord
            in_single = true
          when '"'.ord
            in_double = true
          when '('.ord
            depth += 1
          when ')'.ord
            depth -= 1 if depth > 0
          else
            if depth == 0
              prev_word = i > 0 && ((c = sql.byte_at(i - 1)) && ((c >= 'a'.ord && c <= 'z'.ord) || (c >= 'A'.ord && c <= 'Z'.ord) || (c >= '0'.ord && c <= '9'.ord) || c == '_'.ord))
              if !prev_word
                if m = pattern.match(sql, i, options: Regex::MatchOptions::ANCHORED)
                  return {m.begin.not_nil!, m.end.not_nil!}
                end
              end
            end
          end
          i += 1
        end
        nil
      end

      # Splits `[start_ns, end_ns)` into aligned sub-windows on `split_interval`,
      # checks `QueryResultCache` per bucket, executes missing sub-windows in
      # parallel across workers (caching immutable historical buckets where
      # `bucket_end_ns < now_ns - cache_safety_lag`), and merges all sub-window
      # results cleanly (including exact Partial->Final merge for aggregates,
      # TopN, GlobalSort, GlobalLimit, and Distinct!).
      def execute_time_range(
        sql_template : String,
        start_ns : Int64,
        end_ns : Int64,
        time_column : String = "ts",
        tenant_id : String = "default",
        pool : Arrow::MemoryPool = Arrow::MemoryPool.default,
        split_interval : Time::Span = @split_interval,
        now_ns : Int64 = Time.utc.to_unix_ns.to_i64,
        include_cold : Bool = false,
        cold_worker_count : Int32? = nil,
        cold_files : Array(String)? = nil,
        session : Session? = nil,
        headers : Hash(String, String)? = nil,
        allow_partial_results : Bool = @coordinator.allow_partial_results?,
      ) : FrontendQueryResult
        windows = TimeRangeSplitter.split(start_ns, end_ns, split_interval)
        query_hash = self.class.normalize_query_hash(sql_template)

        # Plan once on a representative sub-window to determine merge semantics
        # (PartialFinalAggregate vs Sort/TopN/Limit/Distinct vs ScanOnly).
        sample_sql = self.class.inject_time_range(sql_template, time_column, start_ns, end_ns)
        plan_sess = session || discover_session(pool, tenant_id, headers, include_cold, cold_worker_count, cold_files)
        template_logical = plan_sess.sql(sample_sql).build
        template_dist = @coordinator.planner.plan(template_logical)

        if windows.empty?
          return FrontendQueryResult.new(
            template_dist.output_schema,
            [] of Arrow::RecordBatch,
            [] of DistributedWarning,
            windows,
            0,
            0,
          )
        end

        # Window functions (ROW_NUMBER/RANK/running SUM OVER) and SetOps
        # (UNION/INTERSECT/EXCEPT) cannot be safely computed by concatenating
        # independent time sub-windows: execute over the full [start_ns, end_ns)
        # range instead (with full-window caching when immutable).
        if template_dist.stage_kind.distributed_window? || template_dist.stage_kind.distributed_set_op?
          full_win = TimeWindow.new(start_ns, end_ns, aligned: false)
          full_key = QueryCacheKey.new(
            tenant_id,
            query_hash,
            start_ns,
            end_ns,
            time_column: time_column,
            include_cold: include_cold,
          )
          if cached = @cache.get(full_key)
            return FrontendQueryResult.new(
              cached[0],
              cached[1],
              [] of DistributedWarning,
              [full_win],
              1,
              0,
            )
          end

          full_res = @coordinator.execute_distributed_query(
            sample_sql,
            pool: pool,
            session: plan_sess,
            include_cold: include_cold,
            cold_worker_count: cold_worker_count,
            allow_partial_results: allow_partial_results,
            tenant_id: tenant_id,
            headers: headers,
            cold_files: cold_files,
          )
          out_batches = full_res.batches.map(&.retain)
          out_schema = full_res.schema
          out_warns = full_res.warnings.dup
          full_res.release
          @cache.put(full_key, out_schema, out_batches, now_ns: now_ns)
          return FrontendQueryResult.new(
            out_schema,
            out_batches,
            out_warns,
            [full_win],
            0,
            1,
          )
        end

        use_partial_agg = template_dist.stage_kind.partial_final_aggregate?
        use_worker_stage = template_dist.stage_kind.top_n? ||
                           template_dist.stage_kind.global_sort? ||
                           template_dist.stage_kind.global_limit? ||
                           template_dist.stage_kind.distinct?

        # Parallel execution across sub-windows bounded by @max_parallel_splits
        sem = Channel(Nil).new(@max_parallel_splits)
        @max_parallel_splits.times { sem.send(nil) }

        slot_results = Array({Arrow::Schema?, Array(Arrow::RecordBatch), Array(DistributedWarning), Bool, Exception?}).new(windows.size) do
          {nil, [] of Arrow::RecordBatch, [] of DistributedWarning, false, nil}
        end
        wg = WaitGroup.new

        windows.each_with_index do |win, idx|
          cache_key = QueryCacheKey.new(
            tenant_id,
            query_hash,
            win.start_ns,
            win.end_ns,
            time_column: time_column,
            include_cold: include_cold,
          )

          # Fast synchronous cache lookup before spawning a fiber
          if cached = @cache.get(cache_key)
            slot_results[idx] = {cached[0], cached[1], [] of DistributedWarning, true, nil}
            next
          end

          wg.add(1)
          @coordinator.execution_context.spawn do
            sem.receive
            begin
              sub_sql = self.class.inject_time_range(sql_template, time_column, win.start_ns, win.end_ns)
              if use_partial_agg
                sub_plan = @coordinator.planner.plan(plan_sess.sql(sub_sql).build)
                p_sch, p_batches, p_warns = @coordinator.execute_partial_stage(
                  sub_plan,
                  pool: pool,
                  include_cold: include_cold,
                  cold_worker_count: cold_worker_count,
                  allow_partial_results: allow_partial_results,
                  tenant_id: tenant_id,
                  headers: headers,
                  cold_files: cold_files,
                )
                @cache.put(cache_key, p_sch, p_batches, now_ns: now_ns)
                slot_results[idx] = {p_sch, p_batches, p_warns, false, nil}
              elsif use_worker_stage
                sub_plan = @coordinator.planner.plan(plan_sess.sql(sub_sql).build)
                w_sch, w_batches, w_warns = @coordinator.execute_worker_stage(
                  sub_plan,
                  pool: pool,
                  include_cold: include_cold,
                  cold_worker_count: cold_worker_count,
                  allow_partial_results: allow_partial_results,
                  tenant_id: tenant_id,
                  headers: headers,
                  cold_files: cold_files,
                )
                @cache.put(cache_key, w_sch, w_batches, now_ns: now_ns)
                slot_results[idx] = {w_sch, w_batches, w_warns, false, nil}
              else
                sub_res = @coordinator.execute_distributed_query(
                  sub_sql,
                  pool: pool,
                  session: plan_sess,
                  include_cold: include_cold,
                  cold_worker_count: cold_worker_count,
                  allow_partial_results: allow_partial_results,
                  tenant_id: tenant_id,
                  headers: headers,
                  cold_files: cold_files,
                )
                # Transfer ownership of sub_res batches out so cache & merge stay leak-free
                out_batches = sub_res.batches.map(&.retain)
                out_schema = sub_res.schema
                out_warns = sub_res.warnings.dup
                sub_res.release
                @cache.put(cache_key, out_schema, out_batches, now_ns: now_ns)
                slot_results[idx] = {out_schema, out_batches, out_warns, false, nil}
              end
            rescue ex
              slot_results[idx] = {nil, [] of Arrow::RecordBatch, [] of DistributedWarning, false, ex}
            ensure
              sem.send(nil)
              wg.done
            end
          end
        end

        wg.wait

        # Check for errors and aggregate all sub-window batches
        first_err : Exception? = nil
        all_batches = [] of Arrow::RecordBatch
        all_warnings = [] of DistributedWarning
        sub_schema : Arrow::Schema? = nil
        hits = 0
        misses = 0

        slot_results.each do |sch, bs, ws, was_hit, ex|
          if ex
            first_err ||= ex
            bs.each(&.release)
          else
            sub_schema ||= sch
            all_batches.concat(bs)
            all_warnings.concat(ws)
            if was_hit
              hits += 1
            else
              misses += 1
            end
          end
        end

        if err = first_err
          all_batches.each(&.release)
          raise err
        end

        # Merge sub-window outputs cleanly according to query kind.
        # Note: `merge_subwindow_batches` owns releasing `all_batches` in its own
        # `ensure` blocks when consuming them, so we must NOT double-release here
        # (which would cause a UAF on batches still retained in `QueryResultCache`).
        merged_batches = merge_subwindow_batches(template_dist, sub_schema, all_batches, pool)

        FrontendQueryResult.new(
          template_dist.output_schema,
          merged_batches,
          all_warnings,
          windows,
          hits,
          misses,
        )
      end

      # Merges collected sub-window `sub_batches` according to `dist_plan.stage_kind`
      # (running Final aggregation or global Sort/Limit/Distinct when required) and
      # releases consumed intermediate batches.
      private def merge_subwindow_batches(
        dist_plan : DistributedPlan,
        sub_schema : Arrow::Schema?,
        sub_batches : Array(Arrow::RecordBatch),
        pool : Arrow::MemoryPool,
      ) : Array(Arrow::RecordBatch)
        case dist_plan.stage_kind
        when DistributedStageKind::PartialFinalAggregate
          begin
            agg = dist_plan.aggregate_node.not_nil!
            p_schema = sub_schema || PartialAggregateBuilder.partial_schema_for(agg)
            src = Physical::MemorySourceExec.new(p_schema, sub_batches)
            final_exec = PartialAggregateBuilder.build_final(agg, src)
            run_merge_plan(dist_plan.bind_coordinator_plan(final_exec), pool)
          ensure
            sub_batches.each(&.release)
          end
        when DistributedStageKind::TopN,
             DistributedStageKind::GlobalSort,
             DistributedStageKind::GlobalLimit,
             DistributedStageKind::Distinct
          begin
            w_schema = sub_schema || dist_plan.worker_plan.schema
            src = Physical::MemorySourceExec.new(w_schema, sub_batches)
            # Re-apply outer sort/limit/distinct across combined sub-window results
            run_merge_plan(dist_plan.bind_coordinator_plan(src), pool)
          ensure
            sub_batches.each(&.release)
          end
        else
          # ScanOnly / non-re-aggregating queries: preserve sub-window batches in window order
          sub_batches
        end
      end

      # Compiles and executes a coordinator-bound merge `LogicalPlan` to collect final batches.
      private def run_merge_plan(bound_plan : LogicalPlan, pool : Arrow::MemoryPool) : Array(Arrow::RecordBatch)
        runtime = RuntimeEnv.new(memory_pool: pool, execution_context: @coordinator.execution_context)
        sess = Session.new(runtime)
        phys = sess.planner.create_physical_plan(bound_plan, runtime, sess.config)
        phys = sess.physical_optimizer.optimize(phys, PhysicalOptimizerConfig.new(target_partitions: 1))
        if phys.output_partitions > 1
          phys = Physical::CoalescePartitionsExec.new(phys)
        end
        ctx = TaskContext.new(runtime, query_timeout: @coordinator.leg_timeout)
        phys.execute(0, ctx).collect_batches
      end

      # Discovers table schemas from available workers via `ListFlights` to build a planning `Session`.
      private def discover_session(
        pool : Arrow::MemoryPool,
        tenant_id : String,
        headers : Hash(String, String)?,
        include_cold : Bool,
        cold_worker_count : Int32?,
        cold_files : Array(String)?,
      ) : Session
        workers = include_cold || cold_files ? (@coordinator.hot_workers + @coordinator.query_workers).uniq(&.worker_id) : @coordinator.hot_workers
        raise Error.new("QueryFrontend has no available worker endpoints") if workers.empty?

        sess = Session.new(RuntimeEnv.new(memory_pool: pool, execution_context: @coordinator.execution_context))
        hdrs = {} of String => String
        @coordinator.headers.each { |k, v| hdrs[k.downcase] = v }
        hdrs["x-tenant-id"] = tenant_id
        if extra = headers
          extra.each { |k, v| hdrs[k.downcase] = v }
        end

        last_err : Exception? = nil
        workers.each do |ep|
          begin
            flights = @coordinator.client_pool.with_client(ep.host, ep.port) do |client|
              client.list_flights(headers: hdrs)
            end
            flights.each do |fi|
              next if fi.descriptor.path.empty?
              tname = fi.descriptor.path.join(".")
              sch = Arrow::Flight::WireCodec.decode_schema(fi.schema_bytes)
              sess.register_table(tname, SchemaOnlyTable.new(sch))
            end
            return sess
          rescue ex
            last_err = ex
          end
        end
        raise last_err || Error.new("QueryFrontend could not discover schemas from workers")
      end
    end
  end
end
