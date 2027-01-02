require "base64"
require "json"
require "sync"
require "wait_group"
require "arrow-flight"
require "queryflow-substrait"
require "queryflow-cluster"
require "queryflow-engine"
require "./planner"

module QueryFlow
  # Multi-stage distributed query execution engine layered over Apache Arrow
  # Flight HTTP/2 gRPC transport (`arrow-flight`), Substrait Protobuf plan
  # serialization (`QueryFlow::Substrait`), and SWIM cluster gossip topology
  # (`QueryFlow::Cluster`).
  #
  # ```
  # require "queryflow-distributed"
  #
  # worker = QueryFlow::Distributed::FlightWorkerNode.new("worker-1", QueryFlow::Session.new)
  # worker.start
  #
  # coordinator = QueryFlow::Distributed::DistributedCoordinator.new([worker.endpoint])
  # begin
  #   batches = coordinator.execute_distributed_sql("SELECT 1 + 2 AS total")
  #   batches.each(&.release)
  # ensure
  #   coordinator.close
  #   worker.stop
  # end
  # ```
  module Distributed
    # Strategy for assigning cold storage file splits across a `QueryWorker` fleet.
    enum SplitAssignmentStrategy
      # Maps each file path onto a `Cluster::ConsistentHashRing` for cache-affine placement.
      ConsistentHash
      # Sorts workers and file paths lexicographically and deals files round-robin for count balance.
      RoundRobin
    end

    # Network address and identity of a remote distributed worker node.
    #
    # ```
    # ep = QueryFlow::Distributed::WorkerEndpoint.new("worker-1", "127.0.0.1", 8815)
    # ep.uri # => "grpc://127.0.0.1:8815"
    # ```
    struct WorkerEndpoint
      # Unique logical identifier for the worker node.
      getter worker_id : String

      # Hostname or IP address where the worker's Arrow Flight server listens.
      getter host : String

      # TCP port where the worker's Arrow Flight server listens.
      getter port : Int32

      # Cluster role advertised by the worker (`Ingester`, `QueryWorker`, or `All`).
      getter role : Cluster::NodeRole

      # Creates a `WorkerEndpoint` from explicit worker identity, host, port, and role.
      def initialize(
        @worker_id : String,
        @host : String,
        @port : Int32,
        @role : Cluster::NodeRole = Cluster::NodeRole::All,
      )
      end

      # Builds a `WorkerEndpoint` by parsing `peer.query_addr` from SWIM cluster membership.
      #
      # Raises `Error` if `peer.query_addr` does not contain a valid `host:port`.
      def self.from_peer(peer : Cluster::PeerInfo) : WorkerEndpoint
        cleaned = peer.query_addr.sub(/\Agrpc(?:\+tls)?:\/\//, "")
        colon = cleaned.rindex(':') || raise Error.new("Invalid peer query_addr #{peer.query_addr.inspect}")
        host = cleaned[0...colon]
        port = cleaned[(colon + 1)..].to_i? || raise Error.new("Invalid peer port in #{peer.query_addr.inspect}")
        new(peer.node_id, host, port, peer.role)
      end

      # Returns the `grpc://host:port` URI string for this endpoint.
      def uri : String
        "grpc://#{@host}:#{@port}"
      end

      # Formats this endpoint as `"<worker_id>@<host>:<port>"`.
      def to_s(io : IO) : Nil
        io << @worker_id << '@' << @host << ':' << @port
      end
    end

    # Deterministically assigns a disjoint subset of `cold_files` to each worker
    # in `workers` (ZERO duplicate cold storage scanning across the `QueryWorker`
    # fleet, linear horizontal scaling across N workers).
    #
    # - `SplitAssignmentStrategy::ConsistentHash` (default): maps each file via
    #   `Cluster::ConsistentHashRing` for cache-affine placement across queries.
    # - `SplitAssignmentStrategy::RoundRobin`: sorts workers and files
    #   lexicographically and deals files round-robin for strict count balance.
    #
    # ```
    # splits = QueryFlow::Distributed.assign_cold_splits(
    #   ["s3://bucket/part-0.parquet", "s3://bucket/part-1.parquet"],
    #   [worker1.endpoint, worker2.endpoint],
    #   strategy: QueryFlow::Distributed::SplitAssignmentStrategy::RoundRobin,
    # )
    # ```
    def self.assign_cold_splits(
      cold_files : Array(String),
      workers : Array(WorkerEndpoint),
      strategy : SplitAssignmentStrategy = SplitAssignmentStrategy::ConsistentHash,
    ) : Hash(WorkerEndpoint, Array(String))
      assignments = {} of WorkerEndpoint => Array(String)
      return assignments if workers.empty?

      unique_workers = workers.uniq(&.worker_id).sort_by(&.worker_id)
      unique_workers.each { |w| assignments[w] = [] of String }
      return assignments if cold_files.empty?

      unique_files = cold_files.uniq
      case strategy
      when SplitAssignmentStrategy::ConsistentHash
        by_id = {} of String => WorkerEndpoint
        unique_workers.each { |w| by_id[w.worker_id] = w }
        ring = Cluster::ConsistentHashRing.new(unique_workers.map(&.worker_id))
        unique_files.each do |file|
          if wid = ring.node_for(file)
            if ep = by_id[wid]?
              assignments[ep] << file
            end
          end
        end
      when SplitAssignmentStrategy::RoundRobin
        sorted_files = unique_files.sort
        sorted_files.each_with_index do |file, idx|
          ep = unique_workers[idx % unique_workers.size]
          assignments[ep] << file
        end
      end

      assignments
    end

    # Fiber-local context exposing the `assigned_files` split currently being
    # scanned by a `FlightWorkerService` RPC.
    #
    # ```
    # QueryFlow::Distributed::AssignedFilesContext.with_files(["part-0.parquet"]) do
    #   QueryFlow::Distributed::AssignedFilesContext.current # => ["part-0.parquet"]
    # end
    # ```
    module AssignedFilesContext
      @@mutex = Sync::RWLock.new
      @@by_fiber = {} of UInt64 => Array(String)

      # Returns the list of assigned cold file paths for the current fiber, or `nil` if unrestricted.
      def self.current : Array(String)?
        fid = Fiber.current.object_id
        @@mutex.read { @@by_fiber[fid]? }
      end

      # Executes the block with `files` bound as the current fiber's assigned cold-file split,
      # restoring any previous binding on exit.
      def self.with_files(files : Array(String)?, &)
        return yield if files.nil?
        fid = Fiber.current.object_id
        prev = @@mutex.write do
          old = @@by_fiber[fid]?
          @@by_fiber[fid] = files
          old
        end
        begin
          yield
        ensure
          @@mutex.write do
            if prev
              @@by_fiber[fid] = prev
            else
              @@by_fiber.delete(fid)
            end
          end
        end
      end

      # Executes the block with `files` (converted to an `Array(String)`) bound as
      # the current fiber's assigned cold-file split.
      def self.with_files(files : Set(String)?, &)
        with_files(files.try(&.to_a)) { yield }
      end
    end

    # Optional mixin for cold-storage `TableProvider`s that support restricting
    # scans strictly to the coordinator-assigned disjoint file split (`assigned_files`).
    module SplitFilterableTable
      include TableProvider

      # Returns an `ExecutionPlan` scanning only the specified `files` with
      # optional column `projection`, pushed `filters`, and row `fetch` limit.
      abstract def scan_files(
        files : Array(String),
        projection : Array(Int32)?,
        filters : Array(LogicalExpr),
        fetch : Int64?,
      ) : ExecutionPlan
    end

    # Wrapper `TableProvider` binding a `SplitFilterableTable` directly to a
    # specific `assigned_files` list so even multi-fiber physical plans only scan
    # the worker's assigned split.
    private class SplitBoundTableProvider
      include TableProvider

      # Wrapped `SplitFilterableTable` whose scans are restricted to `#files`.
      getter inner : SplitFilterableTable
      # Disjoint cold-storage file paths bound to this scan provider.
      getter files : Array(String)

      # Wraps `inner` so every `#scan` call restricts reads strictly to `files`.
      def initialize(@inner : SplitFilterableTable, @files : Array(String))
      end

      # Delegates schema lookup to `#inner`.
      def schema : Arrow::Schema
        @inner.schema
      end

      # Delegates boundedness to `#inner`.
      def boundedness : Boundedness
        @inner.boundedness
      end

      # Delegates table statistics lookup to `#inner`.
      def statistics : TableStatistics?
        @inner.statistics
      end

      # Delegates filter pushdown capability checks to `#inner`.
      def supports_filter_pushdown(filters : Array(LogicalExpr)) : Array(FilterPushdown)
        @inner.supports_filter_pushdown(filters)
      end

      # Scans only `#files` via `#inner.scan_files`.
      def scan(
        projection : Array(Int32)?,
        filters : Array(LogicalExpr),
        fetch : Int64?,
      ) : ExecutionPlan
        @inner.scan_files(@files, projection, filters, fetch)
      end
    end

    # In-memory file-sharded cold `TableProvider` mapping logical cold file paths
    # to their `RecordBatch`es. Automatically restricts scans to `assigned_files`
    # when invoked via `scan_files` or inside `AssignedFilesContext.with_files`,
    # and records which files were scanned for observability/verification.
    #
    # ```
    # table = QueryFlow::Distributed::ShardedColdTable.new(schema, {
    #   "cold/part-0.parquet" => [batch0],
    #   "cold/part-1.parquet" => [batch1],
    # })
    # session.register_table("archive", table)
    # ```
    class ShardedColdTable
      include SplitFilterableTable

      # Output Arrow schema shared by all sharded cold file batches.
      getter schema : Arrow::Schema

      # Mapping from logical cold file path to the `Arrow::RecordBatch`es stored for that file.
      getter file_batches : Hash(String, Array(Arrow::RecordBatch))

      @scan_mutex = Sync::Mutex.new
      @scanned_files = [] of String

      # Creates a `ShardedColdTable` backed by `file_batches` matching `schema`.
      def initialize(
        @schema : Arrow::Schema,
        @file_batches : Hash(String, Array(Arrow::RecordBatch)),
      )
      end

      # Returns `Boundedness::Bounded`.
      def boundedness : Boundedness
        Boundedness::Bounded
      end

      # Returns all registered logical cold file paths in this table.
      def file_paths : Array(String)
        @file_batches.keys
      end

      # Returns a snapshot of all file paths scanned since creation or the last `#reset_scanned_files`.
      def scanned_files : Array(String)
        @scan_mutex.synchronize { @scanned_files.dup }
      end

      # Clears the recorded `#scanned_files` audit log.
      def reset_scanned_files : Nil
        @scan_mutex.synchronize { @scanned_files.clear }
      end

      # Scans either the fiber-local `AssignedFilesContext.current` split when set,
      # or all registered `#file_paths` otherwise.
      def scan(
        projection : Array(Int32)?,
        filters : Array(LogicalExpr),
        fetch : Int64?,
      ) : ExecutionPlan
        if assigned = AssignedFilesContext.current
          return scan_files(assigned, projection, filters, fetch)
        end
        scan_files(@file_batches.keys, projection, filters, fetch)
      end

      # Scans only the batches belonging to `files` and records the matched paths in `#scanned_files`.
      def scan_files(
        files : Array(String),
        projection : Array(Int32)?,
        filters : Array(LogicalExpr),
        fetch : Int64?,
      ) : ExecutionPlan
        selected = [] of Arrow::RecordBatch
        matched_paths = [] of String
        files.each do |path|
          if bs = @file_batches[path]?
            matched_paths << path
            selected.concat(bs)
          end
        end
        @scan_mutex.synchronize { @scanned_files.concat(matched_paths) }
        Physical::MemorySourceExec.new(@schema, selected, projection, fetch)
      end

      # Releases all off-GC `Arrow::RecordBatch`es owned by this table.
      def release : Nil
        @file_batches.each_value { |bs| bs.each(&.release) }
        @file_batches.clear
      end
    end

    # Execution mode for `DoAction("execute_stage")` on a distributed worker.
    enum StageMode : Int32
      # Standard SQL or Substrait logical plan execution.
      Normal = 0
      # Stage-1 `AggregateMode::Partial` hash aggregation emitting mergeable accumulator states.
      PartialAggregate = 1
      # Stage-2 `AggregateMode::Final` hash aggregation pulling upstream partial shuffle partitions.
      FinalAggregate = 2
      # Stage-2 hash-partitioned join pulling co-partitioned left and right upstream shuffle streams.
      PartitionedJoin = 3
      # Stage-2 hash-partitioned window execution pulling co-partitioned upstream shuffle streams.
      PartitionedWindow = 4
    end

    # Upstream shuffle partition reference passed to Stage-2 reduce workers
    # during Worker-to-Worker Hash Shuffle execution.
    struct UpstreamShuffleSource
      # Worker identifier of the upstream Stage-1 producer.
      getter worker_id : String

      # Hostname or IP address of the upstream Stage-1 producer.
      getter host : String

      # TCP port of the upstream Stage-1 producer's Flight server.
      getter port : Int32

      # Arrow Flight ticket string identifying the shuffle partition (e.g. `"shuffle:stage-1:0"`).
      getter ticket : String

      # Creates an `UpstreamShuffleSource` pointing at a Stage-1 worker shuffle partition.
      def initialize(@worker_id : String, @host : String, @port : Int32, @ticket : String)
      end

      # Serializes this shuffle source reference to Protobuf wire bytes.
      def to_proto : Bytes
        w = Substrait::ProtoWriter.new
        w.write_string_field(1, @worker_id)
        w.write_string_field(2, @host)
        w.write_int32_field(3, @port, emit_default: true)
        w.write_string_field(4, @ticket)
        w.to_slice
      end

      # Deserializes an `UpstreamShuffleSource` from Protobuf wire bytes.
      def self.from_proto(bytes : Bytes) : UpstreamShuffleSource
        wid = ""
        host = ""
        port = 0
        ticket = ""
        r = Substrait::ProtoReader.new(bytes)
        r.each_field do |fn, wt|
          case fn
          when 1 then wid = r.read_string
          when 2 then host = r.read_string
          when 3 then port = r.read_int32
          when 4 then ticket = r.read_string
          else        r.skip(wt)
          end
        end
        new(wid, host, port, ticket)
      end
    end

    # Structured warning returned in `DistributedQueryResult#warnings` when a
    # partial worker failure or retryable leg timeout occurs under `allow_partial_results`.
    struct DistributedWarning
      # Machine-readable warning code (e.g. `"worker_unavailable"`, `"reducer_unavailable"`).
      getter code : String

      # Human-readable diagnostic description of the warning.
      getter message : String

      # Identifier of the worker node that triggered the warning, if applicable.
      getter worker_id : String?

      # Creates a `DistributedWarning` with diagnostic `code`, `message`, and optional `worker_id`.
      def initialize(@code : String, @message : String, @worker_id : String? = nil)
      end
    end

    # Result of `DistributedCoordinator#execute_distributed_query` carrying the
    # output `Schema`, owned `RecordBatch`es, any partial-failure `warnings`, and
    # the `DistributedPlan` that was executed.
    #
    # ```
    # result = coordinator.execute_distributed_query("SELECT COUNT(*) FROM events")
    # begin
    #   puts "Returned #{result.row_count} rows (partial=#{result.partial?})"
    # ensure
    #   result.release
    # end
    # ```
    class DistributedQueryResult
      # Output `Arrow::Schema` of the query result.
      getter schema : Arrow::Schema

      # Owned output `Arrow::RecordBatch`es; caller must invoke `#release`.
      getter batches : Array(Arrow::RecordBatch)

      # Non-fatal warnings collected when `allow_partial_results` is enabled.
      getter warnings : Array(DistributedWarning)

      # Multi-stage `DistributedPlan` executed to produce this result.
      getter plan : DistributedPlan

      @released = Atomic(Bool).new(false)

      # Creates a `DistributedQueryResult` owning `batches`.
      def initialize(
        @schema : Arrow::Schema,
        @batches : Array(Arrow::RecordBatch),
        @warnings : Array(DistributedWarning),
        @plan : DistributedPlan,
      )
      end

      # Returns `true` if one or more worker legs failed and produced `#warnings`.
      def partial? : Bool
        !@warnings.empty?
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

    # Protobuf-encoded payload for `DoAction("execute_stage")`.
    struct StageRequest
      # Unique stage identifier used to address buffered shuffle partitions.
      getter stage_id : String

      # Optional SQL query text to execute when `#substrait_bytes` is not set.
      getter sql : String?

      # Optional Substrait Protobuf logical plan payload to execute.
      getter substrait_bytes : Bytes?

      # Number of output shuffle partitions to buffer on the worker (`>= 1`).
      getter num_partitions : Int32

      # Column indices used to hash-repartition stage outputs across `#num_partitions`.
      getter hash_key_columns : Array(Int32)

      # Execution mode controlling how the worker evaluates the stage plan.
      getter stage_mode : StageMode

      # Upstream Stage-1 shuffle sources pulled by Stage-2 reducers (`FinalAggregate`, left side of `PartitionedJoin`, `PartitionedWindow`).
      getter upstream_sources : Array(UpstreamShuffleSource)

      # Arrow IPC schema bytes for `#upstream_sources` (partial aggregate, left join input, or window input).
      getter partial_schema_bytes : Bytes?

      # Disjoint cold-storage file paths assigned to this worker for scanning.
      getter assigned_files : Array(String)

      # Whether `#assigned_files` was explicitly bound (even if empty, restricting cold scans to zero files).
      getter? has_assigned_files : Bool

      # Right-side upstream Stage-1 shuffle sources for `StageMode::PartitionedJoin`.
      getter right_upstream_sources : Array(UpstreamShuffleSource)

      # Arrow IPC schema bytes for `#right_upstream_sources` in `StageMode::PartitionedJoin`.
      getter right_schema_bytes : Bytes?

      # Optional time-interval join bound used for `SymmetricHashJoinExec` in `StageMode::PartitionedJoin`.
      getter join_interval : IntervalBound?

      # Creates a `StageRequest` for `DoAction("execute_stage")`.
      def initialize(
        @stage_id : String,
        @sql : String? = nil,
        @substrait_bytes : Bytes? = nil,
        @num_partitions : Int32 = 1,
        @hash_key_columns : Array(Int32) = [] of Int32,
        @stage_mode : StageMode = StageMode::Normal,
        @upstream_sources : Array(UpstreamShuffleSource) = [] of UpstreamShuffleSource,
        @partial_schema_bytes : Bytes? = nil,
        @assigned_files : Array(String) = [] of String,
        @right_upstream_sources : Array(UpstreamShuffleSource) = [] of UpstreamShuffleSource,
        @right_schema_bytes : Bytes? = nil,
        has_assigned_files : Bool? = nil,
        @join_interval : IntervalBound? = nil,
      )
        @has_assigned_files = has_assigned_files.nil? ? !@assigned_files.empty? : has_assigned_files
      end

      # Returns `#assigned_files` when `#has_assigned_files?` is `true`, or `nil` if scans are unrestricted.
      def effective_assigned_files : Array(String)?
        @has_assigned_files ? @assigned_files : nil
      end

      # Returns a copy of this `StageRequest` explicitly bound to `files`.
      def with_assigned_files(files : Array(String)) : StageRequest
        StageRequest.new(
          stage_id: @stage_id,
          sql: @sql,
          substrait_bytes: @substrait_bytes,
          num_partitions: @num_partitions,
          hash_key_columns: @hash_key_columns,
          stage_mode: @stage_mode,
          upstream_sources: @upstream_sources,
          partial_schema_bytes: @partial_schema_bytes,
          assigned_files: files,
          right_upstream_sources: @right_upstream_sources,
          right_schema_bytes: @right_schema_bytes,
          has_assigned_files: true,
          join_interval: @join_interval,
        )
      end

      # Serializes this `StageRequest` to Protobuf wire bytes.
      def to_proto : Bytes
        w = Substrait::ProtoWriter.new
        w.write_string_field(1, @stage_id)
        if s = @sql
          w.write_string_field_always(2, s)
        end
        if sb = @substrait_bytes
          w.write_bytes_field_always(3, sb)
        end
        w.write_int32_field(4, @num_partitions, emit_default: true)
        w.write_packed_int32_field(5, @hash_key_columns) unless @hash_key_columns.empty?
        w.write_int32_field(6, @stage_mode.value) unless @stage_mode.normal?
        @upstream_sources.each do |src|
          w.write_message_field(7, src.to_proto)
        end
        if ps = @partial_schema_bytes
          w.write_bytes_field_always(8, ps)
        end
        @assigned_files.each do |f|
          w.write_string_field_always(9, f)
        end
        @right_upstream_sources.each do |src|
          w.write_message_field(10, src.to_proto)
        end
        if rs = @right_schema_bytes
          w.write_bytes_field_always(11, rs)
        end
        if @has_assigned_files
          w.write_bool_field(12, true)
        end
        if iv = @join_interval
          iw = Substrait::ProtoWriter.new
          iw.write_string_field_always(1, iv.left_time_col)
          iw.write_string_field_always(2, iv.right_time_col)
          iw.write_int64_field(3, iv.lower_ns, emit_default: true)
          iw.write_int64_field(4, iv.upper_ns, emit_default: true)
          w.write_message_field(13, iw.to_slice)
        end
        w.to_slice
      end

      # Deserializes a `StageRequest` from Protobuf wire bytes.
      def self.from_proto(bytes : Bytes) : StageRequest
        stage_id = ""
        sql : String? = nil
        substrait_bytes : Bytes? = nil
        num_partitions = 1
        hash_keys = [] of Int32
        mode = StageMode::Normal
        upstream = [] of UpstreamShuffleSource
        partial_sch : Bytes? = nil
        assigned_files = [] of String
        has_assigned_files = false
        right_upstream = [] of UpstreamShuffleSource
        right_sch : Bytes? = nil
        join_interval : IntervalBound? = nil

        r = Substrait::ProtoReader.new(bytes)
        r.each_field do |fn, wt|
          case fn
          when 1 then stage_id = r.read_string
          when 2 then sql = r.read_string
          when 3 then substrait_bytes = r.read_bytes
          when 4 then num_partitions = r.read_int32
          when 5 then r.read_packed_int32(wt, hash_keys)
          when 6 then mode = StageMode.from_value?(r.read_int32) || StageMode::Normal
          when 7 then upstream << UpstreamShuffleSource.from_proto(r.read_bytes)
          when 8 then partial_sch = r.read_bytes
          when 9
            assigned_files << r.read_string
            has_assigned_files = true
          when 10 then right_upstream << UpstreamShuffleSource.from_proto(r.read_bytes)
          when 11 then right_sch = r.read_bytes
          when 12 then has_assigned_files = r.read_bool
          when 13
            ir = Substrait::ProtoReader.new(r.read_bytes)
            lcol = ""
            rcol = ""
            low = 0_i64
            high = 0_i64
            ir.each_field do |ifn, iwt|
              case ifn
              when 1 then lcol = ir.read_string
              when 2 then rcol = ir.read_string
              when 3 then low = ir.read_int64
              when 4 then high = ir.read_int64
              else        ir.skip(iwt)
              end
            end
            join_interval = IntervalBound.new(lcol, rcol, low, high)
          else r.skip(wt)
          end
        end

        new(
          stage_id: stage_id,
          sql: sql,
          substrait_bytes: substrait_bytes,
          num_partitions: Math.max(1, num_partitions),
          hash_key_columns: hash_keys,
          stage_mode: mode,
          upstream_sources: upstream,
          partial_schema_bytes: partial_sch,
          assigned_files: assigned_files,
          right_upstream_sources: right_upstream,
          right_schema_bytes: right_sch,
          has_assigned_files: has_assigned_files,
          join_interval: join_interval,
        )
      end
    end

    # Buffered (in-memory + disk-spilled) shuffle output for a single executed
    # stage on a worker node, tracked with a monotonic timestamp for TTL cleanup
    # and reader refcounting so spill files are cleaned up safely on eviction.
    private class ShuffleStage
      # Arrow schema of batches buffered across all partitions of this stage.
      getter schema : Arrow::Schema
      # Per-partition lists of in-memory `Arrow::RecordBatch`es awaiting `DoGet`.
      getter partitions : Array(Array(Arrow::RecordBatch))
      # Per-partition lists of disk-spilled `SpillFile` handles when shuffle memory budget was exceeded.
      getter spill_files : Array(Array(SpillFile))
      # Optional `DiskManager` owning cleanup of `#spill_files`.
      getter disk_manager : DiskManager?
      # Monotonic creation timestamp of this stage.
      getter created_at : Time::Instant
      # Monotonic timestamp of the most recent read access, used for TTL eviction.
      property last_accessed : Time::Instant

      @state_mutex = Sync::Mutex.new
      @active_readers = 0
      @release_requested = false
      @released = false

      # Creates a `ShuffleStage` owning in-memory `partitions` and optional `spill_files`.
      def initialize(
        @schema : Arrow::Schema,
        @partitions : Array(Array(Arrow::RecordBatch)),
        @spill_files : Array(Array(SpillFile)) = Array(Array(SpillFile)).new(@partitions.size) { [] of SpillFile },
        @disk_manager : DiskManager? = nil,
        @created_at : Time::Instant = Time.instant,
      )
        @last_accessed = @created_at
      end

      # Updates `#last_accessed` to the current monotonic instant.
      def touch : Nil
        @last_accessed = Time.instant
      end

      # Returns `true` when elapsed time since `#last_accessed` meets or exceeds `ttl`.
      def expired?(ttl : Time::Span, now : Time::Instant = Time.instant) : Bool
        (now - @last_accessed) >= ttl
      end

      # Returns `true` if any partition in this stage spilled batches to disk.
      def spilled? : Bool
        @spill_files.any? { |sf| !sf.empty? }
      end

      # Increments the active spill-reader refcount, returning `false` if release has already begun.
      def retain_reader : Bool
        @state_mutex.synchronize do
          return false if @released || @release_requested
          @active_readers += 1
          true
        end
      end

      # Decrements the active spill-reader refcount and finalizes resources if deferred release was requested.
      def release_reader : Nil
        should_finalize = @state_mutex.synchronize do
          @active_readers -= 1 if @active_readers > 0
          if @release_requested && @active_readers == 0 && !@released
            @released = true
            true
          else
            false
          end
        end
        finalize_resources if should_finalize
      end

      # Marks this stage for release and immediately frees resources once no active readers remain.
      def release : Nil
        should_finalize = @state_mutex.synchronize do
          @release_requested = true
          if @active_readers == 0 && !@released
            @released = true
            true
          else
            false
          end
        end
        finalize_resources if should_finalize
      end

      # Releases all buffered in-memory batches and deletes any disk spill files.
      private def finalize_resources : Nil
        @partitions.each do |part|
          part.each(&.release)
          part.clear
        end
        if dm = @disk_manager
          @spill_files.each do |spills|
            spills.each do |sf|
              dm.delete_spill(sf) rescue nil
            end
            spills.clear
          end
        else
          @spill_files.each(&.clear)
        end
      end
    end

    # Arrow Flight service running on each distributed worker node.
    #
    # Supports:
    # - `DoAction("execute_stage")`: runs SQL or Substrait Protobuf `LogicalPlan`
    #   in `StageMode::Normal`, `PartialAggregate`, `FinalAggregate`,
    #   `PartitionedJoin`, or `PartitionedWindow`, optionally filters cold scans
    #   strictly to `req.assigned_files`, hash-repartitions output across
    #   `0...num_partitions`, spills large shuffle buffers to disk via
    #   `DiskManager` + `ColumnarSpillCodec` when `shuffle_memory_budget` is
    #   exceeded, and tracks TTL auto-cleanup.
    # - `DoAction("clear_stage")`: deterministically releases all shuffle batches
    #   and deletes spilled shuffle files for `stage_id`.
    # - `DoAction("clear_broadcast")`: deregisters and releases a broadcast table.
    # - `DoAction("health")`: returns `"ok"`.
    # - `DoGet("shuffle:<stage_id>:<partition_id>")`: streams stored shuffle
    #   partition batches (including streaming from disk spill files!).
    # - `DoGet("files:<json_array>\0<inner>")` / `DoGet("sql:...")` /
    #   `DoGet("substrait:...")`: executes a query directly (restricted to
    #   `assigned_files` when present) and streams batches live.
    class FlightWorkerService
      include Arrow::Flight::FlightService

      # Default time-to-live for buffered shuffle stages before automatic eviction (5 minutes).
      DEFAULT_STAGE_TTL = 5.minutes

      # Reserved table name prefix used for temporary broadcast-join tables registered via `DoPut`.
      BROADCAST_PREFIX = "__broadcast_"

      # Local `QueryFlow::Session` backing SQL/Substrait execution and table registration.
      getter session : Session

      # Logical identifier of this worker node.
      getter worker_id : String

      # Advertised Arrow Flight location URI returned in `FlightInfo` endpoints.
      property location_uri : String

      # Expiration duration after last access before a buffered shuffle stage is reaped.
      getter stage_ttl : Time::Span

      # Connection pool used by Stage-2 reducer stages to pull upstream shuffle partitions.
      getter client_pool : Arrow::Flight::FlightClientPool

      # Optional `DiskManager` used to spill oversized shuffle buffers to disk.
      getter disk_manager : DiskManager?

      # Optional byte threshold above which in-memory shuffle buffers spill to `#disk_manager`.
      getter shuffle_memory_budget : Int64?

      @shuffle_mutex = Sync::Mutex.new
      @shuffle_stages = {} of String => ShuffleStage
      @ingested_tables = [] of MemoryTable
      @broadcast_tables = {} of String => MemoryTable
      @owns_pool : Bool
      @shuffle_spilled_bytes = Atomic(Int64).new(0_i64)
      @shuffle_spill_files_count = Atomic(Int64).new(0_i64)

      # Creates a `FlightWorkerService` serving `session` under `worker_id`.
      def initialize(
        @session : Session,
        @worker_id : String = "worker-0",
        @location_uri : String = "grpc://127.0.0.1:8815",
        @stage_ttl : Time::Span = DEFAULT_STAGE_TTL,
        client_pool : Arrow::Flight::FlightClientPool? = nil,
        @disk_manager : DiskManager? = nil,
        @shuffle_memory_budget : Int64? = nil,
      )
        @disk_manager ||= @session.runtime_env.disk_manager
        if cp = client_pool
          @client_pool = cp
          @owns_pool = false
        else
          @client_pool = Arrow::Flight::FlightClientPool.new
          @owns_pool = true
        end
      end

      # Returns the cumulative number of shuffle bytes spilled to disk by this worker.
      def shuffle_spilled_bytes : Int64
        @shuffle_spilled_bytes.get
      end

      # Returns the cumulative number of shuffle spill files written to disk by this worker.
      def shuffle_spill_files_count : Int64
        @shuffle_spill_files_count.get
      end

      # Resolves a `FlightDescriptor` (SQL/Substrait command or table path) into `FlightInfo` with schema and endpoint ticket.
      def get_flight_info(descriptor : Arrow::Flight::FlightDescriptor) : Arrow::Flight::FlightInfo
        plan, ticket_bytes = case descriptor.type
                             when .cmd?
                               raw = descriptor.cmd
                               if raw.size >= 10 && String.new(raw[0, 10]) == "substrait:"
                                 sub_plan = decode_substrait_payload(raw[10..])
                                 {sub_plan, raw}
                               else
                                 sql = String.new(raw)
                                 {@session.sql(sql).build, "sql:#{sql}".to_slice}
                               end
                             when .path?
                               tname = descriptor.path.join(".")
                               {@session.table(tname).build, "table:#{tname}".to_slice}
                             else
                               raise Error.new("FlightDescriptor must specify CMD or PATH")
                             end

        schema_bytes = Arrow::Flight::WireCodec.encode_schema(plan.schema)
        ep = Arrow::Flight::FlightEndpoint.new(
          Arrow::Flight::Ticket.new(ticket_bytes),
          [Arrow::Flight::Location.new(@location_uri)]
        )
        Arrow::Flight::FlightInfo.new(schema_bytes, descriptor, [ep])
      end

      # Lists `FlightInfo` descriptors for all non-broadcast tables registered in `#session`'s default schema.
      def list_flights(criteria : Arrow::Flight::Criteria) : Array(Arrow::Flight::FlightInfo)
        default_sch = @session.default_catalog.schema?(@session.default_schema_name)
        return [] of Arrow::Flight::FlightInfo unless default_sch

        default_sch.table_names.sort!.compact_map do |tname|
          next nil if tname.starts_with?(BROADCAST_PREFIX)
          get_flight_info(Arrow::Flight::FlightDescriptor.for_path([tname]))
        end
      end

      # Streams batches for a Flight `ticket` (supporting `files:`, `shuffle:`, `substrait:`, `sql:`, and `table:` prefixes).
      def do_get(ticket : Arrow::Flight::Ticket) : RecordBatchStream
        raw = ticket.ticket

        assigned_files : Array(String)? = nil
        if has_prefix?(raw, "files:")
          sep_idx = raw.index(0_u8)
          if sep_idx
            files_json = String.new(raw[6...sep_idx])
            assigned_files = Array(String).from_json(files_json)
            raw = raw[(sep_idx + 1)..]
          end
        end

        if has_prefix?(raw, "shuffle:")
          return stream_shuffle_partition(String.new(raw[8..]))
        end

        cancel = Arrow::Flight::RequestContext.current.try(&.cancellation) || CancellationToken.new
        exec_with_assigned(assigned_files) do
          plan : LogicalPlan = if has_prefix?(raw, "substrait:")
            decode_substrait_payload(raw[10..])
          elsif has_prefix?(raw, "sql:")
            @session.sql(String.new(raw[4..])).build
          elsif has_prefix?(raw, "table:")
            @session.table(String.new(raw[6..])).build
          else
            @session.sql(String.new(raw)).build
          end

          plan = bind_assigned_files(plan, assigned_files) if assigned_files
          @session.execute_stream(plan, cancel)
        end
      end

      # Registers uploaded Arrow batches into `#session` as an ingested or temporary broadcast table.
      def do_put(
        descriptor : Arrow::Flight::FlightDescriptor,
        schema : Arrow::Schema,
        batches : Array(Arrow::RecordBatch),
      ) : Arrow::Flight::PutResult
        table_name = descriptor.path.empty? ? "flight_put" : descriptor.path.join(".")
        total_rows = batches.sum(&.row_count).to_i64
        tbl = @session.register_batches(table_name, schema, batches)
        @shuffle_mutex.synchronize do
          if table_name.starts_with?(BROADCAST_PREFIX)
            if old = @broadcast_tables.delete(table_name)
              old.release
            end
            @broadcast_tables[table_name] = tbl
          else
            @ingested_tables << tbl
          end
        end
        Arrow::Flight::PutResult.new("rows=#{total_rows}".to_slice)
      end

      # Dispatches custom worker actions (`health`, `execute_stage`, `clear_stage`, `clear_broadcast`).
      def do_action(action : Arrow::Flight::Action) : Array(Arrow::Flight::ActionResult)
        case action.type
        when "health"
          [Arrow::Flight::ActionResult.new("ok".to_slice)]
        when "execute_stage"
          execute_stage_action(action.body)
        when "clear_stage"
          clear_stage_action(String.new(action.body))
        when "clear_broadcast"
          clear_broadcast_action(String.new(action.body))
        else
          raise UnsupportedError.new("Unknown distributed worker action: #{action.type.inspect}")
        end
      end

      # Evicts and deterministically releases all shuffle stages (and deletes
      # any associated disk spill files) that have exceeded `stage_ttl`.
      def reap_expired_stages : Int32
        expired = [] of ShuffleStage
        now = Time.instant
        @shuffle_mutex.synchronize do
          keys = [] of String
          @shuffle_stages.each do |k, st|
            keys << k if st.expired?(@stage_ttl, now)
          end
          keys.each do |k|
            if st = @shuffle_stages.delete(k)
              expired << st
            end
          end
        end
        expired.each(&.release)
        expired.size
      end

      # Returns the number of currently buffered shuffle stages (after reaping expired ones).
      def active_stage_count : Int32
        reap_expired_stages
        @shuffle_mutex.synchronize { @shuffle_stages.size }
      end

      # Deterministically releases all buffered shuffle batches, spilled files,
      # broadcast/ingested tables, and pooled clients.
      def release_all : Nil
        @shuffle_mutex.synchronize do
          @shuffle_stages.each_value(&.release)
          @shuffle_stages.clear
          @broadcast_tables.each do |name, tbl|
            @session.default_catalog.schema?(@session.default_schema_name).try(&.deregister_table(name))
            tbl.release
          end
          @broadcast_tables.clear
          @ingested_tables.each(&.release)
          @ingested_tables.clear
        end
        @client_pool.close if @owns_pool
      end

      # Handles `DoAction("execute_stage")`, running the stage plan, hash-repartitioning, spilling if needed, and buffering outputs.
      private def execute_stage_action(body : Bytes) : Array(Arrow::Flight::ActionResult)
        reap_expired_stages
        req = StageRequest.from_proto(body)
        raise Error.new("execute_stage requires a non-empty stage_id") if req.stage_id.empty?

        plan = if sb = req.substrait_bytes
                 Substrait.from_bytes(sb, @session)
               elsif sql = req.sql
                 @session.sql(sql).build
               else
                 raise Error.new("execute_stage requires either sql or substrait_bytes")
               end

        assigned = req.effective_assigned_files
        plan = bind_assigned_files(plan, assigned) if assigned

        num_parts = Math.max(1, req.num_partitions)
        buckets = Array(Array(Arrow::RecordBatch)).new(num_parts) { [] of Arrow::RecordBatch }
        spill_buckets = Array(Array(SpillFile)).new(num_parts) { [] of SpillFile }
        pool = @session.memory_pool
        dm = @disk_manager
        budget = @shuffle_memory_budget
        buffered_bytes = 0_i64

        stream = exec_with_assigned(assigned) do
          execute_stage_stream(req, plan)
        end
        out_schema = stream.schema
        rr = 0

        begin
          stream.each_batch do |batch|
            if batch.empty?
              batch.release
              next
            end

            if num_parts == 1
              buffered_bytes += ColumnarSpillCodec.estimate_batch_bytes(batch)
              buckets[0] << batch
            elsif !req.hash_key_columns.empty?
              begin
                buffered_bytes += hash_repartition_batch(batch, req.hash_key_columns, num_parts, buckets, pool)
              ensure
                batch.release
              end
            else
              buffered_bytes += ColumnarSpillCodec.estimate_batch_bytes(batch)
              buckets[rr % num_parts] << batch
              rr += 1
            end

            # Spill buffered shuffle partitions to disk when exceeding shuffle_memory_budget!
            if dm && budget && buffered_bytes >= budget
              spill_all_buckets!(buckets, spill_buckets, dm, pool)
              buffered_bytes = 0_i64
            end
          end
        rescue ex
          buckets.each { |part| part.each(&.release) }
          if dm
            spill_buckets.each do |spills|
              spills.each { |sf| dm.delete_spill(sf) rescue nil }
            end
          end
          raise ex
        end

        stage = ShuffleStage.new(out_schema, buckets, spill_buckets, dm)
        @shuffle_mutex.synchronize do
          if old = @shuffle_stages.delete(req.stage_id)
            old.release
          end
          @shuffle_stages[req.stage_id] = stage
        end

        [Arrow::Flight::ActionResult.new(Arrow::Flight::WireCodec.encode_schema(out_schema))]
      end

      # Spills all non-empty in-memory partition `buckets` to disk via `dm` and releases their RAM buffers.
      private def spill_all_buckets!(
        buckets : Array(Array(Arrow::RecordBatch)),
        spill_buckets : Array(Array(SpillFile)),
        dm : DiskManager,
        pool : Arrow::MemoryPool,
      ) : Nil
        buckets.each_with_index do |part, p_idx|
          next if part.empty?
          sf = dm.spill_batches(part, pool)
          spill_buckets[p_idx] << sf
          @shuffle_spilled_bytes.add(sf.bytes_written)
          @shuffle_spill_files_count.add(1_i64)
          part.each(&.release)
          part.clear
        end
      end

      # Executes the block with `assigned` bound in fiber-local `AssignedFilesContext`.
      private def exec_with_assigned(assigned : Array(String)?, &)
        AssignedFilesContext.with_files(assigned) { yield }
      end

      # Rewrites `SplitFilterableTable` scans in `node` to bind directly to `files`.
      private def bind_assigned_files(node : LogicalPlan, files : Array(String)) : LogicalPlan
        if node.is_a?(Plan::TableScan)
          prov = node.provider
          if prov.is_a?(SplitFilterableTable)
            bound = SplitBoundTableProvider.new(prov, files)
            return Plan::TableScan.new(node.table_name, bound, node.projection, node.filters, node.fetch)
          end
          return node
        end
        kids = node.children
        return node if kids.empty?
        new_kids = kids.map { |c| bind_assigned_files(c, files) }
        node.with_new_children(new_kids)
      end

      # Extracts the root `Plan::Aggregate` (and optional wrapping `Plan::Projection`) from `plan`.
      private def extract_aggregate_root(plan : LogicalPlan) : {Plan::Aggregate, Plan::Projection?}
        case plan
        when Plan::Aggregate
          {plan, nil}
        when Plan::Projection
          if plan.input.is_a?(Plan::Aggregate)
            {plan.input.as(Plan::Aggregate), plan}
          else
            raise Error.new("Expected Plan::Aggregate root, got Projection(#{plan.input.class})")
          end
        else
          raise Error.new("Expected Plan::Aggregate root, got #{plan.class}")
        end
      end

      # Extracts the root `Plan::Join` (optionally wrapped in a `Plan::Projection`) from `plan`.
      private def extract_join_root(plan : LogicalPlan) : Plan::Join
        case plan
        when Plan::Join
          plan
        when Plan::Projection
          if plan.input.is_a?(Plan::Join)
            plan.input.as(Plan::Join)
          else
            raise Error.new("Expected Plan::Join root, got Projection(#{plan.input.class})")
          end
        else
          raise Error.new("Expected Plan::Join root, got #{plan.class}")
        end
      end

      # Extracts the root `Plan::Window` (optionally wrapped in a `Plan::Projection`) from `plan`.
      private def extract_window_root(plan : LogicalPlan) : Plan::Window
        case plan
        when Plan::Window
          plan
        when Plan::Projection
          if plan.input.is_a?(Plan::Window)
            plan.input.as(Plan::Window)
          else
            raise Error.new("Expected Plan::Window root, got Projection(#{plan.input.class})")
          end
        else
          raise Error.new("Expected Plan::Window root, got #{plan.class}")
        end
      end

      # Builds and starts the `RecordBatchStream` for `req` according to `req.stage_mode`.
      private def execute_stage_stream(req : StageRequest, plan : LogicalPlan) : RecordBatchStream
        cancel = Arrow::Flight::RequestContext.current.try(&.cancellation) || CancellationToken.new
        case req.stage_mode
        when StageMode::PartialAggregate
          agg, _ = extract_aggregate_root(plan)
          child_exec = @session.create_physical_plan(agg.input)
          if child_exec.output_partitions > 1
            child_exec = Physical::CoalescePartitionsExec.new(child_exec)
          end
          partial_exec = PartialAggregateBuilder.build_partial(agg, child_exec)
          partial_exec.execute(0, build_task_context(cancel))
        when StageMode::FinalAggregate
          agg, root_proj = extract_aggregate_root(plan)
          ps_bytes = req.partial_schema_bytes ||
                     raise Error.new("StageMode::FinalAggregate requires partial_schema_bytes")
          partial_schema = Arrow::Flight::WireCodec.decode_schema(ps_bytes)
          sources = req.upstream_sources.map do |us|
            {WorkerEndpoint.new(us.worker_id, us.host, us.port), Arrow::Flight::Ticket.new(us.ticket)}
          end
          fwd_headers = forward_auth_headers
          exchange = FlightExchangeExec.new(
            partial_schema,
            sources,
            client_pool: @client_pool,
            headers: fwd_headers,
          )
          final_exec : ExecutionPlan = PartialAggregateBuilder.build_final(agg, exchange)
          if rp = root_proj
            in_sch = final_exec.schema
            exprs = rp.exprs.map { |e| PhysicalExprCompiler.compile(e, in_sch) }
            final_exec = Physical::ProjectionExec.new(final_exec, exprs, rp.schema)
          end
          final_exec.execute(0, build_task_context(cancel))
        when StageMode::PartitionedJoin
          join = extract_join_root(plan)
          ls_bytes = req.partial_schema_bytes ||
                     raise Error.new("StageMode::PartitionedJoin requires partial_schema_bytes (left schema)")
          rs_bytes = req.right_schema_bytes ||
                     raise Error.new("StageMode::PartitionedJoin requires right_schema_bytes (right schema)")
          left_schema = Arrow::Flight::WireCodec.decode_schema(ls_bytes)
          right_schema = Arrow::Flight::WireCodec.decode_schema(rs_bytes)
          fwd_headers = forward_auth_headers

          left_sources = req.upstream_sources.map do |us|
            {WorkerEndpoint.new(us.worker_id, us.host, us.port), Arrow::Flight::Ticket.new(us.ticket)}
          end
          right_sources = req.right_upstream_sources.map do |us|
            {WorkerEndpoint.new(us.worker_id, us.host, us.port), Arrow::Flight::Ticket.new(us.ticket)}
          end

          left_ex = FlightExchangeExec.new(left_schema, left_sources, client_pool: @client_pool, headers: fwd_headers)
          right_ex = FlightExchangeExec.new(right_schema, right_sources, client_pool: @client_pool, headers: fwd_headers)

          left_keys = join.on.map { |lk, _| left_schema.index_of(lk) }
          right_keys = join.on.map { |_, rk| right_schema.index_of(rk) }

          effective_interval = req.join_interval || join.interval
          join_exec : ExecutionPlan = if effective_interval
            unless join.join_type.inner?
              raise UnsupportedError.new("SymmetricHashJoinExec currently supports Inner joins, got #{join.join_type}")
            end
            Physical::SymmetricHashJoinExec.new(
              left_ex,
              right_ex,
              left_keys,
              right_keys,
              join.schema,
              effective_interval,
            )
          else
            Physical::HashJoinExec.new(
              left_ex,
              right_ex,
              left_keys,
              right_keys,
              join.join_type,
              join.schema,
              filter: Physical::JoinFilter.for(join, left_schema, right_schema),
            )
          end
          join_exec.execute(0, build_task_context(cancel))
        when StageMode::PartitionedWindow
          win = extract_window_root(plan)
          in_bytes = req.partial_schema_bytes ||
                     raise Error.new("StageMode::PartitionedWindow requires partial_schema_bytes (window input schema)")
          in_schema = Arrow::Flight::WireCodec.decode_schema(in_bytes)
          fwd_headers = forward_auth_headers
          sources = req.upstream_sources.map do |us|
            {WorkerEndpoint.new(us.worker_id, us.host, us.port), Arrow::Flight::Ticket.new(us.ticket)}
          end
          exchange = FlightExchangeExec.new(in_schema, sources, client_pool: @client_pool, headers: fwd_headers)
          bound_scan = Plan::TableScan.new("__window_input", BoundExecutionTable.new(exchange))
          bound_win = Plan::Window.new(bound_scan, win.window_exprs)
          win_exec = @session.planner.create_physical_plan(bound_win, @session.runtime_env, @session.config)
          win_exec.execute(0, build_task_context(cancel))
        else
          @session.execute_stream(plan, cancel)
        end
      end

      # Constructs a `TaskContext` carrying session limits, spill config, and request `cancel` token.
      private def build_task_context(cancel : CancellationToken) : TaskContext
        TaskContext.new(
          @session.runtime_env,
          cancel,
          max_groups: @session.config.max_groups,
          query_timeout: @session.config.query_timeout,
          disk_manager: @disk_manager || @session.runtime_env.disk_manager,
          spill_memory_budget: @session.config.spill_memory_budget || @session.runtime_env.spill_memory_budget,
        )
      end

      # Extracts `authorization` and `x-tenant-id` headers from the active Flight `RequestContext` for upstream RPC forwarding.
      private def forward_auth_headers : Hash(String, String)?
        req_ctx = Arrow::Flight::RequestContext.current
        return nil unless req_ctx
        out = {} of String => String
        if auth = req_ctx.headers["authorization"]?
          out["authorization"] = auth
        end
        if tid = req_ctx.tenant_id
          out["x-tenant-id"] = tid
        end
        out.empty? ? nil : out
      end

      # Handles `DoAction("clear_stage")`, removing and releasing buffered shuffle state for `stage_id`.
      private def clear_stage_action(stage_id : String) : Array(Arrow::Flight::ActionResult)
        removed = @shuffle_mutex.synchronize { @shuffle_stages.delete(stage_id) }
        removed.try(&.release)
        [Arrow::Flight::ActionResult.new("cleared".to_slice)]
      end

      # Handles `DoAction("clear_broadcast")`, deregistering and releasing broadcast table `table_name`.
      private def clear_broadcast_action(table_name : String) : Array(Arrow::Flight::ActionResult)
        tbl = @shuffle_mutex.synchronize do
          @session.default_catalog.schema?(@session.default_schema_name).try(&.deregister_table(table_name))
          @broadcast_tables.delete(table_name)
        end
        tbl.try(&.release)
        [Arrow::Flight::ActionResult.new("cleared".to_slice)]
      end

      # Opens a `RecordBatchStream` for shuffle ticket `<stage_id>:<partition_id>` (in-memory or disk-spilled).
      private def stream_shuffle_partition(spec : String) : RecordBatchStream
        reap_expired_stages
        sep = spec.rindex(':') || raise Error.new("Malformed shuffle ticket #{spec.inspect}; expected <stage_id>:<partition_id>")
        stage_id = spec[0...sep]
        part_id = spec[(sep + 1)..].to_i? || raise Error.new("Invalid shuffle partition id in #{spec.inspect}")

        schema, retained_batches, spills, dm, stage_ref = @shuffle_mutex.synchronize do
          stage = @shuffle_stages[stage_id]? || raise Error.new("Shuffle stage #{stage_id.inspect} not found on worker #{@worker_id}")
          stage.touch
          if part_id < 0 || part_id >= stage.partitions.size
            raise IndexOutOfBoundsError.new("Shuffle partition #{part_id} out of range 0...#{stage.partitions.size}")
          end
          part_spills = stage.spill_files[part_id]
          if part_spills.empty?
            snapshot = stage.partitions[part_id].map(&.retain)
            {stage.schema, snapshot, [] of SpillFile, nil.as(DiskManager?), nil.as(ShuffleStage?)}
          else
            raise Error.new("Shuffle stage #{stage_id.inspect} is being released") unless stage.retain_reader
            snapshot = stage.partitions[part_id].map(&.retain)
            {stage.schema, snapshot, part_spills.dup, stage.disk_manager, stage.as(ShuffleStage?)}
          end
        end

        if spills.empty?
          ShufflePartitionStream.new(schema, retained_batches)
        else
          SpilledShufflePartitionStream.new(
            schema,
            spills,
            retained_batches,
            dm.not_nil!,
            @session.memory_pool,
            stage_ref.not_nil!,
          )
        end
      end

      # Hash-repartitions `raw_batch` on `key_indices` across `num_partitions` output `buckets` and returns added byte size.
      private def hash_repartition_batch(
        raw_batch : Arrow::RecordBatch,
        key_indices : Array(Int32),
        num_partitions : Int32,
        buckets : Array(Array(Arrow::RecordBatch)),
        pool : Arrow::MemoryPool,
      ) : Int64
        added_bytes = 0_i64
        dense = raw_batch.filtered? ? Arrow::Kernels.compact(raw_batch, pool) : raw_batch.retain
        key_cols = Array(Arrow::ColumnArray).new(key_indices.size)

        begin
          key_indices.each do |col_idx|
            col = dense[col_idx]
            if col.is_a?(Arrow::ConstantArray)
              key_cols << QueryFlow.materialize_if_constant(col, pool)
            else
              key_cols << col.retain
            end
          end

          encoded = Arrow::RowEncoder.encode(key_cols, dense.row_count, pool)
          begin
            row_buckets = Array(Array(UInt32)).new(num_partitions) { [] of UInt32 }
            dense.row_count.times do |r|
              ptr = encoded.row_ptr(r)
              len = encoded.row_len(r)
              h = Arrow::RowEncoder.hash_bytes(ptr, len)
              p = (h % num_partitions.to_u64).to_i32
              row_buckets[p] << r.to_u32
            end

            num_partitions.times do |p|
              rows = row_buckets[p]
              next if rows.empty?
              sel = Arrow::SelectionVector.from_indices(rows, pool: pool)
              begin
                out_cols = Array(Arrow::ColumnArray).new(dense.column_count)
                begin
                  dense.columns.each { |c| out_cols << Arrow::Kernels.take(c, sel, pool) }
                  out_ops = dense.ops.try { |o| Arrow::Kernels.take_primitive(o, sel, pool) }
                  part_batch = Arrow::RecordBatch.new(dense.schema, out_cols, rows.size, nil, out_ops)
                  added_bytes += ColumnarSpillCodec.estimate_batch_bytes(part_batch)
                  buckets[p] << part_batch
                rescue ex
                  out_cols.each(&.release)
                  raise ex
                end
              ensure
                sel.release
              end
            end
          ensure
            encoded.release
          end
        ensure
          key_cols.each(&.release)
          dense.release
        end
        added_bytes
      end

      # Decodes raw or Base64-encoded Substrait Protobuf bytes into a `LogicalPlan`.
      private def decode_substrait_payload(payload : Bytes) : LogicalPlan
        begin
          Substrait.from_bytes(payload, @session)
        rescue raw_err : Error
          begin
            decoded = Base64.decode(String.new(payload))
            Substrait.from_bytes(decoded, @session)
          rescue
            raise raw_err
          end
        end
      end

      # Returns `true` when `bytes` begins with the ASCII byte sequence `prefix`.
      private def has_prefix?(bytes : Bytes, prefix : String) : Bool
        ps = prefix.to_slice
        return false if bytes.size < ps.size
        bytes[0, ps.size] == ps
      end

      # Streams retained shuffle batches and releases any unread batches on `#close`.
      private class ShufflePartitionStream < RecordBatchStream
        # Output Arrow schema of the shuffle partition.
        getter schema : Arrow::Schema

        @batches : Array(Arrow::RecordBatch)
        @index = 0
        @wm_sent = false
        @closed = false

        # Creates a stream over retained shuffle `batches`.
        def initialize(@schema : Arrow::Schema, @batches : Array(Arrow::RecordBatch))
        end

        # Returns the next buffered `Arrow::RecordBatch`, `Watermark::MAX`, or `EndOfStream`.
        def next_message : StreamMessage
          return EndOfStream.new if @closed

          if @index < @batches.size
            batch = @batches[@index]
            @index += 1
            return batch
          end

          unless @wm_sent
            @wm_sent = true
            return Watermark::MAX
          end

          @closed = true
          EndOfStream.new
        end

        # Releases any unread retained batches and closes the stream.
        def close : Nil
          return if @closed
          @closed = true
          while @index < @batches.size
            @batches[@index].release
            @index += 1
          end
        end
      end

      # Incrementally streams batches from disk-spilled `SpillFile`s (via
      # `DiskManager#open_spill_reader`) followed by any remaining in-memory tail
      # batches, releasing the reader refcount on `#close`.
      private class SpilledShufflePartitionStream < RecordBatchStream
        # Output Arrow schema of the spilled shuffle partition.
        getter schema : Arrow::Schema

        @spills : Array(SpillFile)
        @spill_idx = 0
        @reader : SpillReader? = nil
        @tail_batches : Array(Arrow::RecordBatch)
        @tail_idx = 0
        @disk : DiskManager
        @pool : Arrow::MemoryPool
        @stage : ShuffleStage
        @wm_sent = false
        @closed = false

        # Creates a stream reading `spills` from `disk` followed by in-memory `tail_batches`.
        def initialize(
          @schema : Arrow::Schema,
          @spills : Array(SpillFile),
          @tail_batches : Array(Arrow::RecordBatch),
          @disk : DiskManager,
          @pool : Arrow::MemoryPool,
          @stage : ShuffleStage,
        )
        end

        # Streams the next spilled or tail `Arrow::RecordBatch`, `Watermark::MAX`, or `EndOfStream`.
        def next_message : StreamMessage
          return EndOfStream.new if @closed

          # 1. Stream spilled batches one at a time from disk
          loop do
            if r = @reader
              if batch = r.next_batch
                return batch
              end
              r.close
              @reader = nil
            end

            if @spill_idx < @spills.size
              sf = @spills[@spill_idx]
              @spill_idx += 1
              @reader = @disk.open_spill_reader(sf, @schema, @pool)
              next
            end
            break
          end

          # 2. Emit any remaining in-memory tail batches
          if @tail_idx < @tail_batches.size
            batch = @tail_batches[@tail_idx]
            @tail_idx += 1
            return batch
          end

          unless @wm_sent
            @wm_sent = true
            return Watermark::MAX
          end

          close
          EndOfStream.new
        end

        # Closes any open `SpillReader`, releases unread tail batches, and decrements the stage reader refcount.
        def close : Nil
          return if @closed
          @closed = true
          @reader.try(&.close)
          @reader = nil
          while @tail_idx < @tail_batches.size
            @tail_batches[@tail_idx].release
            @tail_idx += 1
          end
          @stage.release_reader
        end
      end
    end

    # Self-contained distributed worker node hosting a `FlightWorkerService`
    # over an Arrow Flight HTTP/2 gRPC `FlightServer`, with a background
    # shuffle-stage TTL reaper fiber and optional disk-backed shuffle spilling.
    #
    # ```
    # worker = QueryFlow::Distributed::FlightWorkerNode.new("worker-1", QueryFlow::Session.new)
    # worker.start
    # puts "Listening on #{worker.endpoint}"
    # worker.stop
    # ```
    class FlightWorkerNode
      # Logical identifier of this worker node.
      getter worker_id : String

      # Local `QueryFlow::Session` serving tables and queries on this worker.
      getter session : Session

      # Underlying `FlightWorkerService` handling Arrow Flight RPCs.
      getter service : FlightWorkerService

      # Embedded Arrow Flight HTTP/2 gRPC server instance.
      getter server : Arrow::Flight::FlightServer

      # Cluster role advertised by this worker (`Ingester`, `QueryWorker`, or `All`).
      getter role : Cluster::NodeRole

      # Polling interval for the background shuffle-stage TTL reaper fiber.
      getter reap_interval : Time::Span

      @reaper_running = Atomic(Bool).new(false)
      @reaper_stop = Channel(Nil).new(1)
      @reaper_done = Channel(Nil).new(1)

      # Creates a `FlightWorkerNode` bound to `host:port` (pass `port: 0` for an ephemeral port).
      def initialize(
        @worker_id : String,
        @session : Session = Session.new,
        host : String = "127.0.0.1",
        port : Int32 = 0,
        exec_ctx : Fiber::ExecutionContext? = nil,
        @role : Cluster::NodeRole = Cluster::NodeRole::All,
        stage_ttl : Time::Span = FlightWorkerService::DEFAULT_STAGE_TTL,
        @reap_interval : Time::Span = 30.seconds,
        tls_context : OpenSSL::SSL::Context::Server? = nil,
        auth_handler : Proc(Hash(String, String), Bool)? = nil,
        auth_context_handler : Proc(Hash(String, String), Arrow::Flight::AuthContext?)? = nil,
        disk_manager : DiskManager? = nil,
        shuffle_memory_budget : Int64? = nil,
      )
        ctx = exec_ctx || @session.runtime_env.execution_context
        @service = FlightWorkerService.new(
          @session,
          @worker_id,
          "grpc://#{host}:#{port}",
          stage_ttl: stage_ttl,
          disk_manager: disk_manager,
          shuffle_memory_budget: shuffle_memory_budget,
        )
        @server = Arrow::Flight::FlightServer.new(
          @service,
          host: host,
          port: port,
          pool: @session.memory_pool,
          exec_ctx: ctx,
          tls_context: tls_context,
          auth_handler: auth_handler,
          auth_context_handler: auth_context_handler,
        )
        @service.location_uri = @server.uri
      end

      # Starts the Arrow Flight server and background shuffle-stage TTL reaper fiber.
      def start : Nil
        @server.start
        start_reaper
      end

      # Stops the TTL reaper, shuts down the Flight server, and releases all buffered worker resources.
      def stop : Nil
        stop_reaper
        @server.stop
        @service.release_all
      end

      # Returns the bound hostname or IP address of the Flight server.
      def host : String
        @server.host
      end

      # Returns the bound TCP port of the Flight server.
      def port : Int32
        @server.port
      end

      # Returns a `WorkerEndpoint` addressing this running worker node.
      def endpoint : WorkerEndpoint
        WorkerEndpoint.new(@worker_id, @server.host, @server.port, @role)
      end

      # Spawns the background fiber that periodically evicts expired shuffle stages.
      private def start_reaper : Nil
        return if @reap_interval <= Time::Span::ZERO
        return if @reaper_running.swap(true)

        spawn(name: "shuffle-reaper-#{@worker_id}") do
          begin
            while @reaper_running.get
              select
              when @reaper_stop.receive?
                break
              when timeout(@reap_interval)
                break unless @reaper_running.get
                @service.reap_expired_stages
              end
            end
          ensure
            @reaper_running.set(false)
            @reaper_done.send(nil) rescue nil
          end
        end
      end

      # Signals the background shuffle-stage reaper fiber to stop and waits briefly for shutdown.
      private def stop_reaper : Nil
        was_running = @reaper_running.swap(false)
        @reaper_stop.close unless @reaper_stop.closed?
        if was_running
          select
          when @reaper_done.receive?
          when timeout(500.milliseconds)
          end
        end
      end
    end

    # Distributed physical `ExecutionPlan` operator that pulls partitions
    # concurrently from multiple remote `WorkerEndpoint`s over Arrow Flight in
    # parallel fibers (using pooled `FlightClientPool` when provided) and streams
    # merged `RecordBatch`es into downstream local operators (`HashAggregateExec`,
    # `SortExec`, `LimitExec`, etc.).
    #
    # ```
    # exchange = QueryFlow::Distributed::FlightExchangeExec.for_ticket(
    #   schema,
    #   [worker1.endpoint, worker2.endpoint],
    #   Arrow::Flight::Ticket.new("sql:SELECT * FROM events"),
    # )
    # batches = exchange.execute(0, ctx).collect_batches
    # batches.each(&.release)
    # ```
    class FlightExchangeExec < ExecutionPlan
      # Output `Arrow::Schema` emitted by this exchange (after applying `#projection`).
      getter schema : Arrow::Schema

      # Remote `{WorkerEndpoint, Arrow::Flight::Ticket}` sources fetched concurrently.
      getter sources : Array({WorkerEndpoint, Arrow::Flight::Ticket})

      # Optional column projection indices applied to incoming batches.
      getter projection : Array(Int32)?

      # Optional shared `Arrow::Flight::FlightClientPool` for persistent HTTP/2 connections.
      getter client_pool : Arrow::Flight::FlightClientPool?

      # Optional gRPC metadata headers forwarded on each `DoGet` request.
      getter headers : Hash(String, String)?

      # Maximum number of retries per worker leg before failing (or warning).
      getter max_retries : Int32

      # Returns `true` when failing worker legs emit `DistributedWarning`s instead of aborting.
      getter? allow_partial_results : Bool

      @warnings : Array(DistributedWarning)?
      @warnings_mutex : Sync::Mutex?

      # Creates a `FlightExchangeExec` pulling from explicit `{endpoint, ticket}` pairs.
      def initialize(
        full_schema : Arrow::Schema,
        @sources : Array({WorkerEndpoint, Arrow::Flight::Ticket}),
        @projection : Array(Int32)? = nil,
        @client_pool : Arrow::Flight::FlightClientPool? = nil,
        @headers : Hash(String, String)? = nil,
        @max_retries : Int32 = 0,
        @allow_partial_results : Bool = false,
        @warnings : Array(DistributedWarning)? = nil,
        @warnings_mutex : Sync::Mutex? = nil,
      )
        @schema = if proj = @projection
                    full_schema.project(proj)
                  else
                    full_schema
                  end
      end

      # Creates a `FlightExchangeExec` fanning out the same `ticket` to every endpoint in `endpoints`.
      def self.for_ticket(
        schema : Arrow::Schema,
        endpoints : Array(WorkerEndpoint),
        ticket : Arrow::Flight::Ticket,
        projection : Array(Int32)? = nil,
        client_pool : Arrow::Flight::FlightClientPool? = nil,
        headers : Hash(String, String)? = nil,
        max_retries : Int32 = 0,
        allow_partial_results : Bool = false,
        warnings : Array(DistributedWarning)? = nil,
        warnings_mutex : Sync::Mutex? = nil,
      ) : FlightExchangeExec
        sources = endpoints.map { |ep| {ep, ticket} }
        new(
          schema,
          sources,
          projection,
          client_pool: client_pool,
          headers: headers,
          max_retries: max_retries,
          allow_partial_results: allow_partial_results,
          warnings: warnings,
          warnings_mutex: warnings_mutex,
        )
      end

      # Returns `Boundedness::Bounded`.
      def boundedness : Boundedness
        Boundedness::Bounded
      end

      # Returns single-partition `Partitioning::Unknown.new(1)`.
      def output_partitioning : Partitioning
        Partitioning::Unknown.new(1)
      end

      # Returns an empty array because `FlightExchangeExec` is a leaf physical operator.
      def children : Array(ExecutionPlan)
        [] of ExecutionPlan
      end

      # Spawns concurrent fibers to fetch all `#sources` over Arrow Flight and returns
      # a merged `RecordBatchStream` for partition `0`.
      #
      # Raises `ArgumentError` if `partition != 0`.
      def execute(partition : Int32, context : TaskContext) : RecordBatchStream
        raise ArgumentError.new("FlightExchangeExec only has 1 partition, got #{partition}") unless partition == 0
        return Physical::EmptyExec.new(@schema).execute(0, context) if @sources.empty?

        sources = @sources
        proj = @projection
        cpool = @client_pool
        hdrs = @headers
        retries = @max_retries
        allow_partial = @allow_partial_results
        warn_list = @warnings
        warn_mtx = @warnings_mutex

        ChannelBatchStream.spawn(@schema, context) do |sender|
          done = Channel({WorkerEndpoint, Exception?}).new(sources.size)
          pool = context.memory_pool

          sources.each do |endpoint, ticket|
            context.execution_context.spawn do
              err : Exception? = nil
              attempts = 0
              loop do
                attempts += 1
                err = nil
                local_client : Arrow::Flight::FlightClient? = nil
                stream : Arrow::BatchStream? = nil
                sent_any = false
                begin
                  stream = if cp = cpool
                             cp.do_get(endpoint.host, endpoint.port, ticket, pool, headers: hdrs)
                           else
                             c = Arrow::Flight::FlightClient.connect(endpoint.host, endpoint.port, headers: hdrs || {} of String => String)
                             local_client = c
                             c.do_get(ticket, pool)
                           end

                  stream.each_batch do |batch|
                    out_batch = if p = proj
                                  projected = batch.project(p)
                                  batch.release
                                  projected
                                else
                                  batch
                                end
                    sent_any = true
                    unless sender.send(out_batch)
                      break
                    end
                  end
                  break
                rescue ex
                  err = ex
                  break if sent_any || attempts > retries || sender.cancelled?
                  sleep 10.milliseconds
                ensure
                  stream.try(&.close)
                  local_client.try(&.close)
                end
              end
              done.send({endpoint, err})
            end
          end

          first_error : Exception? = nil
          sources.size.times do
            ep, ex = done.receive
            if ex
              if allow_partial
                if wl = warn_list
                  w = DistributedWarning.new(
                    "worker_unavailable",
                    "Worker #{ep.worker_id} (#{ep.host}:#{ep.port}) failed: #{ex.message || ex.class.name}",
                    worker_id: ep.worker_id,
                  )
                  if mtx = warn_mtx
                    mtx.synchronize { wl << w }
                  else
                    wl << w
                  end
                end
              else
                first_error ||= ex
                sender.cancel
              end
            end
          end

          raise first_error if first_error
          sender.send(Watermark::MAX)
        end
      end

      # Writes a human-readable EXPLAIN summary of this exchange to `io`.
      def describe(io : IO, indent : Int32 = 0) : Nil
        workers = @sources.map { |ep, _| ep.worker_id }.uniq.join(", ")
        parts = ["FlightExchangeExec: sources=#{@sources.size} workers=[#{workers}]"]
        if proj = @projection
          parts << "projection=[#{proj.join(", ")}]"
        end
        write_line(io, indent, parts.join(' '))
      end
    end

    # Streaming K-Way Merge-Sort physical operator used by `DistributedStageKind::GlobalSort`.
    #
    # Merges `K` pre-sorted input streams (one per remote worker executing a local
    # `SortExec`) in $O(N \log K)$ using a binary min-heap without re-sorting from
    # scratch, emitting dense batches of `output_batch_size` rows and releasing
    # all off-GC buffers deterministically.
    class KWayMergeSortExec < ExecutionPlan
      # Pre-sorted child execution plans merged by this operator.
      getter inputs : Array(ExecutionPlan)

      # Sort expressions defining the global merge ordering.
      getter exprs : Array(Physical::PhysicalSortExpr)

      # Output `Arrow::Schema` shared by all `#inputs`.
      getter schema : Arrow::Schema

      # Target maximum row count per emitted merged `Arrow::RecordBatch`.
      getter output_batch_size : Int32

      # Creates a `KWayMergeSortExec` merging pre-sorted `inputs` according to `exprs`.
      def initialize(
        @inputs : Array(ExecutionPlan),
        @exprs : Array(Physical::PhysicalSortExpr),
        @schema : Arrow::Schema,
        @output_batch_size : Int32 = 8_192,
      )
      end

      # Returns `Boundedness::Bounded`.
      def boundedness : Boundedness
        Boundedness::Bounded
      end

      # Returns single-partition `Partitioning::Unknown.new(1)`.
      def output_partitioning : Partitioning
        Partitioning::Unknown.new(1)
      end

      # Returns `#exprs` advertising the guaranteed global sort order of emitted batches.
      def output_ordering : Array(Physical::PhysicalSortExpr)?
        @exprs
      end

      # Returns `#inputs`.
      def children : Array(ExecutionPlan)
        @inputs
      end

      # Returns a new `KWayMergeSortExec` with `children` substituted as `#inputs`.
      def with_new_children(children : Array(ExecutionPlan)) : ExecutionPlan
        KWayMergeSortExec.new(children, @exprs, @schema, @output_batch_size)
      end

      # Opens partition `0` on every child input and returns a streaming k-way merge `RecordBatchStream`.
      #
      # Raises `ArgumentError` if `partition != 0`.
      def execute(partition : Int32, context : TaskContext) : RecordBatchStream
        raise ArgumentError.new("KWayMergeSortExec only has 1 partition, got #{partition}") unless partition == 0
        return Physical::EmptyExec.new(@schema).execute(0, context) if @inputs.empty?
        streams = @inputs.map(&.execute(0, context))
        KWayMergeStream.new(streams, @exprs, @schema, @output_batch_size, context.memory_pool, context.cancellation)
      end

      # Writes a human-readable EXPLAIN tree for this merge-sort and its `#inputs` to `io`.
      def describe(io : IO, indent : Int32 = 0) : Nil
        write_line(io, indent, "KWayMergeSortExec: inputs=#{@inputs.size} exprs=[#{@exprs.map(&.to_s).join(", ")}]")
        @inputs.each { |c| c.describe(io, indent + 1) }
      end

      # Tracks the current dense batch, evaluated sort key columns, and row cursor for one sorted input stream.
      private class StreamCursor
        # Underlying pre-sorted `RecordBatchStream`.
        getter stream : RecordBatchStream
        # Currently buffered dense `Arrow::RecordBatch`, or `nil` when not loaded.
        property batch : Arrow::RecordBatch? = nil
        # Evaluated sort key `Arrow::ColumnArray`s for `#batch`.
        property key_cols : Array(Arrow::ColumnArray) = [] of Arrow::ColumnArray
        # Current row index within `#batch`.
        property pos : Int32 = 0
        # Whether `#stream` has reached `EndOfStream`.
        property exhausted : Bool = false

        # Creates a `StreamCursor` wrapping `stream`.
        def initialize(@stream : RecordBatchStream)
        end

        # Advances `#stream` to the next non-empty batch, evaluates sort `exprs`, and returns `false` on EOF.
        def load_next!(exprs : Array(Physical::PhysicalSortExpr), pool : Arrow::MemoryPool) : Bool
          release_current
          loop do
            msg = @stream.next_message
            case msg
            when EndOfStream
              @exhausted = true
              return false
            when Watermark
              next
            when Arrow::RecordBatch
              if msg.empty?
                msg.release
                next
              end
              dense = msg.filtered? ? Arrow::Kernels.compact(msg, pool) : msg.retain
              msg.release
              keys = Array(Arrow::ColumnArray).new(exprs.size)
              begin
                exprs.each { |se| keys << se.expr.evaluate(dense, pool) }
              rescue ex
                keys.each(&.release)
                dense.release
                raise ex
              end
              @batch = dense
              @key_cols = keys
              @pos = 0
              return true
            end
          end
        end

        # Releases the currently loaded `#batch` and `#key_cols` buffers.
        def release_current : Nil
          @key_cols.each(&.release)
          @key_cols.clear
          @batch.try(&.release)
          @batch = nil
          @pos = 0
        end

        # Releases buffered data and closes `#stream`.
        def close : Nil
          release_current
          @stream.close
        end
      end

      # Binary min-heap `RecordBatchStream` merging `K` pre-sorted `StreamCursor`s into globally ordered batches.
      private class KWayMergeStream < RecordBatchStream
        # Output Arrow schema shared by all merged streams.
        getter schema : Arrow::Schema

        @cursors : Array(StreamCursor)
        @exprs : Array(Physical::PhysicalSortExpr)
        @output_batch_size : Int32
        @pool : Arrow::MemoryPool
        @cancellation : CancellationToken
        @heap = [] of Int32
        @initialized = false
        @wm_sent = false
        @closed = false

        # Creates a `KWayMergeStream` merging `streams` ordered by `exprs`.
        def initialize(
          streams : Array(RecordBatchStream),
          @exprs : Array(Physical::PhysicalSortExpr),
          @schema : Arrow::Schema,
          @output_batch_size : Int32,
          @pool : Arrow::MemoryPool,
          @cancellation : CancellationToken,
        )
          @cursors = streams.map { |s| StreamCursor.new(s) }
        end

        # Emits the next globally sorted `Arrow::RecordBatch` (up to `@output_batch_size` rows), `Watermark::MAX`, or `EndOfStream`.
        def next_message : StreamMessage
          return EndOfStream.new if @closed
          @cancellation.check!

          unless @initialized
            @initialized = true
            @cursors.each_with_index do |c, idx|
              if c.load_next!(@exprs, @pool)
                heap_push(idx)
              end
            end
          end

          if @heap.empty?
            unless @wm_sent
              @wm_sent = true
              return Watermark::MAX
            end
            close
            return EndOfStream.new
          end

          # Emit a dense merged batch of up to @output_batch_size rows by
          # grouping contiguous runs from the winning cursor into sliced
          # RecordBatch chunks and concatenating them.
          chunks = [] of Arrow::RecordBatch
          rows_collected = 0
          begin
            while rows_collected < @output_batch_size && !@heap.empty?
              @cancellation.check!
              best_idx = heap_pop
              c = @cursors[best_idx]
              b = c.batch.not_nil!

              # Take a single row (or contiguous run while still <= new heap top)
              run_start = c.pos
              c.pos += 1
              rows_collected += 1

              while rows_collected < @output_batch_size && c.pos < b.row_count &&
                    (@heap.empty? || compare_cursors(best_idx, @heap[0]) <= 0)
                c.pos += 1
                rows_collected += 1
              end

              run_len = c.pos - run_start
              sel_indices = Array(UInt32).new(run_len) { |k| (run_start + k).to_u32 }
              sel = Arrow::SelectionVector.from_indices(sel_indices, pool: @pool)
              begin
                cols = Array(Arrow::ColumnArray).new(b.column_count)
                begin
                  b.columns.each { |col| cols << Arrow::Kernels.take(col, sel, @pool) }
                  chunks << Arrow::RecordBatch.new(@schema, cols, run_len)
                rescue ex
                  cols.each(&.release)
                  raise ex
                end
              ensure
                sel.release
              end

              if c.pos < b.row_count
                heap_push(best_idx)
              elsif c.load_next!(@exprs, @pool)
                heap_push(best_idx)
              end
            end

            if chunks.size == 1
              out = chunks[0]
              chunks.clear
              out.as(StreamMessage)
            else
              merged = Arrow::Kernels.concat_batches(chunks, @schema, @pool)
              chunks.each(&.release)
              chunks.clear
              merged.as(StreamMessage)
            end
          rescue ex
            chunks.each(&.release)
            raise ex
          end
        end

        # Closes all underlying `StreamCursor`s and clears the min-heap.
        def close : Nil
          return if @closed
          @closed = true
          @cursors.each(&.close)
          @heap.clear
        end

        # Pushes `cursor_idx` into the binary min-heap and sifts up to maintain heap order.
        private def heap_push(cursor_idx : Int32) : Nil
          @heap << cursor_idx
          i = @heap.size - 1
          while i > 0
            parent = (i - 1) >> 1
            break if compare_cursors(@heap[parent], @heap[i]) <= 0
            @heap[parent], @heap[i] = @heap[i], @heap[parent]
            i = parent
          end
        end

        # Pops and returns the smallest cursor index from the binary min-heap and sifts down.
        private def heap_pop : Int32
          top = @heap[0]
          last = @heap.pop
          unless @heap.empty?
            @heap[0] = last
            i = 0
            n = @heap.size
            loop do
              left = (i << 1) + 1
              right = left + 1
              smallest = i
              if left < n && compare_cursors(@heap[left], @heap[smallest]) < 0
                smallest = left
              end
              if right < n && compare_cursors(@heap[right], @heap[smallest]) < 0
                smallest = right
              end
              break if smallest == i
              @heap[i], @heap[smallest] = @heap[smallest], @heap[i]
              i = smallest
            end
          end
          top
        end

        # Compares the current head rows of cursors `a_idx` and `b_idx` across all sort `@exprs`.
        private def compare_cursors(a_idx : Int32, b_idx : Int32) : Int32
          ca = @cursors[a_idx]
          cb = @cursors[b_idx]
          ra = ca.pos
          rb = cb.pos

          @exprs.each_with_index do |se, k|
            col_a = ca.key_cols[k]
            col_b = cb.key_cols[k]
            na = col_a.null?(ra)
            nb = col_b.null?(rb)
            if na && nb
              next
            elsif na
              return se.nulls_first? ? -1 : 1
            elsif nb
              return se.nulls_first? ? 1 : -1
            end

            cmp = compare_non_null(col_a, ra, col_b, rb)
            if cmp != 0
              return se.asc? ? cmp : -cmp
            end
          end
          0
        end

        # Compares two non-null Arrow column values at `(ca, ra)` and `(cb, rb)`.
        private def compare_non_null(
          ca : Arrow::ColumnArray,
          ra : Int32,
          cb : Arrow::ColumnArray,
          rb : Int32,
        ) : Int32
          if ca.is_a?(Arrow::ConstantArray)
            ca = ca.value
            ra = 0
          end
          if cb.is_a?(Arrow::ConstantArray)
            cb = cb.value
            rb = 0
          end
          case ca
          when Arrow::Int64Array
            ca.raw_value(ra) <=> cb.as(Arrow::Int64Array).raw_value(rb)
          when Arrow::Int32Array
            ca.raw_value(ra) <=> cb.as(Arrow::Int32Array).raw_value(rb)
          when Arrow::Int16Array
            ca.raw_value(ra) <=> cb.as(Arrow::Int16Array).raw_value(rb)
          when Arrow::Int8Array
            ca.raw_value(ra) <=> cb.as(Arrow::Int8Array).raw_value(rb)
          when Arrow::UInt64Array
            ca.raw_value(ra) <=> cb.as(Arrow::UInt64Array).raw_value(rb)
          when Arrow::UInt32Array
            ca.raw_value(ra) <=> cb.as(Arrow::UInt32Array).raw_value(rb)
          when Arrow::UInt16Array
            ca.raw_value(ra) <=> cb.as(Arrow::UInt16Array).raw_value(rb)
          when Arrow::UInt8Array
            ca.raw_value(ra) <=> cb.as(Arrow::UInt8Array).raw_value(rb)
          when Arrow::Float64Array
            va = ca.raw_value(ra)
            vb = cb.as(Arrow::Float64Array).raw_value(rb)
            va.nan? ? (vb.nan? ? 0 : 1) : (vb.nan? ? -1 : (va <=> vb || 0))
          when Arrow::Float32Array
            va = ca.raw_value(ra)
            vb = cb.as(Arrow::Float32Array).raw_value(rb)
            va.nan? ? (vb.nan? ? 0 : 1) : (vb.nan? ? -1 : (va <=> vb || 0))
          when Arrow::Utf8ViewArray
            ba = ca.raw_bytes(ra)
            bb = cb.as(Arrow::Utf8ViewArray).raw_bytes(rb)
            min_len = Math.min(ba.size, bb.size)
            min_len.times do |i|
              diff = ba[i].to_i32 - bb[i].to_i32
              return diff if diff != 0
            end
            ba.size <=> bb.size
          when Arrow::BooleanArray
            (ca.raw_value(ra) ? 1 : 0) <=> (cb.as(Arrow::BooleanArray).raw_value(rb) ? 1 : 0)
          else
            raise UnsupportedError.new("KWayMergeSortExec unsupported sort key column #{ca.class}")
          end
        end
      end
    end

    # Adapter exposing a distributed `FlightExchangeExec` as a `TableProvider`
    # so coordinator-side SQL plans (`merge_sql`) stream directly from remote
    # Flight workers into local `HashAggregateExec` / `SortExec` / `LimitExec`.
    class FlightExchangeTable
      include TableProvider

      # Output Arrow schema of batches pulled from `#sources`.
      getter schema : Arrow::Schema

      # Remote `{WorkerEndpoint, Arrow::Flight::Ticket}` sources exposed by this table.
      getter sources : Array({WorkerEndpoint, Arrow::Flight::Ticket})

      # Optional shared `Arrow::Flight::FlightClientPool` used when scanning `#sources`.
      getter client_pool : Arrow::Flight::FlightClientPool?

      # Optional gRPC headers forwarded to remote Flight workers on scan.
      getter headers : Hash(String, String)?

      # Creates a `FlightExchangeTable` over remote Arrow Flight `sources`.
      def initialize(
        @schema : Arrow::Schema,
        @sources : Array({WorkerEndpoint, Arrow::Flight::Ticket}),
        @client_pool : Arrow::Flight::FlightClientPool? = nil,
        @headers : Hash(String, String)? = nil,
      )
      end

      # Returns `Boundedness::Bounded`.
      def boundedness : Boundedness
        Boundedness::Bounded
      end

      # Builds a `FlightExchangeExec` (optionally wrapped in `LimitExec`) for the requested scan.
      def scan(
        projection : Array(Int32)?,
        filters : Array(LogicalExpr),
        fetch : Int64?,
      ) : ExecutionPlan
        exec : ExecutionPlan = FlightExchangeExec.new(
          @schema,
          @sources,
          projection,
          client_pool: @client_pool,
          headers: @headers,
        )
        if f = fetch
          exec = Physical::LimitExec.new(exec, 0_i64, f)
        end
        exec
      end
    end

    # Multi-stage distributed query coordinator integrated with `queryflow-cluster`
    # (`NodeRole::Ingester` hot fan-out + `NodeRole::QueryWorker` cold/reduce routing),
    # pooled `FlightClientPool`, automatic `DistributedPlanner`, sharded cold splits,
    # worker-to-worker hash shuffle (for aggregates, joins, and windows), streaming
    # k-way merge-sort, per-leg retry/timeout, and partial-failure warning metadata.
    #
    # ```
    # coordinator = QueryFlow::Distributed::DistributedCoordinator.new([worker.endpoint])
    # result = coordinator.execute_distributed_query("SELECT COUNT(*) FROM events")
    # puts "Rows: #{result.row_count}"
    # result.release
    # coordinator.close
    # ```
    class DistributedCoordinator
      # Statically registered hot scan worker endpoints.
      getter endpoints : Array(WorkerEndpoint)

      # Statically registered cold-storage scan worker endpoints.
      getter cold_endpoints : Array(WorkerEndpoint)

      # Statically registered Stage-2 reduce worker endpoints for hash-shuffled stages.
      getter reduce_endpoints : Array(WorkerEndpoint)

      # Fiber execution context used to spawn parallel worker RPCs and coordinator pipelines.
      getter execution_context : Fiber::ExecutionContext

      # Optional live SWIM `Cluster::ClusterMembership` for dynamic role-based peer discovery.
      getter membership : Cluster::ClusterMembership?

      # Pooled Arrow Flight client connection manager shared across worker RPCs.
      getter client_pool : Arrow::Flight::FlightClientPool

      # Per-leg RPC read/write and coordinator execution timeout.
      getter leg_timeout : Time::Span

      # Maximum number of retries per worker RPC leg on transient failures.
      getter max_retries : Int32

      # Default setting controlling whether partial worker failures yield warnings instead of raising.
      getter? allow_partial_results : Bool

      # Multi-stage `DistributedPlanner` used to decompose SQL and logical plans.
      getter planner : DistributedPlanner

      # Optional default tenant ID sent in the `x-tenant-id` header.
      getter tenant_id : String?

      # Optional bearer authentication token sent in the `authorization` header.
      getter auth_token : String?

      # Default custom gRPC metadata headers merged into every outbound worker RPC.
      getter headers : Hash(String, String)

      @stage_counter = Atomic(Int64).new(0_i64)
      @owns_pool : Bool
      @local_endpoint : WorkerEndpoint?

      # Creates a `DistributedCoordinator` targeting static `endpoints` and/or a live `membership`.
      def initialize(
        @endpoints : Array(WorkerEndpoint) = [] of WorkerEndpoint,
        @execution_context : Fiber::ExecutionContext = Fiber::ExecutionContext.default,
        client_pool : Arrow::Flight::FlightClientPool? = nil,
        @leg_timeout : Time::Span = 30.seconds,
        @max_retries : Int32 = 1,
        @allow_partial_results : Bool = false,
        @planner : DistributedPlanner = DistributedPlanner.new,
        @tenant_id : String? = nil,
        @auth_token : String? = nil,
        headers : Hash(String, String) = {} of String => String,
        @membership : Cluster::ClusterMembership? = nil,
        @cold_endpoints : Array(WorkerEndpoint) = [] of WorkerEndpoint,
        @reduce_endpoints : Array(WorkerEndpoint) = [] of WorkerEndpoint,
        @local_endpoint : WorkerEndpoint? = nil,
      )
        @headers = headers.dup
        if cp = client_pool
          @client_pool = cp
          @owns_pool = false
        else
          @client_pool = Arrow::Flight::FlightClientPool.new(
            auth_token: @auth_token,
            headers: build_headers,
            read_timeout: @leg_timeout,
            write_timeout: @leg_timeout,
          )
          @owns_pool = true
        end
      end

      # Creates a cluster-aware `DistributedCoordinator` backed by a live gossip
      # `Cluster::ClusterMembership`, routing hot scans to `NodeRole::Ingester`
      # peers and cold/reduce workloads to `NodeRole::QueryWorker` peers.
      #
      # ```
      # coordinator = QueryFlow::Distributed::DistributedCoordinator.from_cluster(
      #   membership,
      #   tenant_id: "acme",
      #   allow_partial_results: true,
      # )
      # ```
      def self.from_cluster(
        membership : Cluster::ClusterMembership,
        execution_context : Fiber::ExecutionContext = Fiber::ExecutionContext.default,
        local_endpoint : WorkerEndpoint? = nil,
        client_pool : Arrow::Flight::FlightClientPool? = nil,
        leg_timeout : Time::Span = 30.seconds,
        max_retries : Int32 = 1,
        allow_partial_results : Bool = false,
        planner : DistributedPlanner = DistributedPlanner.new,
        tenant_id : String? = nil,
        auth_token : String? = nil,
        headers : Hash(String, String) = {} of String => String,
      ) : DistributedCoordinator
        new(
          endpoints: [] of WorkerEndpoint,
          execution_context: execution_context,
          client_pool: client_pool,
          leg_timeout: leg_timeout,
          max_retries: max_retries,
          allow_partial_results: allow_partial_results,
          planner: planner,
          tenant_id: tenant_id,
          auth_token: auth_token,
          headers: headers,
          membership: membership,
          local_endpoint: local_endpoint,
        )
      end

      # Closes the underlying `Arrow::Flight::FlightClientPool` if owned by this coordinator.
      def close : Nil
        @client_pool.close if @owns_pool
      end

      # Appends a single hot scan worker `endpoint` to `#endpoints`.
      def register_worker(endpoint : WorkerEndpoint) : Nil
        @endpoints << endpoint
      end

      # Appends multiple hot scan worker `endpoints` to `#endpoints`.
      def register_workers(endpoints : Enumerable(WorkerEndpoint)) : Nil
        endpoints.each { |ep| @endpoints << ep }
      end

      # Appends a cold-storage scan worker `endpoint` to `#cold_endpoints`.
      def register_cold_worker(endpoint : WorkerEndpoint) : Nil
        @cold_endpoints << endpoint
      end

      # Appends a Stage-2 reduce worker `endpoint` to `#reduce_endpoints`.
      def register_reduce_worker(endpoint : WorkerEndpoint) : Nil
        @reduce_endpoints << endpoint
      end

      # Deterministically shards `cold_files` across `workers` (defaulting to
      # `query_workers`) so each `QueryWorker` scans a disjoint subset with zero
      # duplicate cold reads.
      def assign_cold_splits(
        cold_files : Array(String),
        workers : Array(WorkerEndpoint) = query_workers,
        strategy : SplitAssignmentStrategy = SplitAssignmentStrategy::ConsistentHash,
      ) : Hash(WorkerEndpoint, Array(String))
        Distributed.assign_cold_splits(cold_files, workers, strategy: strategy)
      end

      # Returns currently active hot scan workers (live `NodeRole::Ingester` peers
      # when cluster-backed, plus static `@endpoints`).
      def hot_workers : Array(WorkerEndpoint)
        if m = @membership
          list = m.live_peers_with_role(Cluster::NodeRole::Ingester).map { |p| WorkerEndpoint.from_peer(p) }
          if loc = @local_endpoint
            if !m.draining? && m.role.serves?(Cluster::NodeRole::Ingester) && !list.any? { |e| e.worker_id == loc.worker_id }
              list << loc
            end
          end
          list.concat(@endpoints) unless @endpoints.empty?
          list
        else
          @endpoints.dup
        end
      end

      # Returns currently active cold / query workers (`NodeRole::QueryWorker` peers
      # when cluster-backed, plus static `@cold_endpoints`).
      def query_workers : Array(WorkerEndpoint)
        if m = @membership
          list = m.live_peers_with_role(Cluster::NodeRole::QueryWorker).map { |p| WorkerEndpoint.from_peer(p) }
          if loc = @local_endpoint
            if !m.draining? && m.role.serves?(Cluster::NodeRole::QueryWorker) && !list.any? { |e| e.worker_id == loc.worker_id }
              list << loc
            end
          end
          list.concat(@cold_endpoints) unless @cold_endpoints.empty?
          list
        else
          @cold_endpoints.empty? ? @endpoints.dup : @cold_endpoints.dup
        end
      end

      # Pings every registered (or cluster-discovered) worker via `DoAction("health")`.
      def health_check : Hash(String, Bool)
        results = {} of String => Bool
        all_eps = (hot_workers + query_workers + @reduce_endpoints).uniq(&.worker_id)
        hdrs = build_headers
        all_eps.each do |ep|
          begin
            ok = @client_pool.with_client(ep.host, ep.port) do |client|
              res = client.do_action(Arrow::Flight::Action.new("health"), headers: hdrs)
              !res.empty? && String.new(res[0].body) == "ok"
            end
            results[ep.worker_id] = ok
          rescue
            results[ep.worker_id] = false
          end
        end
        results
      end

      # Automatically plans and executes ANY SQL string or `LogicalPlan` as a
      # multi-stage distributed query supporting:
      # - `PartialFinalAggregate` (2-stage or 3-stage worker-to-worker hash shuffle)
      # - `TopN` (local Top-N -> global merge-sort + limit)
      # - `BroadcastHashJoin` (broadcasts small right side to workers scanning left)
      # - `PartitionedHashJoin` (hash-shuffles both sides on join keys to reducers)
      # - `GlobalSort` (local sort on workers -> streaming k-way merge-sort)
      # - `GlobalLimit` (local `LIMIT skip+fetch` -> global `OFFSET/LIMIT`)
      # - `DistributedWindow` (hash-partitioned on `PARTITION BY` or minimal gather)
      # - `DistributedSetOp` (`UNION`/`UNION ALL`/`INTERSECT`/`EXCEPT`)
      # - `Distinct` (local distinct -> global distinct)
      # - `ScanOnly` (pushed filters + projections)
      # - Sharded cold file splits via `cold_files` (zero duplicate cold scanning!)
      def execute_distributed_query(
        query : String | LogicalPlan | LogicalPlanBuilder,
        pool : Arrow::MemoryPool = Arrow::MemoryPool.default,
        session : Session? = nil,
        use_hash_shuffle : Bool = false,
        reduce_workers : Array(WorkerEndpoint)? = nil,
        include_cold : Bool = false,
        cold_worker_count : Int32? = nil,
        allow_partial_results : Bool = @allow_partial_results,
        tenant_id : String? = nil,
        headers : Hash(String, String)? = nil,
        cold_files : Array(String)? = nil,
        split_strategy : SplitAssignmentStrategy = SplitAssignmentStrategy::ConsistentHash,
      ) : DistributedQueryResult
        target_workers, worker_splits = select_scan_workers_and_splits(
          include_cold: include_cold,
          cold_worker_count: cold_worker_count,
          cold_files: cold_files,
          split_strategy: split_strategy,
        )
        raise Error.new("DistributedCoordinator has no available worker endpoints") if target_workers.empty?

        leg_headers = build_headers(tenant_id: tenant_id, headers: headers)

        logical_plan : LogicalPlan = case query
        when LogicalPlan
          query
        when LogicalPlanBuilder
          query.build
        else
          plan_sess = session || build_schema_session(target_workers, pool, leg_headers)
          plan_sess.sql(query).build
        end

        dist_plan = @planner.plan(logical_plan)
        warnings = [] of DistributedWarning
        warnings_mutex = Sync::Mutex.new

        batches = execute_distributed_plan(
          dist_plan,
          target_workers,
          worker_splits,
          pool,
          use_hash_shuffle,
          reduce_workers,
          leg_headers,
          allow_partial_results,
          warnings,
          warnings_mutex,
        )

        DistributedQueryResult.new(dist_plan.output_schema, batches, warnings, dist_plan)
      end

      # Executes ONLY the Stage-1 `PartialAggregate` across workers for a
      # `PartialFinalAggregate` query and returns `{partial_schema, partial_batches, warnings}`.
      # Used by `QueryFrontend` to cache mergeable partial-aggregate sub-windows!
      def execute_partial_stage(
        dist_plan : DistributedPlan,
        pool : Arrow::MemoryPool = Arrow::MemoryPool.default,
        include_cold : Bool = false,
        cold_worker_count : Int32? = nil,
        allow_partial_results : Bool = @allow_partial_results,
        tenant_id : String? = nil,
        headers : Hash(String, String)? = nil,
        cold_files : Array(String)? = nil,
        split_strategy : SplitAssignmentStrategy = SplitAssignmentStrategy::ConsistentHash,
      ) : {Arrow::Schema, Array(Arrow::RecordBatch), Array(DistributedWarning)}
        target_workers, worker_splits = select_scan_workers_and_splits(
          include_cold: include_cold,
          cold_worker_count: cold_worker_count,
          cold_files: cold_files,
          split_strategy: split_strategy,
        )
        raise Error.new("DistributedCoordinator has no available worker endpoints") if target_workers.empty?
        leg_headers = build_headers(tenant_id: tenant_id, headers: headers)
        warnings = [] of DistributedWarning
        warnings_mutex = Sync::Mutex.new

        stage1_id = next_stage_id
        sub_bytes = Substrait.to_bytes(dist_plan.worker_plan)
        req1 = StageRequest.new(
          stage_id: stage1_id,
          substrait_bytes: sub_bytes,
          num_partitions: 1,
          stage_mode: StageMode::PartialAggregate,
        )

        begin
          partial_schema, healthy = dispatch_stage(
            req1,
            target_workers,
            leg_headers,
            allow_partial: allow_partial_results,
            warnings: warnings,
            warnings_mutex: warnings_mutex,
            worker_splits: worker_splits,
          )
          if healthy.empty?
            return {partial_schema, [] of Arrow::RecordBatch, warnings}
          end
          s1_sources = healthy.map { |ep| {ep, Arrow::Flight::Ticket.new("shuffle:#{stage1_id}:0")} }
          exchange = FlightExchangeExec.new(
            partial_schema,
            s1_sources,
            client_pool: @client_pool,
            headers: leg_headers,
            max_retries: @max_retries,
            allow_partial_results: allow_partial_results,
            warnings: warnings,
            warnings_mutex: warnings_mutex,
          )
          batches = collect_exchange(exchange, pool)
          {partial_schema, batches, warnings}
        ensure
          clear_stage_on_workers(stage1_id, target_workers, leg_headers)
        end
      end

      # Executes ONLY `dist_plan.worker_plan` across workers via `FlightExchangeExec`
      # and returns `{worker_schema, worker_batches, warnings}`. Used by `QueryFrontend`
      # to cache mergeable per-bucket outputs for `TopN`, `GlobalSort`, `GlobalLimit`,
      # and `Distinct` before running the global coordinator post-plan.
      def execute_worker_stage(
        dist_plan : DistributedPlan,
        pool : Arrow::MemoryPool = Arrow::MemoryPool.default,
        include_cold : Bool = false,
        cold_worker_count : Int32? = nil,
        allow_partial_results : Bool = @allow_partial_results,
        tenant_id : String? = nil,
        headers : Hash(String, String)? = nil,
        cold_files : Array(String)? = nil,
        split_strategy : SplitAssignmentStrategy = SplitAssignmentStrategy::ConsistentHash,
      ) : {Arrow::Schema, Array(Arrow::RecordBatch), Array(DistributedWarning)}
        target_workers, worker_splits = select_scan_workers_and_splits(
          include_cold: include_cold,
          cold_worker_count: cold_worker_count,
          cold_files: cold_files,
          split_strategy: split_strategy,
        )
        raise Error.new("DistributedCoordinator has no available worker endpoints") if target_workers.empty?
        leg_headers = build_headers(tenant_id: tenant_id, headers: headers)
        warnings = [] of DistributedWarning
        warnings_mutex = Sync::Mutex.new

        sources = build_worker_substrait_sources(dist_plan.worker_plan, target_workers, worker_splits)
        exchange = FlightExchangeExec.new(
          dist_plan.worker_plan.schema,
          sources,
          client_pool: @client_pool,
          headers: leg_headers,
          max_retries: @max_retries,
          allow_partial_results: allow_partial_results,
          warnings: warnings,
          warnings_mutex: warnings_mutex,
        )
        batches = collect_exchange(exchange, pool)
        {dist_plan.worker_plan.schema, batches, warnings}
      end

      # Fans out a SQL query across all registered workers in parallel via
      # `FlightExchangeExec` and returns all collected `RecordBatch`es.
      def execute_distributed_sql(
        sql : String,
        pool : Arrow::MemoryPool = Arrow::MemoryPool.default,
      ) : Array(Arrow::RecordBatch)
        workers = hot_workers
        raise Error.new("DistributedCoordinator has no registered worker endpoints") if workers.empty?
        hdrs = build_headers
        schema = probe_schema(workers.first, Arrow::Flight::FlightDescriptor.for_command(sql), hdrs)
        exchange = FlightExchangeExec.for_ticket(
          schema,
          workers,
          Arrow::Flight::Ticket.new("sql:#{sql}"),
          client_pool: @client_pool,
          headers: hdrs,
          max_retries: @max_retries,
        )
        collect_exchange(exchange, pool)
      end

      # Scoped block form of `#execute_distributed_sql`: yields all collected
      # `RecordBatch`es and deterministically releases them when the block exits.
      def execute_distributed_sql(
        sql : String,
        pool : Arrow::MemoryPool = Arrow::MemoryPool.default,
        & : Array(Arrow::RecordBatch) -> U
      ) : U forall U
        batches = execute_distributed_sql(sql, pool: pool)
        begin
          yield batches
        ensure
          batches.each(&.release)
        end
      end

      # Executes a 2-stage distributed aggregation with explicit `worker_sql` and `merge_sql`.
      def execute_distributed_aggregate(
        worker_sql : String,
        merge_sql : String,
        temp_table : String,
        pool : Arrow::MemoryPool = Arrow::MemoryPool.default,
      ) : Array(Arrow::RecordBatch)
        workers = hot_workers
        raise Error.new("DistributedCoordinator has no registered worker endpoints") if workers.empty?
        stage_id = next_stage_id
        req = StageRequest.new(stage_id: stage_id, sql: worker_sql, num_partitions: 1)
        hdrs = build_headers

        begin
          partial_schema, healthy = dispatch_stage(req, workers, hdrs, allow_partial: false)
          sources = healthy.map { |ep| {ep, Arrow::Flight::Ticket.new("shuffle:#{stage_id}:0")} }
          coord_session = Session.new(RuntimeEnv.new(memory_pool: pool, execution_context: @execution_context))
          coord_session.register_table(temp_table, FlightExchangeTable.new(partial_schema, sources, client_pool: @client_pool, headers: hdrs))
          coord_session.collect(coord_session.sql(merge_sql))
        ensure
          clear_stage_on_workers(stage_id, workers, hdrs)
        end
      end

      # Serializes `plan` to official Substrait Protobuf bytes via
      # `QueryFlow::Substrait.to_bytes`, sends it to every worker over Arrow
      # Flight, and pulls results in parallel via `FlightExchangeExec`.
      #
      # ```
      # plan = session.sql("SELECT host, val FROM metrics WHERE val > 0.9").build
      # batches = coordinator.execute_substrait_on_workers(plan)
      # batches.each(&.release)
      # ```
      def execute_substrait_on_workers(
        plan : LogicalPlan,
        pool : Arrow::MemoryPool = Arrow::MemoryPool.default,
      ) : Array(Arrow::RecordBatch)
        workers = hot_workers
        raise Error.new("DistributedCoordinator has no registered worker endpoints") if workers.empty?
        hdrs = build_headers
        ticket = make_substrait_ticket(plan)
        exchange = FlightExchangeExec.for_ticket(
          plan.schema,
          workers,
          ticket,
          client_pool: @client_pool,
          headers: hdrs,
          max_retries: @max_retries,
        )
        collect_exchange(exchange, pool)
      end

      # Builds `builder` into a `LogicalPlan` and executes it on all hot workers
      # via Substrait over Arrow Flight.
      def execute_substrait_on_workers(
        builder : LogicalPlanBuilder,
        pool : Arrow::MemoryPool = Arrow::MemoryPool.default,
      ) : Array(Arrow::RecordBatch)
        execute_substrait_on_workers(builder.build, pool)
      end

      # Executes a hash-repartitioned shuffle stage (from SQL or Substrait) on
      # all workers, pulls each shuffle partition `0...num_partitions` in
      # parallel via `FlightExchangeExec`, and cleans up worker shuffle buffers.
      #
      # ```
      # partitions = coordinator.execute_shuffle_stage(
      #   num_partitions: 4,
      #   sql: "SELECT region, val FROM metrics",
      #   hash_key_columns: [0],
      # )
      # partitions.each { |part| part.each(&.release) }
      # ```
      def execute_shuffle_stage(
        num_partitions : Int32,
        pool : Arrow::MemoryPool = Arrow::MemoryPool.default,
        sql : String? = nil,
        plan : LogicalPlan? = nil,
        hash_key_columns : Array(Int32) = [] of Int32,
      ) : Array(Array(Arrow::RecordBatch))
        workers = hot_workers
        raise Error.new("DistributedCoordinator has no registered worker endpoints") if workers.empty?
        stage_id = next_stage_id
        sub_bytes = plan ? Substrait.to_bytes(plan) : nil
        req = StageRequest.new(
          stage_id: stage_id,
          sql: sql,
          substrait_bytes: sub_bytes,
          num_partitions: num_partitions,
          hash_key_columns: hash_key_columns,
        )
        hdrs = build_headers

        results = Array(Array(Arrow::RecordBatch)).new(num_partitions) { [] of Arrow::RecordBatch }
        begin
          stage_schema, healthy = dispatch_stage(req, workers, hdrs, allow_partial: false)
          num_partitions.times do |part_id|
            sources = healthy.map { |ep| {ep, Arrow::Flight::Ticket.new("shuffle:#{stage_id}:#{part_id}")} }
            exchange = FlightExchangeExec.new(
              stage_schema,
              sources,
              client_pool: @client_pool,
              headers: hdrs,
              max_retries: @max_retries,
            )
            results[part_id] = collect_exchange(exchange, pool)
          end
          results
        rescue ex
          results.each { |part| part.each(&.release) }
          raise ex
        ensure
          clear_stage_on_workers(stage_id, workers, hdrs)
        end
      end

      # Dispatches `dist_plan` to the execution strategy matching `dist_plan.stage_kind`.
      private def execute_distributed_plan(
        dist_plan : DistributedPlan,
        target_workers : Array(WorkerEndpoint),
        worker_splits : Hash(WorkerEndpoint, Array(String))?,
        pool : Arrow::MemoryPool,
        use_hash_shuffle : Bool,
        reduce_workers : Array(WorkerEndpoint)?,
        leg_headers : Hash(String, String),
        allow_partial_results : Bool,
        warnings : Array(DistributedWarning),
        warnings_mutex : Sync::Mutex,
      ) : Array(Arrow::RecordBatch)
        case dist_plan.stage_kind
        when DistributedStageKind::PartialFinalAggregate
          agg = dist_plan.aggregate_node.not_nil!
          reducers = resolve_reduce_workers(use_hash_shuffle, reduce_workers, agg)
          execute_partial_final_aggregate(
            dist_plan,
            agg,
            target_workers,
            worker_splits,
            reducers,
            pool,
            leg_headers,
            allow_partial_results,
            warnings,
            warnings_mutex,
          )
        when DistributedStageKind::BroadcastHashJoin
          execute_broadcast_hash_join(
            dist_plan,
            target_workers,
            worker_splits,
            pool,
            leg_headers,
            allow_partial_results,
            warnings,
            warnings_mutex,
          )
        when DistributedStageKind::PartitionedHashJoin
          execute_partitioned_hash_join(
            dist_plan,
            target_workers,
            worker_splits,
            reduce_workers,
            pool,
            leg_headers,
            allow_partial_results,
            warnings,
            warnings_mutex,
          )
        when DistributedStageKind::GlobalSort
          execute_global_sort(
            dist_plan,
            target_workers,
            worker_splits,
            pool,
            leg_headers,
            allow_partial_results,
            warnings,
            warnings_mutex,
          )
        when DistributedStageKind::DistributedWindow
          execute_distributed_window(
            dist_plan,
            target_workers,
            worker_splits,
            use_hash_shuffle,
            reduce_workers,
            pool,
            leg_headers,
            allow_partial_results,
            warnings,
            warnings_mutex,
          )
        when DistributedStageKind::DistributedSetOp
          execute_distributed_set_op(
            dist_plan,
            target_workers,
            worker_splits,
            use_hash_shuffle,
            reduce_workers,
            pool,
            leg_headers,
            allow_partial_results,
            warnings,
            warnings_mutex,
          )
        else
          # TopN, Distinct, GlobalLimit, or ScanOnly (including safe fallback for nested joins)
          if dist_plan.stage_kind.scan_only? && (dist_plan.worker_plan.is_a?(Plan::Join) || dist_plan.worker_plan.is_a?(Plan::CrossJoin))
            execute_nested_join_fallback(
              dist_plan,
              target_workers,
              worker_splits,
              use_hash_shuffle,
              reduce_workers,
              pool,
              leg_headers,
              allow_partial_results,
              warnings,
              warnings_mutex,
            )
          else
            execute_substrait_stage_and_merge(
              dist_plan,
              target_workers,
              worker_splits,
              pool,
              leg_headers,
              allow_partial_results,
              warnings,
              warnings_mutex,
            )
          end
        end
      end

      # Resolves the target scan workers and optional per-worker cold-file split assignments.
      private def select_scan_workers_and_splits(
        include_cold : Bool,
        cold_worker_count : Int32?,
        cold_files : Array(String)?,
        split_strategy : SplitAssignmentStrategy,
      ) : {Array(WorkerEndpoint), Hash(WorkerEndpoint, Array(String))?}
        hot = hot_workers
        if !include_cold && cold_files.nil?
          return {hot, nil}
        end

        cold_candidates = if @membership
                            qws = query_workers
                            dedicated = qws.reject { |qw| hot.any? { |h| h.worker_id == qw.worker_id } }
                            dedicated.empty? ? qws : dedicated
                          else
                            @cold_endpoints.empty? ? query_workers : @cold_endpoints
                          end

        if files = cold_files
          max_cw = cold_worker_count ? Math.max(1, cold_worker_count) : Math.max(1, cold_candidates.size)
          chosen_cold = cold_candidates.first(max_cw)
          splits = Distributed.assign_cold_splits(files, chosen_cold, strategy: split_strategy)
          combined = include_cold ? hot.dup : [] of WorkerEndpoint
          splits.each do |cw, assigned|
            next if assigned.empty?
            combined << cw unless combined.any? { |e| e.worker_id == cw.worker_id }
          end
          if combined.empty? && !chosen_cold.empty?
            combined << chosen_cold[0]
          end
          # Explicitly bind every worker in `combined` absent from `splits` to an
          # empty cold-file list so no worker ever receives an unrestricted cold scan.
          combined.each do |ep|
            splits[ep] ||= [] of String
          end
          return {combined, splits}
        end

        chosen_cold = cold_candidates.first(Math.max(1, cold_worker_count || 1))
        combined = hot.dup
        chosen_cold.each do |cw|
          combined << cw unless combined.any? { |e| e.worker_id == cw.worker_id }
        end
        {combined, nil}
      end

      # Resolves Stage-2 reduce workers for grouped `PartialFinalAggregate` when hash shuffle is enabled.
      private def resolve_reduce_workers(
        use_hash_shuffle : Bool,
        explicit : Array(WorkerEndpoint)?,
        agg : Plan::Aggregate,
      ) : Array(WorkerEndpoint)?
        return nil unless use_hash_shuffle
        return nil if agg.group_exprs.empty?
        resolve_shuffle_reducers(explicit)
      end

      # Resolves candidate Stage-2 shuffle reduce workers from explicit overrides, `#reduce_endpoints`, or `#query_workers`.
      private def resolve_shuffle_reducers(explicit : Array(WorkerEndpoint)?) : Array(WorkerEndpoint)?
        if exp = explicit
          return exp.empty? ? nil : exp
        end
        unless @reduce_endpoints.empty?
          return @reduce_endpoints
        end
        qws = query_workers
        qws.size >= 2 ? qws : nil
      end

      # Executes two-phase `Partial -> Final` aggregation (either coordinator-merged or hash-shuffled across reducers).
      private def execute_partial_final_aggregate(
        dist_plan : DistributedPlan,
        agg : Plan::Aggregate,
        workers : Array(WorkerEndpoint),
        worker_splits : Hash(WorkerEndpoint, Array(String))?,
        reducers : Array(WorkerEndpoint)?,
        pool : Arrow::MemoryPool,
        headers : Hash(String, String),
        allow_partial : Bool,
        warnings : Array(DistributedWarning),
        warnings_mutex : Sync::Mutex,
      ) : Array(Arrow::RecordBatch)
        stage1_id = next_stage_id
        sub_bytes = Substrait.to_bytes(dist_plan.worker_plan)
        num_parts = reducers ? reducers.size : 1
        hash_keys = reducers ? dist_plan.hash_key_columns : [] of Int32

        req1 = StageRequest.new(
          stage_id: stage1_id,
          substrait_bytes: sub_bytes,
          num_partitions: num_parts,
          hash_key_columns: hash_keys,
          stage_mode: StageMode::PartialAggregate,
        )

        stage2_id : String? = nil
        begin
          partial_schema, healthy_s1 = dispatch_stage(
            req1,
            workers,
            headers,
            allow_partial: allow_partial,
            warnings: warnings,
            warnings_mutex: warnings_mutex,
            worker_splits: worker_splits,
          )

          if healthy_s1.empty?
            empty_exec = Physical::EmptyExec.new(agg.schema)
            return run_coordinator_post_plan(dist_plan, empty_exec, pool)
          end

          stage_output_exec : ExecutionPlan = if red = reducers
            s2_id = next_stage_id
            stage2_id = s2_id
            partial_sch_bytes = Arrow::Flight::WireCodec.encode_schema(partial_schema)

            s2_done = Channel({WorkerEndpoint, Exception?}).new(red.size)
            red.each_with_index do |reducer_ep, part_id|
              upstream = healthy_s1.map do |w_ep|
                UpstreamShuffleSource.new(w_ep.worker_id, w_ep.host, w_ep.port, "shuffle:#{stage1_id}:#{part_id}")
              end
              req2 = StageRequest.new(
                stage_id: s2_id,
                substrait_bytes: sub_bytes,
                num_partitions: 1,
                stage_mode: StageMode::FinalAggregate,
                upstream_sources: upstream,
                partial_schema_bytes: partial_sch_bytes,
              )
              payload2 = req2.to_proto
              action2 = Arrow::Flight::Action.new("execute_stage", payload2)

              @execution_context.spawn do
                err : Exception? = nil
                begin
                  execute_action_with_retry(reducer_ep, action2, headers)
                rescue ex
                  err = ex
                end
                s2_done.send({reducer_ep, err})
              end
            end

            healthy_s2 = collect_reducer_results(s2_done, red.size, allow_partial, warnings, warnings_mutex)
            s2_sources = healthy_s2.map { |ep| {ep, Arrow::Flight::Ticket.new("shuffle:#{s2_id}:0")} }
            FlightExchangeExec.new(
              agg.schema,
              s2_sources,
              client_pool: @client_pool,
              headers: headers,
              max_retries: @max_retries,
              allow_partial_results: allow_partial,
              warnings: warnings,
              warnings_mutex: warnings_mutex,
            )
          else
            s1_sources = healthy_s1.map { |ep| {ep, Arrow::Flight::Ticket.new("shuffle:#{stage1_id}:0")} }
            exchange = FlightExchangeExec.new(
              partial_schema,
              s1_sources,
              client_pool: @client_pool,
              headers: headers,
              max_retries: @max_retries,
              allow_partial_results: allow_partial,
              warnings: warnings,
              warnings_mutex: warnings_mutex,
            )
            PartialAggregateBuilder.build_final(agg, exchange)
          end

          run_coordinator_post_plan(dist_plan, stage_output_exec, pool)
        ensure
          clear_stage_on_workers(stage1_id, workers, headers)
          if (s2 = stage2_id) && (red = reducers)
            clear_stage_on_workers(s2, red, headers)
          end
        end
      end

      # Executes a Broadcast Hash Join (or Broadcast Cross Join):
      # 1. Gathers the small right-side batches from workers.
      # 2. Broadcasts them via `DoPut` to `__broadcast_<stage_id>` on every scan worker.
      # 3. Rewrites the join's right input to `__broadcast_<stage_id>` and ships
      #    the join plan via Substrait to all workers scanning the large left side.
      # 4. Pulls joined batches via `FlightExchangeExec` and runs coordinator post-plan.
      # 5. Deterministically clears `__broadcast_<stage_id>` on all workers.
      private def execute_broadcast_hash_join(
        dist_plan : DistributedPlan,
        workers : Array(WorkerEndpoint),
        worker_splits : Hash(WorkerEndpoint, Array(String))?,
        pool : Arrow::MemoryPool,
        headers : Hash(String, String),
        allow_partial : Bool,
        warnings : Array(DistributedWarning),
        warnings_mutex : Sync::Mutex,
      ) : Array(Arrow::RecordBatch)
        right_plan = dist_plan.right_plan.not_nil!
        left_plan = dist_plan.left_plan.not_nil!
        bcast_name = "#{FlightWorkerService::BROADCAST_PREFIX}#{next_stage_id}"

        # 1. Gather small right-side relation
        right_sub_plan = @planner.plan(right_plan)
        right_batches = execute_distributed_plan(
          right_sub_plan,
          workers,
          worker_splits,
          pool,
          false,
          nil,
          headers,
          allow_partial,
          warnings,
          warnings_mutex,
        )

        begin
          # 2. Broadcast small right table to every scan worker in parallel via DoPut
          put_done = Channel({WorkerEndpoint, Exception?}).new(workers.size)
          workers.each do |ep|
            retained_for_ep = right_batches.map(&.retain)
            @execution_context.spawn do
              err : Exception? = nil
              begin
                src = Physical::MemorySourceExec.new(right_plan.schema, retained_for_ep)
                ctx = TaskContext.new(RuntimeEnv.new(memory_pool: pool, execution_context: @execution_context))
                # Safe to repeat: the worker replaces a table that it already has.
                with_reconnect(ep) do |client|
                  # A repetition needs a stream of its own, because the first is used up.
                  stream = src.execute(0, ctx)
                  begin
                    client.do_put(
                      Arrow::Flight::FlightDescriptor.for_path([bcast_name]),
                      stream,
                      pool,
                      headers: headers,
                    )
                  ensure
                    stream.close
                  end
                end
              rescue ex
                err = ex
              ensure
                retained_for_ep.each(&.release)
              end
              put_done.send({ep, err})
            end
          end

          healthy_workers = [] of WorkerEndpoint
          first_put_err : Exception? = nil
          workers.size.times do
            ep, ex = put_done.receive
            if ex
              if allow_partial
                warnings_mutex.synchronize do
                  warnings << DistributedWarning.new(
                    "worker_unavailable",
                    "Broadcast DoPut to #{ep.worker_id} failed: #{ex.message || ex.class.name}",
                    worker_id: ep.worker_id,
                  )
                end
              else
                first_put_err ||= ex
              end
            else
              healthy_workers << ep
            end
          end
          raise first_put_err if first_put_err

          # 3. Rewrite join right side to scan the broadcast table on each worker
          bcast_scan = Plan::TableScan.new(bcast_name, SchemaOnlyTable.new(right_plan.schema))
          worker_join : LogicalPlan = if j = dist_plan.join_node
            Plan::Join.new(left_plan, bcast_scan, j.on, j.join_type, j.interval, j.right_suffix, j.filter)
          else
            cj = dist_plan.cross_join_node.not_nil!
            Plan::CrossJoin.new(left_plan, bcast_scan, cj.right_suffix)
          end

          sources = build_worker_substrait_sources(worker_join, healthy_workers, worker_splits)
          exchange = FlightExchangeExec.new(
            worker_join.schema,
            sources,
            client_pool: @client_pool,
            headers: headers,
            max_retries: @max_retries,
            allow_partial_results: allow_partial,
            warnings: warnings,
            warnings_mutex: warnings_mutex,
          )
          run_coordinator_post_plan(dist_plan, exchange, pool)
        ensure
          right_batches.each(&.release)
          clear_broadcast_on_workers(bcast_name, workers, headers)
        end
      end

      # Executes a Partitioned Hash Join across reduce workers:
      # 1. Stage 1A hash-shuffles `left_plan` on `left_hash_key_columns` into `P` partitions.
      # 2. Stage 1B hash-shuffles `right_plan` on `right_hash_key_columns` into `P` partitions.
      # 3. Stage 2 dispatches `StageMode::PartitionedJoin` to each reduce worker `r`
      #    pulling partition `r` from both left & right Stage 1 workers.
      # 4. Coordinator pulls joined results from all reducers and runs coordinator post-plan.
      private def execute_partitioned_hash_join(
        dist_plan : DistributedPlan,
        workers : Array(WorkerEndpoint),
        worker_splits : Hash(WorkerEndpoint, Array(String))?,
        explicit_reducers : Array(WorkerEndpoint)?,
        pool : Arrow::MemoryPool,
        headers : Hash(String, String),
        allow_partial : Bool,
        warnings : Array(DistributedWarning),
        warnings_mutex : Sync::Mutex,
      ) : Array(Arrow::RecordBatch)
        join = dist_plan.join_node.not_nil!
        left_plan = dist_plan.left_plan.not_nil!
        right_plan = dist_plan.right_plan.not_nil!

        reducers = resolve_shuffle_reducers(explicit_reducers) || workers
        num_parts = Math.max(1, reducers.size)

        stage1_left_id = next_stage_id
        stage1_right_id = next_stage_id
        stage2_id : String? = nil

        req_left = StageRequest.new(
          stage_id: stage1_left_id,
          substrait_bytes: Substrait.to_bytes(left_plan),
          num_partitions: num_parts,
          hash_key_columns: dist_plan.left_hash_key_columns,
          stage_mode: StageMode::Normal,
        )
        req_right = StageRequest.new(
          stage_id: stage1_right_id,
          substrait_bytes: Substrait.to_bytes(right_plan),
          num_partitions: num_parts,
          hash_key_columns: dist_plan.right_hash_key_columns,
          stage_mode: StageMode::Normal,
        )

        begin
          left_schema, healthy_left = dispatch_stage(
            req_left,
            workers,
            headers,
            allow_partial: allow_partial,
            warnings: warnings,
            warnings_mutex: warnings_mutex,
            worker_splits: worker_splits,
          )
          right_schema, healthy_right = dispatch_stage(
            req_right,
            workers,
            headers,
            allow_partial: allow_partial,
            warnings: warnings,
            warnings_mutex: warnings_mutex,
            worker_splits: worker_splits,
          )

          if healthy_left.empty? && healthy_right.empty?
            empty_exec = Physical::EmptyExec.new(join.schema)
            return run_coordinator_post_plan(dist_plan, empty_exec, pool)
          end

          s2_id = next_stage_id
          stage2_id = s2_id
          join_sub_bytes = Substrait.to_bytes(join)
          left_sch_bytes = Arrow::Flight::WireCodec.encode_schema(left_schema)
          right_sch_bytes = Arrow::Flight::WireCodec.encode_schema(right_schema)

          s2_done = Channel({WorkerEndpoint, Exception?}).new(reducers.size)
          reducers.each_with_index do |reducer_ep, part_id|
            left_up = healthy_left.map do |w_ep|
              UpstreamShuffleSource.new(w_ep.worker_id, w_ep.host, w_ep.port, "shuffle:#{stage1_left_id}:#{part_id}")
            end
            right_up = healthy_right.map do |w_ep|
              UpstreamShuffleSource.new(w_ep.worker_id, w_ep.host, w_ep.port, "shuffle:#{stage1_right_id}:#{part_id}")
            end

            req2 = StageRequest.new(
              stage_id: s2_id,
              substrait_bytes: join_sub_bytes,
              num_partitions: 1,
              stage_mode: StageMode::PartitionedJoin,
              upstream_sources: left_up,
              partial_schema_bytes: left_sch_bytes,
              right_upstream_sources: right_up,
              right_schema_bytes: right_sch_bytes,
              join_interval: join.interval,
            )
            action2 = Arrow::Flight::Action.new("execute_stage", req2.to_proto)

            @execution_context.spawn do
              err : Exception? = nil
              begin
                execute_action_with_retry(reducer_ep, action2, headers)
              rescue ex
                err = ex
              end
              s2_done.send({reducer_ep, err})
            end
          end

          healthy_s2 = collect_reducer_results(s2_done, reducers.size, allow_partial, warnings, warnings_mutex)
          s2_sources = healthy_s2.map { |ep| {ep, Arrow::Flight::Ticket.new("shuffle:#{s2_id}:0")} }
          exchange = FlightExchangeExec.new(
            join.schema,
            s2_sources,
            client_pool: @client_pool,
            headers: headers,
            max_retries: @max_retries,
            allow_partial_results: allow_partial,
            warnings: warnings,
            warnings_mutex: warnings_mutex,
          )
          run_coordinator_post_plan(dist_plan, exchange, pool)
        ensure
          clear_stage_on_workers(stage1_left_id, workers, headers)
          clear_stage_on_workers(stage1_right_id, workers, headers)
          if s2 = stage2_id
            clear_stage_on_workers(s2, reducers, headers)
          end
        end
      end

      # Executes GlobalSort (`ORDER BY` without `LIMIT`):
      # 1. Each worker sorts its partition locally.
      # 2. Coordinator opens one sorted `FlightExchangeExec` per worker and
      #    performs a streaming k-way merge-sort via `KWayMergeSortExec`.
      private def execute_global_sort(
        dist_plan : DistributedPlan,
        workers : Array(WorkerEndpoint),
        worker_splits : Hash(WorkerEndpoint, Array(String))?,
        pool : Arrow::MemoryPool,
        headers : Hash(String, String),
        allow_partial : Bool,
        warnings : Array(DistributedWarning),
        warnings_mutex : Sync::Mutex,
      ) : Array(Arrow::RecordBatch)
        sort_node = dist_plan.sort_node.not_nil!
        sources = build_worker_substrait_sources(dist_plan.worker_plan, workers, worker_splits)

        per_worker_execs = sources.map do |ep, ticket|
          FlightExchangeExec.new(
            sort_node.schema,
            [{ep, ticket}],
            client_pool: @client_pool,
            headers: headers,
            max_retries: @max_retries,
            allow_partial_results: allow_partial,
            warnings: warnings,
            warnings_mutex: warnings_mutex,
          ).as(ExecutionPlan)
        end

        phys_sort_exprs = sort_node.exprs.map do |se|
          Physical::PhysicalSortExpr.new(
            PhysicalExprCompiler.compile(se.expr, sort_node.schema),
            asc: se.asc?,
            nulls_first: se.nulls_first?,
          )
        end

        merge_exec = KWayMergeSortExec.new(per_worker_execs, phys_sort_exprs, sort_node.schema)
        run_coordinator_post_ancestors_plan(dist_plan, merge_exec, pool)
      end

      # Executes DistributedWindow:
      # - When `PARTITION BY` keys exist AND reduce workers / hash shuffle is enabled,
      #   hash-shuffles minimal projected+filtered rows by `PARTITION BY` keys to
      #   reduce workers executing `StageMode::PartitionedWindow` in parallel!
      # - Otherwise gathers minimal projected+filtered rows to coordinator for
      #   exact global `WindowExec`.
      private def execute_distributed_window(
        dist_plan : DistributedPlan,
        workers : Array(WorkerEndpoint),
        worker_splits : Hash(WorkerEndpoint, Array(String))?,
        use_hash_shuffle : Bool,
        explicit_reducers : Array(WorkerEndpoint)?,
        pool : Arrow::MemoryPool,
        headers : Hash(String, String),
        allow_partial : Bool,
        warnings : Array(DistributedWarning),
        warnings_mutex : Sync::Mutex,
      ) : Array(Arrow::RecordBatch)
        win_node = dist_plan.window_node.not_nil!
        reducers = if !dist_plan.hash_key_columns.empty? && (use_hash_shuffle || explicit_reducers)
                     resolve_shuffle_reducers(explicit_reducers)
                   else
                     nil
                   end

        if red = reducers
          stage1_id = next_stage_id
          stage2_id : String? = nil
          req1 = StageRequest.new(
            stage_id: stage1_id,
            substrait_bytes: Substrait.to_bytes(win_node.input),
            num_partitions: red.size,
            hash_key_columns: dist_plan.hash_key_columns,
            stage_mode: StageMode::Normal,
          )

          begin
            in_schema, healthy_s1 = dispatch_stage(
              req1,
              workers,
              headers,
              allow_partial: allow_partial,
              warnings: warnings,
              warnings_mutex: warnings_mutex,
              worker_splits: worker_splits,
            )
            if healthy_s1.empty?
              empty_exec = Physical::EmptyExec.new(win_node.schema)
              return run_coordinator_post_ancestors_plan(dist_plan, empty_exec, pool)
            end

            s2_id = next_stage_id
            stage2_id = s2_id
            win_sub_bytes = Substrait.to_bytes(win_node)
            in_sch_bytes = Arrow::Flight::WireCodec.encode_schema(in_schema)

            s2_done = Channel({WorkerEndpoint, Exception?}).new(red.size)
            red.each_with_index do |reducer_ep, part_id|
              upstream = healthy_s1.map do |w_ep|
                UpstreamShuffleSource.new(w_ep.worker_id, w_ep.host, w_ep.port, "shuffle:#{stage1_id}:#{part_id}")
              end
              req2 = StageRequest.new(
                stage_id: s2_id,
                substrait_bytes: win_sub_bytes,
                num_partitions: 1,
                stage_mode: StageMode::PartitionedWindow,
                upstream_sources: upstream,
                partial_schema_bytes: in_sch_bytes,
              )
              action2 = Arrow::Flight::Action.new("execute_stage", req2.to_proto)
              @execution_context.spawn do
                err : Exception? = nil
                begin
                  execute_action_with_retry(reducer_ep, action2, headers)
                rescue ex
                  err = ex
                end
                s2_done.send({reducer_ep, err})
              end
            end

            healthy_s2 = collect_reducer_results(s2_done, red.size, allow_partial, warnings, warnings_mutex)
            s2_sources = healthy_s2.map { |ep| {ep, Arrow::Flight::Ticket.new("shuffle:#{s2_id}:0")} }
            exchange = FlightExchangeExec.new(
              win_node.schema,
              s2_sources,
              client_pool: @client_pool,
              headers: headers,
              max_retries: @max_retries,
              allow_partial_results: allow_partial,
              warnings: warnings,
              warnings_mutex: warnings_mutex,
            )
            return run_coordinator_post_ancestors_plan(dist_plan, exchange, pool)
          ensure
            clear_stage_on_workers(stage1_id, workers, headers)
            if s2 = stage2_id
              clear_stage_on_workers(s2, red, headers)
            end
          end
        end

        # Gather minimal projected+filtered columns for global WindowExec on coordinator
        execute_substrait_stage_and_merge(
          dist_plan,
          workers,
          worker_splits,
          pool,
          headers,
          allow_partial,
          warnings,
          warnings_mutex,
        )
      end

      # Executes DistributedSetOp (`UNION`, `UNION ALL`, `INTERSECT`, `EXCEPT`):
      # Evaluates left and right branches across workers (pushing local `Distinct`
      # down on distinct set-ops for reduced network shuffle) and executes the
      # exact global `SetOpExec` + coordinator post-plan!
      private def execute_distributed_set_op(
        dist_plan : DistributedPlan,
        workers : Array(WorkerEndpoint),
        worker_splits : Hash(WorkerEndpoint, Array(String))?,
        use_hash_shuffle : Bool,
        reduce_workers : Array(WorkerEndpoint)?,
        pool : Arrow::MemoryPool,
        headers : Hash(String, String),
        allow_partial : Bool,
        warnings : Array(DistributedWarning),
        warnings_mutex : Sync::Mutex,
      ) : Array(Arrow::RecordBatch)
        set_op = dist_plan.set_op_node.not_nil!
        left_plan = dist_plan.left_plan.not_nil!
        right_plan = dist_plan.right_plan.not_nil!

        # For distinct set-ops, pushing local Distinct down onto each branch shrinks network traffic
        left_branch : LogicalPlan = !set_op.all? && simple_leaf_branch?(left_plan) ? Plan::Distinct.new(left_plan) : left_plan
        right_branch : LogicalPlan = !set_op.all? && simple_leaf_branch?(right_plan) ? Plan::Distinct.new(right_plan) : right_plan

        owned_batches = [] of Arrow::RecordBatch
        begin
          left_exec = build_branch_exec(
            left_branch,
            workers,
            worker_splits,
            use_hash_shuffle,
            reduce_workers,
            pool,
            headers,
            allow_partial,
            warnings,
            warnings_mutex,
            owned_batches,
          )
          right_exec = build_branch_exec(
            right_branch,
            workers,
            worker_splits,
            use_hash_shuffle,
            reduce_workers,
            pool,
            headers,
            allow_partial,
            warnings,
            warnings_mutex,
            owned_batches,
          )

          set_exec = Physical::SetOpExec.create(left_exec, right_exec, set_op.kind, set_op.schema, all: set_op.all?)
          run_coordinator_post_plan(dist_plan, set_exec, pool)
        ensure
          owned_batches.each(&.release)
        end
      end

      # Returns `true` if `node` is a unary chain of `Filter`/`Projection` over a leaf `TableScan` or `EmptyRelation`.
      private def simple_leaf_branch?(node : LogicalPlan) : Bool
        case node
        when Plan::TableScan, Plan::EmptyRelation
          true
        when Plan::Filter, Plan::Projection
          simple_leaf_branch?(node.children[0])
        else
          false
        end
      end

      # Builds an `ExecutionPlan` for one input branch of a distributed `SetOp` or nested join fallback.
      private def build_branch_exec(
        branch : LogicalPlan,
        workers : Array(WorkerEndpoint),
        worker_splits : Hash(WorkerEndpoint, Array(String))?,
        use_hash_shuffle : Bool,
        reduce_workers : Array(WorkerEndpoint)?,
        pool : Arrow::MemoryPool,
        headers : Hash(String, String),
        allow_partial : Bool,
        warnings : Array(DistributedWarning),
        warnings_mutex : Sync::Mutex,
        owned_batches : Array(Arrow::RecordBatch),
      ) : ExecutionPlan
        if simple_leaf_branch?(branch) || (branch.is_a?(Plan::Distinct) && simple_leaf_branch?(branch.input))
          sources = build_worker_substrait_sources(branch, workers, worker_splits)
          FlightExchangeExec.new(
            branch.schema,
            sources,
            client_pool: @client_pool,
            headers: headers,
            max_retries: @max_retries,
            allow_partial_results: allow_partial,
            warnings: warnings,
            warnings_mutex: warnings_mutex,
          )
        else
          sub_dist = @planner.plan(branch)
          sub_batches = execute_distributed_plan(
            sub_dist,
            workers,
            worker_splits,
            pool,
            use_hash_shuffle,
            reduce_workers,
            headers,
            allow_partial,
            warnings,
            warnings_mutex,
          )
          owned_batches.concat(sub_batches)
          Physical::MemorySourceExec.new(branch.schema, sub_batches)
        end
      end

      # Collects Stage-2 reducer action results, recording warnings under `allow_partial` or raising the first error.
      private def collect_reducer_results(
        done : Channel({WorkerEndpoint, Exception?}),
        count : Int32,
        allow_partial : Bool,
        warnings : Array(DistributedWarning),
        warnings_mutex : Sync::Mutex,
      ) : Array(WorkerEndpoint)
        healthy = [] of WorkerEndpoint
        first_err : Exception? = nil
        count.times do
          ep, ex = done.receive
          if ex
            if allow_partial
              warnings_mutex.synchronize do
                warnings << DistributedWarning.new(
                  "reducer_unavailable",
                  "Reduce worker #{ep.worker_id} failed: #{ex.message || ex.class.name}",
                  worker_id: ep.worker_id,
                )
              end
            else
              first_err ||= ex
            end
          else
            healthy << ep
          end
        end
        raise first_err if first_err
        healthy
      end

      # Ships `dist_plan.worker_plan` via Substrait to `workers`, pulls results via `FlightExchangeExec`, and runs Stage 2.
      private def execute_substrait_stage_and_merge(
        dist_plan : DistributedPlan,
        workers : Array(WorkerEndpoint),
        worker_splits : Hash(WorkerEndpoint, Array(String))?,
        pool : Arrow::MemoryPool,
        headers : Hash(String, String),
        allow_partial : Bool,
        warnings : Array(DistributedWarning),
        warnings_mutex : Sync::Mutex,
      ) : Array(Arrow::RecordBatch)
        sources = build_worker_substrait_sources(dist_plan.worker_plan, workers, worker_splits)
        exchange = FlightExchangeExec.new(
          dist_plan.worker_plan.schema,
          sources,
          client_pool: @client_pool,
          headers: headers,
          max_retries: @max_retries,
          allow_partial_results: allow_partial,
          warnings: warnings,
          warnings_mutex: warnings_mutex,
        )
        run_coordinator_post_plan(dist_plan, exchange, pool)
      end

      # Evaluates a nested join fallback by executing each join branch recursively and joining on the coordinator.
      private def execute_nested_join_fallback(
        dist_plan : DistributedPlan,
        workers : Array(WorkerEndpoint),
        worker_splits : Hash(WorkerEndpoint, Array(String))?,
        use_hash_shuffle : Bool,
        reduce_workers : Array(WorkerEndpoint)?,
        pool : Arrow::MemoryPool,
        headers : Hash(String, String),
        allow_partial : Bool,
        warnings : Array(DistributedWarning),
        warnings_mutex : Sync::Mutex,
      ) : Array(Arrow::RecordBatch)
        owned_batches = [] of Arrow::RecordBatch
        begin
          join_exec : ExecutionPlan = case wp = dist_plan.worker_plan
          when Plan::Join
            left_exec = build_branch_exec(
              wp.left, workers, worker_splits, use_hash_shuffle, reduce_workers,
              pool, headers, allow_partial, warnings, warnings_mutex, owned_batches,
            )
            right_exec = build_branch_exec(
              wp.right, workers, worker_splits, use_hash_shuffle, reduce_workers,
              pool, headers, allow_partial, warnings, warnings_mutex, owned_batches,
            )
            left_keys = wp.on.map { |lk, _| wp.left.schema.index_of(lk) }
            right_keys = wp.on.map { |_, rk| wp.right.schema.index_of(rk) }
            if iv = wp.interval
              unless wp.join_type.inner?
                raise UnsupportedError.new("SymmetricHashJoinExec currently supports Inner joins, got #{wp.join_type}")
              end
              Physical::SymmetricHashJoinExec.new(left_exec, right_exec, left_keys, right_keys, wp.schema, iv)
            else
              Physical::HashJoinExec.new(
                left_exec, right_exec, left_keys, right_keys, wp.join_type, wp.schema,
                filter: Physical::JoinFilter.for(wp, left_exec.schema, right_exec.schema)
              )
            end
          when Plan::CrossJoin
            left_exec = build_branch_exec(
              wp.left, workers, worker_splits, use_hash_shuffle, reduce_workers,
              pool, headers, allow_partial, warnings, warnings_mutex, owned_batches,
            )
            right_exec = build_branch_exec(
              wp.right, workers, worker_splits, use_hash_shuffle, reduce_workers,
              pool, headers, allow_partial, warnings, warnings_mutex, owned_batches,
            )
            Physical::CrossJoinExec.new(left_exec, right_exec, wp.schema)
          else
            raise Error.new("Unexpected worker_plan #{wp.class} in execute_nested_join_fallback")
          end
          run_coordinator_post_plan(dist_plan, join_exec, pool)
        ensure
          owned_batches.each(&.release)
        end
      end

      # Builds `{WorkerEndpoint, Ticket}` pairs carrying the Substrait-encoded `plan` and any per-worker cold file splits.
      private def build_worker_substrait_sources(
        plan : LogicalPlan,
        workers : Array(WorkerEndpoint),
        worker_splits : Hash(WorkerEndpoint, Array(String))?,
      ) : Array({WorkerEndpoint, Arrow::Flight::Ticket})
        base_ticket = make_substrait_ticket(plan)
        return workers.map { |ep| {ep, base_ticket} } unless worker_splits

        workers.map do |ep|
          files = worker_splits[ep]? || [] of String
          {ep, wrap_ticket_with_files(base_ticket, files)}
        end
      end

      # Prepends a NUL-delimited `files:<json>` header to `inner` so the worker restricts cold scans to `files`.
      private def wrap_ticket_with_files(inner : Arrow::Flight::Ticket, files : Array(String)) : Arrow::Flight::Ticket
        prefix = "files:#{files.to_json}".to_slice
        io = IO::Memory.new(prefix.size + 1 + inner.ticket.size)
        io.write(prefix)
        io.write_byte(0_u8)
        io.write(inner.ticket)
        Arrow::Flight::Ticket.new(io.to_slice)
      end

      # Binds `stage_input_exec` into `dist_plan.coordinator_post_plan` and executes it on the coordinator.
      private def run_coordinator_post_plan(
        dist_plan : DistributedPlan,
        stage_input_exec : ExecutionPlan,
        pool : Arrow::MemoryPool,
      ) : Array(Arrow::RecordBatch)
        bound_plan = dist_plan.bind_coordinator_plan(stage_input_exec)
        execute_bound_coordinator_plan(bound_plan, pool)
      end

      # Binds `stage_input_exec` below `dist_plan.post_stage_ancestors` and executes the remaining spine on the coordinator.
      private def run_coordinator_post_ancestors_plan(
        dist_plan : DistributedPlan,
        stage_input_exec : ExecutionPlan,
        pool : Arrow::MemoryPool,
      ) : Array(Arrow::RecordBatch)
        bound_plan = dist_plan.bind_post_ancestors_plan(stage_input_exec)
        execute_bound_coordinator_plan(bound_plan, pool)
      end

      # Compiles and executes a coordinator-bound `LogicalPlan` to collect final `Arrow::RecordBatch`es.
      private def execute_bound_coordinator_plan(
        bound_plan : LogicalPlan,
        pool : Arrow::MemoryPool,
      ) : Array(Arrow::RecordBatch)
        runtime = RuntimeEnv.new(memory_pool: pool, execution_context: @execution_context)
        coord_session = Session.new(runtime)
        phys = coord_session.planner.create_physical_plan(bound_plan, runtime, coord_session.config)
        phys = coord_session.physical_optimizer.optimize(phys, PhysicalOptimizerConfig.new(target_partitions: 1))
        if phys.output_partitions > 1
          phys = Physical::CoalescePartitionsExec.new(phys)
        end
        ctx = TaskContext.new(runtime, query_timeout: @leg_timeout)
        phys.execute(0, ctx).collect_batches
      end

      # Discovers table schemas from `workers` via `ListFlights` to construct a planning `Session`.
      private def build_schema_session(
        workers : Array(WorkerEndpoint),
        pool : Arrow::MemoryPool,
        headers : Hash(String, String),
      ) : Session
        sess = Session.new(RuntimeEnv.new(memory_pool: pool, execution_context: @execution_context))
        last_err : Exception? = nil
        workers.each do |ep|
          begin
            flights = @client_pool.with_client(ep.host, ep.port) do |client|
              client.list_flights(headers: headers)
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
        raise last_err || Error.new("Could not discover table schemas from any distributed worker")
      end

      # Merges coordinator default headers, tenant ID, bearer token, and per-call overrides.
      private def build_headers(
        tenant_id : String? = nil,
        headers : Hash(String, String)? = nil,
      ) : Hash(String, String)
        merged = {} of String => String
        @headers.each { |k, v| merged[k.downcase] = v }
        eff_tenant = tenant_id || @tenant_id
        merged["x-tenant-id"] = eff_tenant if eff_tenant
        if tok = @auth_token
          merged["authorization"] = tok.starts_with?("Bearer ") ? tok : "Bearer #{tok}"
        end
        if extra = headers
          extra.each { |k, v| merged[k.downcase] = v }
        end
        merged
      end

      # Encodes `plan` as a `"substrait:<protobuf_bytes>"` Arrow Flight `Ticket`.
      private def make_substrait_ticket(plan : LogicalPlan) : Arrow::Flight::Ticket
        substrait_bytes = Substrait.to_bytes(plan)
        ticket_io = IO::Memory.new(10 + substrait_bytes.size)
        ticket_io.write("substrait:".to_slice)
        ticket_io.write(substrait_bytes)
        Arrow::Flight::Ticket.new(ticket_io.to_slice)
      end

      # Allocates a monotonically increasing unique stage identifier (`"stage-1"`, `"stage-2"`, ...).
      private def next_stage_id : String
        "stage-#{@stage_counter.add(1) + 1}"
      end

      # Queries `GetFlightInfo` on `endpoint` to decode the output `Arrow::Schema` for `descriptor`.
      private def probe_schema(
        endpoint : WorkerEndpoint,
        descriptor : Arrow::Flight::FlightDescriptor,
        headers : Hash(String, String),
      ) : Arrow::Schema
        with_reconnect(endpoint) do |client|
          info = client.get_flight_info(descriptor, headers: headers)
          Arrow::Flight::WireCodec.decode_schema(info.schema_bytes)
        end
      end

      # Yields a client, again with another connection if it is lost. The pool only does so
      # if the worker can't have handled the request, so this is for what may happen twice.
      private def with_reconnect(ep : WorkerEndpoint, & : Arrow::Flight::FlightClient -> T) : T forall T
        attempts = 0
        loop do
          attempts += 1
          begin
            return @client_pool.with_client(ep.host, ep.port) { |client| yield client }
          rescue ex : IO::Error | OpenSSL::SSL::Error
            raise ex if ex.is_a?(IO::TimeoutError) || attempts > @max_retries
            sleep 10.milliseconds
          end
        end
      end

      # Executes a Flight `DoAction` RPC against `ep` with up to `@max_retries` retries on transient errors.
      private def execute_action_with_retry(
        ep : WorkerEndpoint,
        action : Arrow::Flight::Action,
        headers : Hash(String, String),
      ) : Array(Arrow::Flight::ActionResult)
        attempts = 0
        loop do
          attempts += 1
          begin
            return @client_pool.with_client(ep.host, ep.port) do |client|
              client.do_action(action, headers: headers)
            end
          rescue ex
            raise ex if attempts > @max_retries
            sleep 10.milliseconds
          end
        end
      end

      # Dispatches `DoAction("execute_stage")` in parallel across `workers` and returns `{stage_schema, healthy_workers}`.
      private def dispatch_stage(
        req : StageRequest,
        workers : Array(WorkerEndpoint),
        headers : Hash(String, String),
        allow_partial : Bool = false,
        warnings : Array(DistributedWarning)? = nil,
        warnings_mutex : Sync::Mutex? = nil,
        worker_splits : Hash(WorkerEndpoint, Array(String))? = nil,
      ) : {Arrow::Schema, Array(WorkerEndpoint)}
        default_payload = worker_splits ? nil : req.to_proto
        done = Channel({WorkerEndpoint, Arrow::Schema?, Exception?}).new(workers.size)

        workers.each do |ep|
          payload = if splits = worker_splits
                      files = splits[ep]? || [] of String
                      req.with_assigned_files(files).to_proto
                    else
                      default_payload || req.to_proto
                    end
          action = Arrow::Flight::Action.new("execute_stage", payload)

          @execution_context.spawn do
            schema : Arrow::Schema? = nil
            err : Exception? = nil
            begin
              res = execute_action_with_retry(ep, action, headers)
              raise Error.new("Worker #{ep.worker_id} returned no schema from execute_stage") if res.empty?
              schema = Arrow::Flight::WireCodec.decode_schema(res[0].body)
            rescue ex
              err = ex
            end
            done.send({ep, schema, err})
          end
        end

        stage_schema : Arrow::Schema? = nil
        first_error : Exception? = nil
        healthy = [] of WorkerEndpoint
        workers.size.times do
          ep, sch, ex = done.receive
          if ex
            if allow_partial
              if wl = warnings
                w = DistributedWarning.new(
                  "worker_unavailable",
                  "Worker #{ep.worker_id} (#{ep.host}:#{ep.port}) stage failed: #{ex.message || ex.class.name}",
                  worker_id: ep.worker_id,
                )
                if mtx = warnings_mutex
                  mtx.synchronize { wl << w }
                else
                  wl << w
                end
              end
            else
              first_error ||= ex
            end
          else
            stage_schema ||= sch
            healthy << ep
          end
        end

        raise first_error if first_error
        if s = stage_schema
          {s, healthy}
        elsif allow_partial
          {Arrow::Schema.new([] of Arrow::Field), healthy}
        else
          raise Error.new("No worker returned a schema for stage #{req.stage_id}")
        end
      end

      # Sends best-effort `DoAction("clear_stage")` in parallel to release shuffle buffers on `workers`.
      private def clear_stage_on_workers(
        stage_id : String,
        workers : Array(WorkerEndpoint),
        headers : Hash(String, String),
      ) : Nil
        action = Arrow::Flight::Action.new("clear_stage", stage_id.to_slice)
        wg = WaitGroup.new(workers.size)

        workers.each do |ep|
          @execution_context.spawn do
            begin
              @client_pool.with_client(ep.host, ep.port) do |client|
                client.do_action(action, headers: headers)
              end
            rescue
              # Best-effort cleanup; TTL reaper guarantees bounded worker RAM on failures
            ensure
              wg.done
            end
          end
        end

        wg.wait
      end

      # Sends best-effort `DoAction("clear_broadcast")` in parallel to deregister `table_name` on `workers`.
      private def clear_broadcast_on_workers(
        table_name : String,
        workers : Array(WorkerEndpoint),
        headers : Hash(String, String),
      ) : Nil
        action = Arrow::Flight::Action.new("clear_broadcast", table_name.to_slice)
        wg = WaitGroup.new(workers.size)

        workers.each do |ep|
          @execution_context.spawn do
            begin
              @client_pool.with_client(ep.host, ep.port) do |client|
                client.do_action(action, headers: headers)
              end
            rescue
            ensure
              wg.done
            end
          end
        end

        wg.wait
      end

      # Executes `exchange` partition `0` and collects all emitted `Arrow::RecordBatch`es.
      private def collect_exchange(exchange : FlightExchangeExec, pool : Arrow::MemoryPool) : Array(Arrow::RecordBatch)
        ctx = TaskContext.new(RuntimeEnv.new(memory_pool: pool, execution_context: @execution_context))
        exchange.execute(0, ctx).collect_batches
      end
    end
  end
end
