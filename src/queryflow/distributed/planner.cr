require "queryflow-engine"
require "queryflow-substrait"

module QueryFlow
  module Distributed
    # Classification of the multi-stage execution strategy chosen by `DistributedPlanner`.
    enum DistributedStageKind
      # Pure scan, filter, and projection pushed to workers with no global shuffle or merge.
      ScanOnly
      # Two-phase `Partial -> Final` hash aggregation across workers and coordinator/reducers.
      PartialFinalAggregate
      # Local Top-N (`Sort + Limit`) on each worker followed by global merge-sort and limit.
      TopN
      # Local deduplication on each worker followed by global `Distinct` on the coordinator.
      Distinct
      # Small right-side table broadcast to all workers scanning the large left side.
      BroadcastHashJoin
      # Both join inputs hash-shuffled on join keys across Stage-2 reduce workers.
      PartitionedHashJoin
      # Local sort on each worker merged via streaming `KWayMergeSortExec` on the coordinator.
      GlobalSort
      # Local `LIMIT skip + fetch` on each worker followed by global `OFFSET / LIMIT`.
      GlobalLimit
      # Window functions executed either hash-partitioned on `PARTITION BY` keys or globally.
      DistributedWindow
      # Distributed `UNION [ALL]`, `INTERSECT [ALL]`, or `EXCEPT [ALL]` across workers.
      DistributedSetOp
    end

    # Builds matching Stage-1 `AggregateMode::Partial` and Stage-2
    # `AggregateMode::Final` `HashAggregateExec` operators from any `Plan::Aggregate`
    # using `queryflow-engine`'s vectorized mergeable accumulators (`COUNT`, `SUM`,
    # `MIN`, `MAX`, `AVG`, `STDDEV_*`, `VARIANCE_*`, `APPROX_COUNT_DISTINCT` HLL,
    # `APPROX_PERCENTILE` TDigest, `COUNT(DISTINCT)`, `STRING_AGG`, `ARRAY_AGG`).
    #
    # ```
    # if QueryFlow::Distributed::PartialAggregateBuilder.supports_partial_merge?(agg_node)
    #   partial_schema = QueryFlow::Distributed::PartialAggregateBuilder.partial_schema_for(agg_node)
    #   partial_exec = QueryFlow::Distributed::PartialAggregateBuilder.build_partial(agg_node, child_exec)
    # end
    # ```
    module PartialAggregateBuilder
      extend self

      # Returns `true` when `agg` is a bounded, non-windowed final aggregate whose
      # expressions all support two-phase `Partial -> Final` accumulator merging.
      def supports_partial_merge?(agg : Plan::Aggregate) : Bool
        return false unless agg.window.nil? && agg.emit_mode.final? && agg.boundedness.bounded?
        agg.aggr_exprs.all? do |expr|
          unwrapped = expr.is_a?(AliasExpr) ? expr.expr : expr
          unwrapped.is_a?(AggregateExpr) && AccumulatorFactory.supports_partial_merge?(unwrapped.func)
        end
      end

      # Builds the intermediate Arrow schema emitted by Stage-1 `Partial`
      # aggregation (group key columns followed by serialized accumulator state columns).
      def partial_schema_for(agg : Plan::Aggregate) : Arrow::Schema
        in_schema = agg.input.schema
        partial_fields = [] of Arrow::Field

        agg.group_exprs.each_with_index do |_, idx|
          partial_fields << agg.schema[idx]
        end

        agg.aggr_exprs.each_with_index do |a, a_idx|
          unwrapped = a.is_a?(AliasExpr) ? a.expr.as(AggregateExpr) : a.as(AggregateExpr)
          arg_dt = unwrapped.expr.try(&.data_type(in_schema))
          AccumulatorFactory.state_types(unwrapped.func, arg_dt).each_with_index do |st_dt, s_idx|
            partial_fields << Arrow::Field.new("__state_#{a_idx}_#{s_idx}", st_dt, nullable: true)
          end
        end

        Arrow::Schema.new(partial_fields)
      end

      # Constructs the Stage-1 `AggregateMode::Partial` physical hash aggregate
      # operator over `child_exec`.
      def build_partial(agg : Plan::Aggregate, child_exec : ExecutionPlan) : Physical::HashAggregateExec
        in_schema = child_exec.schema
        group_exprs = Array(PhysicalExpr).new(agg.group_exprs.size)
        agg.group_exprs.each do |g|
          group_exprs << PhysicalExprCompiler.compile(g, in_schema)
        end

        aggr_specs = Array(Physical::PhysicalAggregateSpec).new(agg.aggr_exprs.size)
        agg.aggr_exprs.each do |a|
          unwrapped = a.is_a?(AliasExpr) ? a.expr.as(AggregateExpr) : a.as(AggregateExpr)
          arg_phys = unwrapped.expr.try { |e| PhysicalExprCompiler.compile(e, in_schema) }
          aggr_specs << Physical::PhysicalAggregateSpec.new(
            unwrapped.func,
            arg_phys,
            a.output_name,
            quantile: unwrapped.quantile,
            delimiter: unwrapped.delimiter,
          )
        end

        partial_schema = partial_schema_for(agg)
        Physical::HashAggregateExec.new(
          child_exec,
          group_exprs,
          aggr_specs,
          partial_schema,
          nil,
          Physical::AggregateMode::Partial,
        )
      end

      # Constructs the Stage-2 `AggregateMode::Final` physical hash aggregate
      # operator merging partial state batches from `partial_input_exec`.
      def build_final(agg : Plan::Aggregate, partial_input_exec : ExecutionPlan) : Physical::HashAggregateExec
        in_schema = agg.input.schema
        final_groups = Array(PhysicalExpr).new(agg.group_exprs.size) do |idx|
          f = agg.schema[idx]
          PhysicalColumn.new(f.name, idx, f.data_type, f.nullable?).as(PhysicalExpr)
        end

        col_cursor = agg.group_exprs.size
        final_specs = Array(Physical::PhysicalAggregateSpec).new(agg.aggr_exprs.size)
        agg.aggr_exprs.each do |a|
          unwrapped = a.is_a?(AliasExpr) ? a.expr.as(AggregateExpr) : a.as(AggregateExpr)
          arg_dt = unwrapped.expr.try(&.data_type(in_schema))
          st_types = AccumulatorFactory.state_types(unwrapped.func, arg_dt)
          st_indices = Array(Int32).new(st_types.size) do |k|
            col_cursor + k
          end
          col_cursor += st_types.size

          final_specs << Physical::PhysicalAggregateSpec.new(
            unwrapped.func,
            nil,
            a.output_name,
            arg_type: arg_dt,
            state_indices: st_indices,
            quantile: unwrapped.quantile,
            delimiter: unwrapped.delimiter,
          )
        end

        Physical::HashAggregateExec.new(
          partial_input_exec,
          final_groups,
          final_specs,
          agg.schema,
          nil,
          Physical::AggregateMode::Final,
        )
      end
    end

    # Placeholder `TableProvider` inserted at the boundary of a coordinator
    # post-exchange `LogicalPlan` before binding a live `ExecutionPlan`.
    class PlaceholderStageTable
      include TableProvider

      # Output Arrow schema expected at the stage boundary.
      getter schema : Arrow::Schema

      # Creates a placeholder stage table carrying `schema`.
      def initialize(@schema : Arrow::Schema)
      end

      # Returns `Boundedness::Bounded`.
      def boundedness : Boundedness
        Boundedness::Bounded
      end

      # Always raises `Error`; must be replaced via `DistributedPlan#bind_coordinator_plan` before execution.
      def scan(
        projection : Array(Int32)?,
        filters : Array(LogicalExpr),
        fetch : Int64?,
      ) : ExecutionPlan
        raise Error.new("PlaceholderStageTable must be bound to an ExecutionPlan before execution")
      end
    end

    # Schema-only `TableProvider` used during coordinator SQL planning when
    # table statistics are unknown (returns `statistics = nil` so cost-based
    # broadcast join heuristics do not mistake an empty stub for a 0-row table).
    class SchemaOnlyTable
      include TableProvider

      # Arrow schema advertised for SQL planning.
      getter schema : Arrow::Schema

      # Creates a schema-only table provider with unknown statistics.
      def initialize(@schema : Arrow::Schema)
      end

      # Returns `Boundedness::Bounded`.
      def boundedness : Boundedness
        Boundedness::Bounded
      end

      # Returns `nil` so cost-based heuristics do not treat this stub as an empty table.
      def statistics : TableStatistics?
        nil
      end

      # Returns a `Physical::EmptyExec` matching the requested `projection`.
      def scan(
        projection : Array(Int32)?,
        filters : Array(LogicalExpr),
        fetch : Int64?,
      ) : ExecutionPlan
        Physical::EmptyExec.new(projection ? @schema.project(projection) : @schema)
      end
    end

    # `TableProvider` wrapping a pre-built `ExecutionPlan` (e.g. `FlightExchangeExec`
    # or `HashAggregateExec(mode: Final)`) so coordinator post-merge operators
    # (`Filter`/HAVING, `Projection`, `Window`, `Sort`, `Limit`, `Distinct`) execute
    # directly via `PhysicalPlanner`.
    class BoundExecutionTable
      include TableProvider

      # Output Arrow schema of the wrapped `#exec` operator.
      getter schema : Arrow::Schema

      # Pre-built physical execution plan exposed by this table provider.
      getter exec : ExecutionPlan

      # Wraps `exec` as a `TableProvider` using its output schema.
      def initialize(@exec : ExecutionPlan)
        @schema = @exec.schema
      end

      # Delegates boundedness to the wrapped `#exec` operator.
      def boundedness : Boundedness
        @exec.boundedness
      end

      # Returns `#exec` optionally wrapped with `FilterExec`, `ProjectionExec`, and `LimitExec`.
      def scan(
        projection : Array(Int32)?,
        filters : Array(LogicalExpr),
        fetch : Int64?,
      ) : ExecutionPlan
        current : ExecutionPlan = @exec

        unless filters.empty?
          if combined = LogicalExpr.combine_conjuncts(filters)
            pred = PhysicalExprCompiler.compile(combined, current.schema)
            current = Physical::FilterExec.new(current, pred)
          end
        end

        if proj = projection
          in_sch = current.schema
          exprs = Array(PhysicalExpr).new(proj.size) do |i|
            idx = proj[i]
            f = in_sch[idx]
            PhysicalColumn.new(f.name, idx, f.data_type, f.nullable?).as(PhysicalExpr)
          end
          current = Physical::ProjectionExec.new(current, exprs, in_sch.project(proj))
        end

        if f = fetch
          current = Physical::LimitExec.new(current, 0_i64, f)
        end

        current
      end
    end

    # Multi-stage distributed execution plan produced by `DistributedPlanner`.
    #
    # Separates a query into a Stage-1 worker pushdown plan (`#worker_plan`),
    # a Stage-2 coordinator/reducer merge plan (`#coordinator_post_plan`), and
    # metadata describing the chosen `DistributedStageKind`, shuffle key columns,
    # and pushed-down filters and projections.
    #
    # ```
    # planner = QueryFlow::Distributed::DistributedPlanner.new
    # dist_plan = planner.plan_sql(session, "SELECT region, COUNT(*) FROM events GROUP BY region")
    # dist_plan.stage_kind # => QueryFlow::Distributed::DistributedStageKind::PartialFinalAggregate
    # puts dist_plan.explain
    # ```
    class DistributedPlan
      # Reserved placeholder table name substituted by `#bind_coordinator_plan`.
      STAGE_PLACEHOLDER_NAME = "__distributed_stage"

      # Original unoptimized `LogicalPlan` supplied to `DistributedPlanner#plan`.
      getter original_plan : LogicalPlan

      # Optimized `LogicalPlan` produced by `LogicalOptimizer` before stage splitting.
      getter optimized_plan : LogicalPlan

      # Multi-stage execution strategy selected for this query.
      getter stage_kind : DistributedStageKind

      # Stage-1 logical plan shipped to scan workers.
      getter worker_plan : LogicalPlan

      # Stage-2 coordinator/merge logical plan rooted above `PlaceholderStageTable`.
      getter coordinator_post_plan : LogicalPlan

      # Split `Plan::Aggregate` node when `#stage_kind` is `PartialFinalAggregate`.
      getter aggregate_node : Plan::Aggregate?

      # Output column indices used to hash-partition Stage-1 outputs (e.g. GROUP BY or PARTITION BY keys).
      getter hash_key_columns : Array(Int32)

      # Leaf filter predicates pushed down into worker scans.
      getter pushed_filters : Array(LogicalExpr)

      # Leaf column projection index lists pushed down per table name.
      getter pushed_projections : Hash(String, Array(Int32)?)

      # Split `Plan::Join` node when `#stage_kind` is a distributed hash join.
      getter join_node : Plan::Join?

      # Split `Plan::CrossJoin` node when `#stage_kind` is a broadcast cross join.
      getter cross_join_node : Plan::CrossJoin?

      # Split `Plan::SetOp` node when `#stage_kind` is `DistributedSetOp`.
      getter set_op_node : Plan::SetOp?

      # Split `Plan::Window` node when `#stage_kind` is `DistributedWindow`.
      getter window_node : Plan::Window?

      # Split `Plan::Sort` node when `#stage_kind` is `TopN` or `GlobalSort`.
      getter sort_node : Plan::Sort?

      # Split `Plan::Limit` node when `#stage_kind` is `TopN` or `GlobalLimit`.
      getter limit_node : Plan::Limit?

      # Left input logical plan for two-input stages (`Join`, `CrossJoin`, `SetOp`).
      getter left_plan : LogicalPlan?

      # Right input logical plan for two-input stages (`Join`, `CrossJoin`, `SetOp`).
      getter right_plan : LogicalPlan?

      # Hash key column indices on `#left_plan` for `PartitionedHashJoin`.
      getter left_hash_key_columns : Array(Int32)

      # Hash key column indices on `#right_plan` for `PartitionedHashJoin`.
      getter right_hash_key_columns : Array(Int32)

      # Unary ancestor operators sitting strictly above the split stage operator.
      getter post_stage_ancestors : Array(LogicalPlan)

      # Creates a `DistributedPlan` capturing all stage plans and routing metadata.
      def initialize(
        @original_plan : LogicalPlan,
        @optimized_plan : LogicalPlan,
        @stage_kind : DistributedStageKind,
        @worker_plan : LogicalPlan,
        @coordinator_post_plan : LogicalPlan,
        @aggregate_node : Plan::Aggregate? = nil,
        @hash_key_columns : Array(Int32) = [] of Int32,
        @pushed_filters : Array(LogicalExpr) = [] of LogicalExpr,
        @pushed_projections : Hash(String, Array(Int32)?) = {} of String => Array(Int32)?,
        @join_node : Plan::Join? = nil,
        @cross_join_node : Plan::CrossJoin? = nil,
        @set_op_node : Plan::SetOp? = nil,
        @window_node : Plan::Window? = nil,
        @sort_node : Plan::Sort? = nil,
        @limit_node : Plan::Limit? = nil,
        @left_plan : LogicalPlan? = nil,
        @right_plan : LogicalPlan? = nil,
        @left_hash_key_columns : Array(Int32) = [] of Int32,
        @right_hash_key_columns : Array(Int32) = [] of Int32,
        @post_stage_ancestors : Array(LogicalPlan) = [] of LogicalPlan,
      )
      end

      # Returns the final output `Arrow::Schema` of the query.
      def output_schema : Arrow::Schema
        @optimized_plan.schema
      end

      # Replaces the placeholder stage scan inside `coordinator_post_plan` with
      # `BoundExecutionTable.new(stage_input_exec)`.
      def bind_coordinator_plan(stage_input_exec : ExecutionPlan) : LogicalPlan
        bound_provider = BoundExecutionTable.new(stage_input_exec)
        replace_placeholder(@coordinator_post_plan, bound_provider)
      end

      # Binds `stage_input_exec` directly below `@post_stage_ancestors` (used
      # when an operator such as `GlobalSort` k-way merge or partitioned
      # `DistributedWindow` has already been executed before the post-stage spine).
      def bind_post_ancestors_plan(stage_input_exec : ExecutionPlan) : LogicalPlan
        bound_scan : LogicalPlan = Plan::TableScan.new(
          STAGE_PLACEHOLDER_NAME,
          BoundExecutionTable.new(stage_input_exec)
        )
        cur = bound_scan
        @post_stage_ancestors.reverse_each do |anc|
          cur = anc.with_new_children([cur] of LogicalPlan)
        end
        cur
      end

      # Returns a human-readable multi-line description of Stage 1 and Stage 2 plans.
      def explain : String
        String.build do |io|
          io << "DistributedPlan(kind=" << @stage_kind
          unless @hash_key_columns.empty?
            io << ", hash_keys=" << @hash_key_columns
          end
          unless @left_hash_key_columns.empty?
            io << ", left_keys=" << @left_hash_key_columns
          end
          unless @right_hash_key_columns.empty?
            io << ", right_keys=" << @right_hash_key_columns
          end
          io << ")\n"
          io << "  Stage 1 (Worker):\n"
          @worker_plan.describe(io, 2)
          io << "  Stage 2 (Coordinator/Merge):\n"
          @coordinator_post_plan.describe(io, 2)
        end
      end

      # Recursively replaces `STAGE_PLACEHOLDER_NAME` scans in `node` with `bound`.
      private def replace_placeholder(node : LogicalPlan, bound : BoundExecutionTable) : LogicalPlan
        if node.is_a?(Plan::TableScan) && node.table_name == STAGE_PLACEHOLDER_NAME
          return Plan::TableScan.new(STAGE_PLACEHOLDER_NAME, bound, node.projection, node.filters, node.fetch)
        end
        kids = node.children
        return node if kids.empty?
        new_kids = kids.map { |c| replace_placeholder(c, bound) }
        node.with_new_children(new_kids)
      end
    end

    # Automatic multi-stage distributed query planner that decomposes ANY
    # `LogicalPlan` (or SQL query) into a pushdown worker stage + coordinator/
    # reduce merge DAG:
    #
    # - Always runs `LogicalOptimizer` first so filters (time-range, tenant,
    #   scalar predicates) and column projections are pushed into leaf
    #   `TableScan`s (never running `SELECT *`).
    # - `PartialFinalAggregate`: splits `Plan::Aggregate` into Stage 1 `Partial`
    #   on workers + Stage 2 `Final` merge on coordinator or hash-shuffled reducers.
    # - `TopN`: splits `Limit + Sort` into Stage 1 local Top-N on workers +
    #   Stage 2 global merge-sort + limit on coordinator.
    # - `BroadcastHashJoin`: broadcasts small right side (`resources`, `scopes`,
    #   `series`, or tables under byte/row broadcast thresholds) to workers
    #   scanning the large left side.
    # - `PartitionedHashJoin`: hash-shuffles both left and right sides on join
    #   keys across reduce workers (supports all join types including `RIGHT`/`FULL`).
    # - `DistributedSetOp`: executes `UNION [ALL]`, `INTERSECT [ALL]`, and
    #   `EXCEPT [ALL]` across workers with exact final set-op merge on coordinator.
    # - `DistributedWindow`: partitions by `PARTITION BY` keys across reduce
    #   workers when available, or gathers minimal filtered+projected columns
    #   for global window execution on coordinator.
    # - `Distinct`: Stage 1 local Distinct on workers + Stage 2 global Distinct.
    # - `GlobalSort`: unbounded `ORDER BY` without `LIMIT` -> local sort on
    #   workers -> streaming k-way merge-sort on coordinator.
    # - `GlobalLimit`: `LIMIT K` without `ORDER BY` -> `LIMIT K` on workers ->
    #   global `LIMIT K` on coordinator (never returning `(N+1)*K` rows!).
    # - `ScanOnly`: pure scan/filter/projection queries only; NO query with
    #   `JOIN`, `Window`, `SetOp`, `ORDER BY`, or `LIMIT` is ever misclassified
    #   as `ScanOnly`.
    #
    # ```
    # planner = QueryFlow::Distributed::DistributedPlanner.new
    # dist_plan = planner.plan_sql(session, "SELECT region, SUM(val) FROM metrics GROUP BY region")
    # puts dist_plan.explain
    # ```
    class DistributedPlanner
      # Default byte-size ceiling for selecting `BroadcastHashJoin` via table statistics (10 MiB).
      DEFAULT_BROADCAST_THRESHOLD_BYTES = 10_i64 * 1024 * 1024

      # Default row-count ceiling for selecting `BroadcastHashJoin` via table statistics (100,000 rows).
      DEFAULT_BROADCAST_THRESHOLD_ROWS = 100_000_i64

      # Default lowercase table names always treated as small broadcastable dimension tables.
      DEFAULT_BROADCAST_TABLES = Set{"resources", "scopes", "series", "dimensions", "dim", "lookup"}

      # Logical optimizer invoked before decomposing plans into distributed stages.
      getter optimizer : LogicalOptimizer

      # Maximum estimated right-side byte size eligible for `BroadcastHashJoin`.
      getter broadcast_threshold_bytes : Int64

      # Maximum estimated right-side row count eligible for `BroadcastHashJoin`.
      getter broadcast_threshold_rows : Int64

      # Lowercase table names explicitly eligible for `BroadcastHashJoin`.
      getter broadcast_tables : Set(String)

      # Creates a `DistributedPlanner` with optional optimizer and broadcast join thresholds.
      def initialize(
        @optimizer : LogicalOptimizer = LogicalOptimizer.default,
        @broadcast_threshold_bytes : Int64 = DEFAULT_BROADCAST_THRESHOLD_BYTES,
        @broadcast_threshold_rows : Int64 = DEFAULT_BROADCAST_THRESHOLD_ROWS,
        broadcast_tables : Enumerable(String) = DEFAULT_BROADCAST_TABLES,
      )
        @broadcast_tables = Set(String).new
        broadcast_tables.each { |t| @broadcast_tables << t.downcase }
      end

      # Parses `sql` against `session` and decomposes the resulting logical plan
      # into a multi-stage `DistributedPlan`.
      #
      # ```
      # planner = QueryFlow::Distributed::DistributedPlanner.new
      # dist_plan = planner.plan_sql(session, "SELECT host, AVG(cpu) FROM metrics GROUP BY host")
      # ```
      def plan_sql(session : Session, sql : String) : DistributedPlan
        plan(session.sql(sql).build)
      end

      # Bitmask flag indicating a `Plan::Aggregate` exists along the unary spine.
      private MASK_AGG = 1_u8
      # Bitmask flag indicating a `Plan::Limit` exists along the unary spine.
      private MASK_LIMIT = 2_u8
      # Bitmask flag indicating a `Plan::Sort` exists along the unary spine.
      private MASK_SORT = 4_u8
      # Bitmask flag indicating a `Plan::Join` or `Plan::CrossJoin` exists along the spine.
      private MASK_JOIN = 8_u8
      # Bitmask flag indicating a `Plan::SetOp` exists along the spine.
      private MASK_SETOP = 16_u8
      # Bitmask flag indicating a `Plan::Window` exists along the unary spine.
      private MASK_WINDOW = 32_u8
      # Bitmask flag indicating a `Plan::Distinct` exists along the unary spine.
      private MASK_DISTINCT = 64_u8

      # Optimizes `logical_plan` and decomposes it into a multi-stage `DistributedPlan`
      # choosing the appropriate `DistributedStageKind`.
      #
      # ```
      # logical = session.sql("SELECT * FROM events ORDER BY ts DESC LIMIT 10").build
      # dist_plan = planner.plan(logical)
      # dist_plan.stage_kind # => QueryFlow::Distributed::DistributedStageKind::TopN
      # ```
      def plan(logical_plan : LogicalPlan) : DistributedPlan
        optimized = @optimizer.optimize(logical_plan)
        pushed_filters, pushed_projections = collect_scan_pushdowns(optimized)
        spine_mask = scan_spine_mask(optimized)

        # 1. Check for a splittable Aggregate over a pushable leaf subtree
        if (spine_mask & MASK_AGG) != 0_u8 && (split = find_aggregate_split(optimized))
          ancestors, agg = split
          placeholder = Plan::TableScan.new(
            DistributedPlan::STAGE_PLACEHOLDER_NAME,
            PlaceholderStageTable.new(agg.schema)
          )
          coord_post = rebuild_ancestors(ancestors, placeholder)
          hash_keys = Array(Int32).new(agg.group_exprs.size) { |i| i }

          return DistributedPlan.new(
            original_plan: logical_plan,
            optimized_plan: optimized,
            stage_kind: DistributedStageKind::PartialFinalAggregate,
            worker_plan: agg,
            coordinator_post_plan: coord_post,
            aggregate_node: agg,
            hash_key_columns: hash_keys,
            pushed_filters: pushed_filters,
            pushed_projections: pushed_projections,
            post_stage_ancestors: ancestors,
          )
        end

        # 2. Check for Top-N (Limit(skip, fetch) -> [Projection] -> Sort -> pushable child)
        if (spine_mask & (MASK_LIMIT | MASK_SORT)) == (MASK_LIMIT | MASK_SORT) && (topn = find_topn_split(optimized))
          ancestors_above_limit, limit_node, middle_proj, sort_node = topn
          local_k = limit_node.skip + limit_node.fetch.not_nil!
          worker_topn = Plan::Limit.new(sort_node, 0_i64, local_k)

          placeholder = Plan::TableScan.new(
            DistributedPlan::STAGE_PLACEHOLDER_NAME,
            PlaceholderStageTable.new(sort_node.schema)
          )
          coord_sort = Plan::Sort.new(placeholder, sort_node.exprs)
          coord_mid : LogicalPlan = if mp = middle_proj
            Plan::Projection.new(coord_sort, mp.exprs)
          else
            coord_sort
          end
          coord_limit = Plan::Limit.new(coord_mid, limit_node.skip, limit_node.fetch)
          coord_post = rebuild_ancestors(ancestors_above_limit, coord_limit)

          return DistributedPlan.new(
            original_plan: logical_plan,
            optimized_plan: optimized,
            stage_kind: DistributedStageKind::TopN,
            worker_plan: worker_topn,
            coordinator_post_plan: coord_post,
            sort_node: sort_node,
            limit_node: limit_node,
            pushed_filters: pushed_filters,
            pushed_projections: pushed_projections,
            post_stage_ancestors: ancestors_above_limit,
          )
        end

        # 3. Check for Join / CrossJoin (BroadcastHashJoin vs PartitionedHashJoin)
        if (spine_mask & MASK_JOIN) != 0_u8 && (jsplit = find_join_split(optimized))
          ancestors, join_or_cross = jsplit
          case join_or_cross
          when Plan::Join
            left_sch = join_or_cross.left.schema
            right_sch = join_or_cross.right.schema
            left_keys = Array(Int32).new(join_or_cross.on.size) { |idx| left_sch.index_of(join_or_cross.on[idx][0]) }
            right_keys = Array(Int32).new(join_or_cross.on.size) { |idx| right_sch.index_of(join_or_cross.on[idx][1]) }

            can_broadcast = join_or_cross.interval.nil? && (
              join_or_cross.join_type.inner? ||
              join_or_cross.join_type.left? ||
              join_or_cross.join_type.left_semi? ||
              join_or_cross.join_type.left_anti?
            ) && small_broadcast_candidate?(join_or_cross.right)

            kind = can_broadcast ? DistributedStageKind::BroadcastHashJoin : DistributedStageKind::PartitionedHashJoin
            placeholder = Plan::TableScan.new(
              DistributedPlan::STAGE_PLACEHOLDER_NAME,
              PlaceholderStageTable.new(join_or_cross.schema)
            )
            coord_post = rebuild_ancestors(ancestors, placeholder)

            return DistributedPlan.new(
              original_plan: logical_plan,
              optimized_plan: optimized,
              stage_kind: kind,
              worker_plan: join_or_cross,
              coordinator_post_plan: coord_post,
              join_node: join_or_cross,
              left_plan: join_or_cross.left,
              right_plan: join_or_cross.right,
              left_hash_key_columns: left_keys,
              right_hash_key_columns: right_keys,
              pushed_filters: pushed_filters,
              pushed_projections: pushed_projections,
              post_stage_ancestors: ancestors,
            )
          when Plan::CrossJoin
            placeholder = Plan::TableScan.new(
              DistributedPlan::STAGE_PLACEHOLDER_NAME,
              PlaceholderStageTable.new(join_or_cross.schema)
            )
            coord_post = rebuild_ancestors(ancestors, placeholder)

            return DistributedPlan.new(
              original_plan: logical_plan,
              optimized_plan: optimized,
              stage_kind: DistributedStageKind::BroadcastHashJoin,
              worker_plan: join_or_cross,
              coordinator_post_plan: coord_post,
              cross_join_node: join_or_cross,
              left_plan: join_or_cross.left,
              right_plan: join_or_cross.right,
              pushed_filters: pushed_filters,
              pushed_projections: pushed_projections,
              post_stage_ancestors: ancestors,
            )
          end
        end

        # 4. Check for SetOp (UNION / UNION ALL / INTERSECT / EXCEPT)
        if (spine_mask & MASK_SETOP) != 0_u8 && (ssplit = find_set_op_split(optimized))
          ancestors, set_op = ssplit
          placeholder = Plan::TableScan.new(
            DistributedPlan::STAGE_PLACEHOLDER_NAME,
            PlaceholderStageTable.new(set_op.schema)
          )
          coord_post = rebuild_ancestors(ancestors, placeholder)

          return DistributedPlan.new(
            original_plan: logical_plan,
            optimized_plan: optimized,
            stage_kind: DistributedStageKind::DistributedSetOp,
            worker_plan: set_op,
            coordinator_post_plan: coord_post,
            set_op_node: set_op,
            left_plan: set_op.left,
            right_plan: set_op.right,
            pushed_filters: pushed_filters,
            pushed_projections: pushed_projections,
            post_stage_ancestors: ancestors,
          )
        end

        # 5. Check for Window (`ROW_NUMBER`, `RANK`, `SUM/AVG/... OVER (...)`)
        if (spine_mask & MASK_WINDOW) != 0_u8 && (wsplit = find_window_split(optimized))
          ancestors, win_node = wsplit
          part_keys = extract_window_partition_keys(win_node)

          # Stage 1 scans minimal filtered+projected columns; Stage 2 executes
          # Window either hash-partitioned on reduce workers (when PARTITION BY
          # keys are present) or globally on coordinator.
          worker_input = win_node.input
          placeholder = Plan::TableScan.new(
            DistributedPlan::STAGE_PLACEHOLDER_NAME,
            PlaceholderStageTable.new(worker_input.schema)
          )
          coord_win = win_node.with_input_preserving_schema(placeholder)
          coord_post = rebuild_ancestors(ancestors, coord_win)

          return DistributedPlan.new(
            original_plan: logical_plan,
            optimized_plan: optimized,
            stage_kind: DistributedStageKind::DistributedWindow,
            worker_plan: worker_input,
            coordinator_post_plan: coord_post,
            window_node: win_node,
            hash_key_columns: part_keys,
            pushed_filters: pushed_filters,
            pushed_projections: pushed_projections,
            post_stage_ancestors: ancestors,
          )
        end

        # 6. Check for Distinct -> pushable child
        if (spine_mask & MASK_DISTINCT) != 0_u8 && (dist = find_distinct_split(optimized))
          ancestors, distinct_node = dist
          placeholder = Plan::TableScan.new(
            DistributedPlan::STAGE_PLACEHOLDER_NAME,
            PlaceholderStageTable.new(distinct_node.schema)
          )
          coord_distinct = Plan::Distinct.new(placeholder)
          coord_post = rebuild_ancestors(ancestors, coord_distinct)

          return DistributedPlan.new(
            original_plan: logical_plan,
            optimized_plan: optimized,
            stage_kind: DistributedStageKind::Distinct,
            worker_plan: distinct_node,
            coordinator_post_plan: coord_post,
            pushed_filters: pushed_filters,
            pushed_projections: pushed_projections,
            post_stage_ancestors: ancestors,
          )
        end

        # 7. Check for GlobalSort (unbounded ORDER BY without LIMIT)
        if (spine_mask & MASK_SORT) != 0_u8 && (gsort = find_global_sort_split(optimized))
          ancestors, sort_node = gsort
          placeholder = Plan::TableScan.new(
            DistributedPlan::STAGE_PLACEHOLDER_NAME,
            PlaceholderStageTable.new(sort_node.schema)
          )
          coord_sort = Plan::Sort.new(placeholder, sort_node.exprs)
          coord_post = rebuild_ancestors(ancestors, coord_sort)

          return DistributedPlan.new(
            original_plan: logical_plan,
            optimized_plan: optimized,
            stage_kind: DistributedStageKind::GlobalSort,
            worker_plan: sort_node,
            coordinator_post_plan: coord_post,
            sort_node: sort_node,
            pushed_filters: pushed_filters,
            pushed_projections: pushed_projections,
            post_stage_ancestors: ancestors,
          )
        end

        # 8. Check for GlobalLimit (LIMIT K / OFFSET without ORDER BY)
        if (spine_mask & MASK_LIMIT) != 0_u8 && (glim = find_global_limit_split(optimized))
          ancestors, lim_node = glim
          worker_plan : LogicalPlan = if f = lim_node.fetch
            Plan::Limit.new(lim_node.input, 0_i64, lim_node.skip + f)
          else
            lim_node.input
          end
          placeholder = Plan::TableScan.new(
            DistributedPlan::STAGE_PLACEHOLDER_NAME,
            PlaceholderStageTable.new(worker_plan.schema)
          )
          coord_lim = Plan::Limit.new(placeholder, lim_node.skip, lim_node.fetch)
          coord_post = rebuild_ancestors(ancestors, coord_lim)

          return DistributedPlan.new(
            original_plan: logical_plan,
            optimized_plan: optimized,
            stage_kind: DistributedStageKind::GlobalLimit,
            worker_plan: worker_plan,
            coordinator_post_plan: coord_post,
            limit_node: lim_node,
            pushed_filters: pushed_filters,
            pushed_projections: pushed_projections,
            post_stage_ancestors: ancestors,
          )
        end

        # 9. Pure Scan / Filter / Projection
        ancestors, pushable = split_pushable_subtree(optimized)
        placeholder = Plan::TableScan.new(
          DistributedPlan::STAGE_PLACEHOLDER_NAME,
          PlaceholderStageTable.new(pushable.schema)
        )
        coord_post = rebuild_ancestors(ancestors, placeholder)

        DistributedPlan.new(
          original_plan: logical_plan,
          optimized_plan: optimized,
          stage_kind: DistributedStageKind::ScanOnly,
          worker_plan: pushable,
          coordinator_post_plan: coord_post,
          pushed_filters: pushed_filters,
          pushed_projections: pushed_projections,
          post_stage_ancestors: ancestors,
        )
      end

      # Walks the unary spine of `root` and returns a `MASK_*` bitmask summarizing
      # which stage-splitting operators are present.
      private def scan_spine_mask(root : LogicalPlan) : UInt8
        mask = 0_u8
        cur : LogicalPlan = root
        loop do
          case cur
          when Plan::Aggregate
            mask |= MASK_AGG
            cur = cur.input
          when Plan::Limit
            mask |= MASK_LIMIT
            cur = cur.input
          when Plan::Sort
            mask |= MASK_SORT
            cur = cur.input
          when Plan::Window
            mask |= MASK_WINDOW
            cur = cur.input
          when Plan::Distinct
            mask |= MASK_DISTINCT
            cur = cur.input
          when Plan::Projection
            cur = cur.input
          when Plan::Filter
            cur = cur.input
          when Plan::Join, Plan::CrossJoin
            mask |= MASK_JOIN
            break
          when Plan::SetOp
            mask |= MASK_SETOP
            break
          else
            break
          end
        end
        mask
      end

      # Walks down the unary spine looking for a `Plan::Aggregate` that can be
      # split into Partial (worker) -> Final (coordinator/reduce).
      private def find_aggregate_split(root : LogicalPlan) : {Array(LogicalPlan), Plan::Aggregate}?
        ancestors = [] of LogicalPlan
        cur = root
        loop do
          case cur
          when Plan::Aggregate
            if PartialAggregateBuilder.supports_partial_merge?(cur) && pushable_leaf_tree?(cur.input)
              return {ancestors, cur}
            end
            return nil
          when Plan::Limit      then ancestors << cur; cur = cur.input
          when Plan::Sort       then ancestors << cur; cur = cur.input
          when Plan::Projection then ancestors << cur; cur = cur.input
          when Plan::Filter     then ancestors << cur; cur = cur.input
          when Plan::Window     then ancestors << cur; cur = cur.input
          when Plan::Distinct   then ancestors << cur; cur = cur.input
          else
            return nil
          end
        end
      end

      # Looks for `Limit(skip, fetch != nil) -> [Projection] -> Sort -> pushable_tree`.
      private def find_topn_split(root : LogicalPlan) : {Array(LogicalPlan), Plan::Limit, Plan::Projection?, Plan::Sort}?
        ancestors = [] of LogicalPlan
        cur = root
        loop do
          case cur
          when Plan::Limit
            if cur.fetch
              child = cur.input
              if child.is_a?(Plan::Sort) && pushable_leaf_tree?(child.input)
                return {ancestors, cur, nil, child}
              elsif child.is_a?(Plan::Projection) && child.input.is_a?(Plan::Sort)
                sort = child.input.as(Plan::Sort)
                if pushable_leaf_tree?(sort.input)
                  return {ancestors, cur, child, sort}
                end
              end
            end
            ancestors << cur
            cur = cur.input
          when Plan::Projection
            ancestors << cur
            cur = cur.input
          else
            return nil
          end
        end
      end

      # Walks the unary spine looking for a `Plan::Join` or `Plan::CrossJoin`
      # whose left and right inputs are both pushable leaf subtrees.
      private def find_join_split(root : LogicalPlan) : {Array(LogicalPlan), Plan::Join | Plan::CrossJoin}?
        ancestors = [] of LogicalPlan
        cur = root
        loop do
          case cur
          when Plan::Join, Plan::CrossJoin
            if pushable_leaf_tree?(cur.left) && pushable_leaf_tree?(cur.right)
              return {ancestors, cur}
            end
            return nil
          when Plan::Limit      then ancestors << cur; cur = cur.input
          when Plan::Sort       then ancestors << cur; cur = cur.input
          when Plan::Projection then ancestors << cur; cur = cur.input
          when Plan::Filter     then ancestors << cur; cur = cur.input
          when Plan::Aggregate  then ancestors << cur; cur = cur.input
          when Plan::Window     then ancestors << cur; cur = cur.input
          when Plan::Distinct   then ancestors << cur; cur = cur.input
          else
            return nil
          end
        end
      end

      # Walks the unary spine looking for a `Plan::SetOp`.
      private def find_set_op_split(root : LogicalPlan) : {Array(LogicalPlan), Plan::SetOp}?
        ancestors = [] of LogicalPlan
        cur = root
        loop do
          case cur
          when Plan::SetOp
            return {ancestors, cur}
          when Plan::Limit      then ancestors << cur; cur = cur.input
          when Plan::Sort       then ancestors << cur; cur = cur.input
          when Plan::Projection then ancestors << cur; cur = cur.input
          when Plan::Filter     then ancestors << cur; cur = cur.input
          when Plan::Aggregate  then ancestors << cur; cur = cur.input
          when Plan::Window     then ancestors << cur; cur = cur.input
          when Plan::Distinct   then ancestors << cur; cur = cur.input
          else
            return nil
          end
        end
      end

      # Walks the unary spine looking for a `Plan::Window` over a pushable leaf subtree.
      private def find_window_split(root : LogicalPlan) : {Array(LogicalPlan), Plan::Window}?
        ancestors = [] of LogicalPlan
        cur = root
        loop do
          case cur
          when Plan::Window
            if pushable_leaf_tree?(cur.input)
              return {ancestors, cur}
            end
            ancestors << cur
            cur = cur.input
          when Plan::Limit      then ancestors << cur; cur = cur.input
          when Plan::Sort       then ancestors << cur; cur = cur.input
          when Plan::Projection then ancestors << cur; cur = cur.input
          when Plan::Filter     then ancestors << cur; cur = cur.input
          when Plan::Distinct   then ancestors << cur; cur = cur.input
          else
            return nil
          end
        end
      end

      # Looks for `Distinct -> pushable_tree`.
      private def find_distinct_split(root : LogicalPlan) : {Array(LogicalPlan), Plan::Distinct}?
        ancestors = [] of LogicalPlan
        cur = root
        loop do
          case cur
          when Plan::Distinct
            return {ancestors, cur} if pushable_leaf_tree?(cur.input)
            return nil
          when Plan::Limit      then ancestors << cur; cur = cur.input
          when Plan::Sort       then ancestors << cur; cur = cur.input
          when Plan::Projection then ancestors << cur; cur = cur.input
          else
            return nil
          end
        end
      end

      # Walks the unary spine looking for a `Plan::Sort` (unbounded ORDER BY without LIMIT).
      private def find_global_sort_split(root : LogicalPlan) : {Array(LogicalPlan), Plan::Sort}?
        ancestors = [] of LogicalPlan
        cur = root
        loop do
          case cur
          when Plan::Sort
            return {ancestors, cur} if pushable_leaf_tree?(cur.input)
            return nil
          when Plan::Limit      then ancestors << cur; cur = cur.input
          when Plan::Projection then ancestors << cur; cur = cur.input
          when Plan::Filter     then ancestors << cur; cur = cur.input
          else
            return nil
          end
        end
      end

      # Walks the unary spine looking for a `Plan::Limit` (LIMIT K without ORDER BY).
      private def find_global_limit_split(root : LogicalPlan) : {Array(LogicalPlan), Plan::Limit}?
        ancestors = [] of LogicalPlan
        cur = root
        loop do
          case cur
          when Plan::Limit
            return {ancestors, cur} if pushable_leaf_tree?(cur.input)
            return nil
          when Plan::Projection then ancestors << cur; cur = cur.input
          when Plan::Filter     then ancestors << cur; cur = cur.input
          else
            return nil
          end
        end
      end

      # Extracts common `PARTITION BY` input column indices across all window
      # expressions in `win`. Returns empty array if any window expression has no
      # `PARTITION BY`, uses non-column expressions, or if expressions disagree.
      private def extract_window_partition_keys(win : Plan::Window) : Array(Int32)
        return [] of Int32 if win.window_exprs.empty?
        in_schema = win.input.schema
        common : Array(Int32)? = nil

        win.window_exprs.each do |we|
          unwrapped = we.is_a?(AliasExpr) ? we.expr : we
          return [] of Int32 unless unwrapped.is_a?(WindowExpr)
          parts = unwrapped.partition_by
          return [] of Int32 if parts.empty?

          indices = [] of Int32
          parts.each do |pe|
            return [] of Int32 unless pe.is_a?(ColumnExpr)
            idx = in_schema.index_of?(pe.name)
            return [] of Int32 unless idx
            indices << idx
          end

          if c = common
            return [] of Int32 unless c == indices
          else
            common = indices
          end
        end

        common || [] of Int32
      end

      # Returns true when the right side of a join is a small dimension / lookup
      # table suitable for `BroadcastHashJoin` (matched either by well-known
      # small table name like `resources`/`scopes`/`series` or by `TableStatistics`
      # within `broadcast_threshold_bytes` and `broadcast_threshold_rows`).
      private def small_broadcast_candidate?(node : LogicalPlan) : Bool
        # Fast path for single-scan unary leaf subtrees (the common case for joins)
        cur = node
        loop do
          case cur
          when Plan::TableScan
            return true if @broadcast_tables.includes?(unqualified_table_name(cur.table_name))
            stats = cur.provider.statistics
            return false if stats.nil? || (stats.row_count.nil? && stats.total_byte_size.nil?)
            total_rows = stats.row_count || 0_i64
            total_bytes = stats.total_byte_size || 0_i64
            return total_bytes <= @broadcast_threshold_bytes && total_rows <= @broadcast_threshold_rows
          when Plan::Filter
            cur = cur.input
          when Plan::Projection
            cur = cur.input
          when Plan::Limit
            cur = cur.input
          else
            break
          end
        end

        scans = [] of Plan::TableScan
        collect_table_scans(node, scans)
        return false if scans.empty?

        # Well-known small dimension tables (e.g., OTel resources/scopes/series)
        if scans.all? { |s| @broadcast_tables.includes?(unqualified_table_name(s.table_name)) }
          return true
        end

        # Statistics-driven CBO broadcast eligibility check
        total_rows = 0_i64
        total_bytes = 0_i64
        has_stats = true

        scans.each do |scan|
          stats = scan.provider.statistics
          if stats.nil? || (stats.row_count.nil? && stats.total_byte_size.nil?)
            has_stats = false
            break
          end
          if rc = stats.row_count
            total_rows += rc
          end
          if tb = stats.total_byte_size
            total_bytes += tb
          end
        end

        return false unless has_stats
        total_bytes <= @broadcast_threshold_bytes && total_rows <= @broadcast_threshold_rows
      end

      # Returns the lowercase unqualified table name (stripping any `catalog.schema.` prefix).
      private def unqualified_table_name(name : String) : String
        dot = name.rindex('.')
        base = dot ? name[(dot + 1)..] : name
        has_upper = false
        base.each_byte do |b|
          if b >= 'A'.ord && b <= 'Z'.ord
            has_upper = true
            break
          end
        end
        has_upper ? base.downcase : base
      end

      # Collects all leaf `Plan::TableScan` nodes reachable beneath `node` into `out_scans`.
      private def collect_table_scans(node : LogicalPlan, out_scans : Array(Plan::TableScan)) : Nil
        case node
        when Plan::TableScan
          out_scans << node
        when Plan::EmptyRelation
          return
        when Plan::Projection then collect_table_scans(node.input, out_scans)
        when Plan::Filter     then collect_table_scans(node.input, out_scans)
        when Plan::Limit      then collect_table_scans(node.input, out_scans)
        when Plan::Sort       then collect_table_scans(node.input, out_scans)
        when Plan::Aggregate  then collect_table_scans(node.input, out_scans)
        when Plan::Window     then collect_table_scans(node.input, out_scans)
        when Plan::Distinct   then collect_table_scans(node.input, out_scans)
        when Plan::Join
          collect_table_scans(node.left, out_scans)
          collect_table_scans(node.right, out_scans)
        when Plan::CrossJoin
          collect_table_scans(node.left, out_scans)
          collect_table_scans(node.right, out_scans)
        when Plan::SetOp
          collect_table_scans(node.left, out_scans)
          collect_table_scans(node.right, out_scans)
        else
          node.children.each { |c| collect_table_scans(c, out_scans) }
        end
      end

      # Splits `root` into `{ancestors, pushable_subtree}` at the highest unary node
      # whose subtree is pushable to workers.
      private def split_pushable_subtree(root : LogicalPlan) : {Array(LogicalPlan), LogicalPlan}
        ancestors = [] of LogicalPlan
        cur = root
        loop do
          return {ancestors, cur} if pushable_leaf_tree?(cur)
          kids = cur.children
          break unless kids.size == 1
          ancestors << cur
          cur = kids[0]
        end
        {ancestors, cur}
      end

      # Returns true if the subtree contains only row-local pushable operators
      # (`TableScan`, `Filter`, `Projection`, `EmptyRelation`).
      private def pushable_leaf_tree?(node : LogicalPlan) : Bool
        cur = node
        loop do
          case cur
          when Plan::TableScan, Plan::EmptyRelation
            return true
          when Plan::Filter
            cur = cur.input
          when Plan::Projection
            cur = cur.input
          else
            return false
          end
        end
      end

      # Re-attaches unary `ancestors` (outermost first) on top of `base`.
      private def rebuild_ancestors(ancestors : Array(LogicalPlan), base : LogicalPlan) : LogicalPlan
        cur = base
        ancestors.reverse_each do |anc|
          cur = case anc
                when Plan::Projection      then anc.with_input_preserving_schema(cur)
                when Plan::Filter          then anc.with_input_preserving_schema(cur)
                when Plan::Limit           then Plan::Limit.new(cur, anc.skip, anc.fetch)
                when Plan::Sort            then Plan::Sort.new(cur, anc.exprs)
                when Plan::Aggregate       then anc.with_input_preserving_schema(cur)
                when Plan::Window          then anc.with_input_preserving_schema(cur)
                when Plan::Distinct        then Plan::Distinct.new(cur)
                when Plan::WatermarkAssign then Plan::WatermarkAssign.new(cur, anc.column, anc.max_out_of_orderness_ns)
                when Plan::Unnest          then Plan::Unnest.new(cur, anc.column_name, anc.output_name)
                when Plan::SharedCte       then Plan::SharedCte.new(anc.name, cur, anc.cte_id, anc.consumer_count)
                else                            anc.with_new_children([cur] of LogicalPlan)
                end
        end
        cur
      end

      # Collects all pushed leaf filters and per-table column projections from `node`.
      private def collect_scan_pushdowns(node : LogicalPlan) : {Array(LogicalExpr), Hash(String, Array(Int32)?)}
        filters = [] of LogicalExpr
        projections = {} of String => Array(Int32)?
        visit_pushdowns(node, filters, projections)
        {filters, projections}
      end

      # Recursively visits `node` to record scan/filter predicates and leaf table projections.
      private def visit_pushdowns(
        node : LogicalPlan,
        filters : Array(LogicalExpr),
        projections : Hash(String, Array(Int32)?),
      ) : Nil
        case node
        when Plan::TableScan
          filters.concat(node.filters) unless node.filters.empty?
          projections[node.table_name] = node.projection
        when Plan::EmptyRelation
          return
        when Plan::Filter
          filters << node.predicate
          visit_pushdowns(node.input, filters, projections)
        when Plan::Projection
          visit_pushdowns(node.input, filters, projections)
        when Plan::Limit
          visit_pushdowns(node.input, filters, projections)
        when Plan::Sort
          visit_pushdowns(node.input, filters, projections)
        when Plan::Aggregate
          visit_pushdowns(node.input, filters, projections)
        when Plan::Window
          visit_pushdowns(node.input, filters, projections)
        when Plan::Distinct
          visit_pushdowns(node.input, filters, projections)
        when Plan::WatermarkAssign
          visit_pushdowns(node.input, filters, projections)
        when Plan::Unnest
          visit_pushdowns(node.input, filters, projections)
        when Plan::SharedCte
          visit_pushdowns(node.input, filters, projections)
        when Plan::Join
          visit_pushdowns(node.left, filters, projections)
          visit_pushdowns(node.right, filters, projections)
        when Plan::CrossJoin
          visit_pushdowns(node.left, filters, projections)
          visit_pushdowns(node.right, filters, projections)
        when Plan::SetOp
          visit_pushdowns(node.left, filters, projections)
          visit_pushdowns(node.right, filters, projections)
        else
          node.children.each { |c| visit_pushdowns(c, filters, projections) }
        end
      end
    end
  end
end
