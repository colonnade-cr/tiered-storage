require "querious-parquet"

module Querious
  module Tiered
    # A single immutable hot-tier batch entry inside `BatchChain`.
    class ChainNode
      getter batch : Columnar::RecordBatch
      getter wal_seq : UInt64
      getter ingested_at_ns : Int64
      getter estimated_bytes : Int64
      getter? explicit_tenant : Bool
      getter flushed : Atomic(Bool)

      def initialize(
        @batch : Columnar::RecordBatch,
        @wal_seq : UInt64 = 0_u64,
        @ingested_at_ns : Int64 = Time.utc.to_unix_ns.to_i64,
        @explicit_tenant : Bool = false,
      )
        @estimated_bytes = ColumnarSpillCodec.estimate_batch_bytes(@batch)
        @flushed = Atomic(Bool).new(false)
      end

      def flushed? : Bool
        @flushed.get
      end
    end

    # Thread-safe append-only chain of immutable hot `RecordBatch`es implementing
    # `TableProvider`.
    #
    # Supports write-then-evict flushes via a two-phase transition:
    # 1. `#mark_flushed(nodes)` atomically flips `node.flushed = true` once cold
    #    Parquet bytes are durable, immediately hiding those batches from hot scans.
    # 2. `#evict_flushed` removes flushed nodes and deterministically `#release`s
    #    their off-GC `RecordBatch` handles.
    #
    # In-flight scans retain their own handles via `#snapshot_unflushed_batches`
    # so concurrent eviction can never free memory out from under active readers.
    class BatchChain
      include TableProvider

      getter schema : Columnar::Schema

      @mutex = Mutex.new
      @nodes = [] of ChainNode
      @max_ingested_seq = Atomic(UInt64).new(0_u64)
      @durable_watermark = Atomic(UInt64).new(0_u64)

      def initialize(@schema : Columnar::Schema)
      end

      def boundedness : Boundedness
        Boundedness::Bounded
      end

      # Appends a retained owned copy of `batch` to the hot chain.
      def append(
        batch : Columnar::RecordBatch,
        wal_seq : UInt64 = 0_u64,
        ingested_at_ns : Int64 = Time.utc.to_unix_ns.to_i64,
        explicit_tenant : Bool = false,
      ) : ChainNode
        owned = batch.retain
        node = ChainNode.new(owned, wal_seq, ingested_at_ns, explicit_tenant: explicit_tenant)
        @mutex.synchronize do
          @nodes << node
          if wal_seq > @max_ingested_seq.get
            @max_ingested_seq.set(wal_seq)
          end
        end
        node
      end

      # Returns a snapshot of nodes not yet marked flushed.
      def unflushed_nodes : Array(ChainNode)
        @mutex.synchronize do
          @nodes.reject(&.flushed?)
        end
      end

      # Atomically snapshots all unflushed nodes AND retains their `RecordBatch`
      # handles under `@mutex` so concurrent hot compaction or eviction cannot
      # release a batch before the caller retains it.
      def snapshot_unflushed_nodes_and_batches : {Array(ChainNode), Array(Columnar::RecordBatch)}
        @mutex.synchronize do
          nodes = [] of ChainNode
          batches = [] of Columnar::RecordBatch
          @nodes.each do |node|
            next if node.flushed?
            nodes << node
            batches << node.batch.retain
          end
          {nodes, batches}
        end
      end

      # Atomically snapshots and retains all unflushed `RecordBatch` handles so
      # concurrent eviction cannot free buffers in use by an active scan.
      #
      # When `projection` (and optional precomputed `projected_schema`) is given,
      # retains ONLY the projected columns directly — avoiding retaining and then
      # immediately releasing dozens of unreferenced columns across hundreds of
      # hot batches.
      def snapshot_unflushed_batches(
        projection : Array(Int32)? = nil,
        projected_schema : Columnar::Schema? = nil,
      ) : Array(Columnar::RecordBatch)
        @mutex.synchronize do
          out = Array(Columnar::RecordBatch).new(@nodes.size)
          if proj = projection
            proj_schema = projected_schema || @schema.project(proj)
            @nodes.each do |node|
              next if node.flushed?
              b = node.batch
              cols = Array(Columnar::ColumnArray).new(proj.size)
              proj.each { |ci| cols << b[ci].retain }
              out << Columnar::RecordBatch.new(
                proj_schema,
                cols,
                b.physical_row_count,
                b.selection.try(&.retain),
                b.ops.try(&.retain),
              )
            end
          else
            @nodes.each do |node|
              next if node.flushed?
              out << node.batch.retain
            end
          end
          out
        end
      end

      # Atomically flips `flushed = true` on `nodes` BEFORE eviction so
      # concurrent `All` scans never double-count batches that just landed in cold.
      def mark_flushed(nodes : Array(ChainNode)) : Nil
        max_seq = 0_u64
        nodes.each do |node|
          node.flushed.set(true)
          max_seq = node.wal_seq if node.wal_seq > max_seq
        end
        if max_seq > 0_u64
          @mutex.synchronize do
            if max_seq > @durable_watermark.get
              @durable_watermark.set(max_seq)
            end
          end
        end
      end

      # Removes all flushed nodes from the chain and deterministically releases
      # their off-GC `RecordBatch` buffers. Returns the number of evicted nodes.
      def evict_flushed : Int32
        evicted = [] of ChainNode
        @mutex.synchronize do
          kept = [] of ChainNode
          @nodes.each do |node|
            if node.flushed?
              evicted << node
            else
              kept << node
            end
          end
          @nodes = kept
        end

        evicted.each { |node| node.batch.release }
        evicted.size
      end

      def max_ingested_seq : UInt64
        @max_ingested_seq.get
      end

      def durable_watermark : UInt64
        @durable_watermark.get
      end

      # Total logical rows across all unflushed hot batches.
      def row_count : Int64
        @mutex.synchronize do
          total = 0_i64
          @nodes.each do |node|
            total += node.batch.row_count.to_i64 unless node.flushed?
          end
          total
        end
      end

      # Number of unflushed hot batches currently in the chain.
      def batch_count : Int32
        @mutex.synchronize do
          count = 0
          @nodes.each do |node|
            count += 1 unless node.flushed?
          end
          count
        end
      end

      # Fast O(1) upper bound on unflushed batch count (for cheap trigger checks).
      def approx_batch_count : Int32
        @mutex.synchronize { @nodes.size }
      end

      # O(N) non-blocking hot-tier batch coalescer.
      #
      # Finds the first contiguous run of unflushed small batches (`row_count <= max_small_rows`)
      # with matching `explicit_tenant?` flag (containing at least `min_small_batches` nodes, up
      # to `target_rows` total rows), concatenates them into a single dense `RecordBatch` OUTSIDE
      # `@mutex`, and atomically swaps that exact run by node identity if none of the nodes were
      # concurrently flushed or evicted.
      #
      # Because compacted nodes exceed `max_small_rows`, they are never re-merged (strictly O(N)
      # total copy work, avoiding O(N^2) append compaction amplification).
      # Returns the number of small batches replaced (0 if no eligible run was found).
      def compact_small_batches(
        pool : Columnar::MemoryPool,
        target_rows : Int32 = 32_768,
        max_small_rows : Int32 = 4_096,
        min_small_batches : Int32 = 16,
      ) : Int32
        return 0 if target_rows <= 0 || min_small_batches < 2

        target_nodes : Array(ChainNode)? = nil
        retained = [] of Columnar::RecordBatch
        max_seq = 0_u64
        min_ts = Int64::MAX
        run_explicit = false

        @mutex.synchronize do
          n = @nodes.size
          return 0 if n < min_small_batches

          i = 0
          while i < n
            node = @nodes[i]
            if node.flushed? || node.batch.row_count > max_small_rows || node.batch.row_count == 0
              i += 1
              next
            end

            run = [] of ChainNode
            run_rows = 0
            exp = node.explicit_tenant?
            j = i
            while j < n && run_rows < target_rows
              cand = @nodes[j]
              break if cand.flushed? || cand.explicit_tenant? != exp || cand.batch.row_count > max_small_rows
              run << cand
              run_rows += cand.batch.row_count
              j += 1
            end

            if run.size >= min_small_batches
              target_nodes = run
              run_explicit = exp
              run.each do |rn|
                retained << rn.batch.retain
                max_seq = rn.wal_seq if rn.wal_seq > max_seq
                min_ts = rn.ingested_at_ns if rn.ingested_at_ns < min_ts
              end
              break
            end
            i = j
          end
        end

        run = target_nodes
        return 0 unless run

        merged : Columnar::RecordBatch? = nil
        begin
          merged = Columnar::Kernels.concat_batches(retained, @schema, pool)
        ensure
          retained.each(&.release)
        end

        return 0 unless merged

        swapped_old = [] of Columnar::RecordBatch
        replaced = 0

        @mutex.synchronize do
          # Locate the exact contiguous run by object identity and verify none were flushed.
          first = run[0]
          start_idx : Int32? = nil
          @nodes.each_with_index do |nd, idx|
            if nd.same?(first)
              start_idx = idx
              break
            end
          end

          valid = false
          if si = start_idx
            if si + run.size <= @nodes.size
              valid = true
              run.each_with_index do |expected, offset|
                cur = @nodes[si + offset]
                if !cur.same?(expected) || cur.flushed?
                  valid = false
                  break
                end
              end
            end
          end

          if valid && (si = start_idx) && (mb = merged)
            new_node = ChainNode.new(
              mb,
              max_seq,
              min_ts == Int64::MAX ? Time.utc.to_unix_ns.to_i64 : min_ts,
              explicit_tenant: run_explicit,
            )
            @nodes[si, run.size] = new_node
            run.each { |old_n| swapped_old << old_n.batch }
            replaced = run.size
            merged = nil
          end
        end

        merged.try(&.release)
        swapped_old.each(&.release)
        replaced
      end

      # Total estimated in-memory bytes across all unflushed hot batches.
      def estimated_bytes : Int64
        @mutex.synchronize do
          total = 0_i64
          @nodes.each do |node|
            total += node.estimated_bytes unless node.flushed?
          end
          total
        end
      end

      # Ingestion timestamp (UTC epoch ns) of the oldest unflushed hot batch, or `nil` if empty.
      def oldest_unflushed_ns : Int64?
        @mutex.synchronize do
          oldest : Int64? = nil
          @nodes.each do |node|
            next if node.flushed?
            ts = node.ingested_at_ns
            oldest = ts if oldest.nil? || ts < oldest
          end
          oldest
        end
      end

      # Releases all nodes in the chain and returns the number of unflushed rows cleared.
      def clear_all : Int64
        cleared_rows = 0_i64
        to_release = @mutex.synchronize do
          nodes = @nodes
          @nodes = [] of ChainNode
          nodes
        end
        to_release.each do |node|
          cleared_rows += node.batch.row_count.to_i64 unless node.flushed?
          node.batch.release
        end
        cleared_rows
      end

      def scan(
        projection : Array(Int32)?,
        filters : Array(LogicalExpr),
        fetch : Int64?,
      ) : ExecutionPlan
        BatchChainScanExec.new(self, projection, filters, fetch)
      end

      # Deterministically releases every `RecordBatch` held by the chain.
      def release_all : Nil
        to_release = @mutex.synchronize do
          nodes = @nodes
          @nodes = [] of ChainNode
          nodes
        end
        to_release.each { |node| node.batch.release }
      end

      # Replaces unflushed hot batches by yielding each batch to `&transform`.
      # If `&transform` returns a new `RecordBatch`, the old node is replaced and
      # released; if it returns `nil`, the node is removed. Returns total rows removed.
      def replace_unflushed(&transform : Columnar::RecordBatch -> Columnar::RecordBatch?) : Int64
        old_batches = [] of Columnar::RecordBatch
        removed_rows = 0_i64

        @mutex.synchronize do
          new_nodes = Array(ChainNode).new(@nodes.size)
          @nodes.each do |node|
            if node.flushed?
              new_nodes << node
              next
            end

            orig_rows = node.batch.row_count.to_i64
            replacement = yield node.batch
            if replacement.nil?
              removed_rows += orig_rows
              old_batches << node.batch
            elsif replacement.same?(node.batch)
              new_nodes << node
            else
              removed_rows += Math.max(0_i64, orig_rows - replacement.row_count.to_i64)
              old_batches << node.batch
              if replacement.row_count > 0
                new_nodes << ChainNode.new(replacement, node.wal_seq, node.ingested_at_ns, explicit_tenant: node.explicit_tenant?)
              else
                replacement.release
              end
            end
          end
          @nodes = new_nodes
        end

        old_batches.each(&.release)
        removed_rows
      end
    end

    # Physical scan over a `BatchChain`'s unflushed hot batches.
    # Snapshots and retains handles only when `#execute` is called (so `EXPLAIN`
    # alone retains zero off-GC buffers) and deterministically releases any
    # unyielded handles in `BatchChainStream#close`.
    class BatchChainScanExec < ExecutionPlan
      getter chain : BatchChain
      getter full_schema : Columnar::Schema
      getter schema : Columnar::Schema
      getter projection : Array(Int32)?
      getter filters : Array(LogicalExpr)
      getter fetch : Int64?

      def initialize(
        @chain : BatchChain,
        @projection : Array(Int32)? = nil,
        @filters : Array(LogicalExpr) = [] of LogicalExpr,
        @fetch : Int64? = nil,
      )
        @full_schema = @chain.schema
        @schema = if proj = @projection
                    @full_schema.project(proj)
                  else
                    @full_schema
                  end
      end

      def boundedness : Boundedness
        Boundedness::Bounded
      end

      def children : Array(ExecutionPlan)
        [] of ExecutionPlan
      end

      def execute(partition : Int32, context : TaskContext) : RecordBatchStream
        unless partition == 0
          raise ArgumentError.new("BatchChainScanExec only has 1 partition, got #{partition}")
        end
        retained = @chain.snapshot_unflushed_batches
        BatchChainStream.new(@schema, retained, @projection, @fetch, context)
      end

      def describe(io : IO, indent : Int32 = 0) : Nil
        parts = ["BatchChainScanExec: hot_batches=#{@chain.batch_count} hot_rows=#{@chain.row_count}"]
        if proj = @projection
          parts << "projection=[#{proj.map { |i| @full_schema[i].name }.join(", ")}]"
        end
        if f = @fetch
          parts << "fetch=#{f}"
        end
        write_line(io, indent, parts.join(' '))
      end

      private class BatchChainStream < RecordBatchStream
        getter schema : Columnar::Schema
        @batches : Array(Columnar::RecordBatch)
        @projection : Array(Int32)?
        @fetch : Int64?
        @context : TaskContext
        @cancellation : CancellationToken
        @index = 0
        @emitted = 0_i64
        @watermark_sent = false
        @closed = false

        def initialize(@schema, @batches, @projection, @fetch, @context)
          @cancellation = @context.cancellation
        end

        def next_message : StreamMessage
          if @closed || @cancellation.cancelled?
            close
            return EndOfStream.new
          end

          while @index < @batches.size
            if (f = @fetch) && @emitted >= f
              break
            end

            raw = @batches[@index]
            @index += 1
            if raw.empty?
              raw.release
              next
            end

            batch = if proj = @projection
                      projected = raw.project(proj)
                      raw.release
                      projected
                    else
                      raw
                    end

            if f = @fetch
              remaining = (f - @emitted).to_i32
              if batch.row_count > remaining
                sliced = batch.slice(0, remaining)
                batch.release
                batch = sliced
              end
            end

            begin
              @context.record_scan_bytes!(ColumnarSpillCodec.estimate_batch_bytes(batch))
            rescue ex
              batch.release
              close
              raise ex
            end

            @emitted += batch.row_count
            return batch
          end

          unless @watermark_sent
            @watermark_sent = true
            return Watermark::MAX
          end

          close
          EndOfStream.new
        end

        def close : Nil
          return if @closed
          @closed = true
          while @index < @batches.size
            @batches[@index].release
            @index += 1
          end
        end
      end
    end
  end
end
