#ifndef PRISM_RUNTIME_METRICS_H
#define PRISM_RUNTIME_METRICS_H

#include <atomic>
#include <cstddef>
#include <cstdint>

namespace prism
{
	struct RuntimeMetrics
	{
		// Existing metrics
		std::atomic<std::size_t> cancelled_before_start{ 0 };
		std::atomic<std::size_t> cooperative_checkpoint_cancel{ 0 };
		std::atomic<std::size_t> late_completion_quarantined{ 0 };
		std::atomic<std::size_t> fallback_to_blocking_count{ 0 };
		std::atomic<int> active_compaction_lane{ 0 };
		std::atomic<std::size_t> shutdown_wait_count{ 0 };
		std::atomic<uint64_t> shutdown_wait_duration_us{ 0 };

		// Blocking file-I/O lane queue metrics.
		std::atomic<uint64_t> blocking_io_jobs_submitted{ 0 };
		std::atomic<uint64_t> blocking_io_jobs_completed{ 0 };
		std::atomic<uint64_t> blocking_io_peak_queue_depth{ 0 };
		std::atomic<uint64_t> blocking_io_enqueue_wait_total_us{ 0 };
		std::atomic<uint64_t> blocking_io_exec_time_total_us{ 0 };
		std::atomic<uint64_t> blocking_io_steal_attempts{ 0 };
		std::atomic<uint64_t> blocking_io_steal_successes{ 0 };

		// Dedicated compaction-lane queue metrics.
		std::atomic<uint64_t> compaction_queue_jobs_submitted{ 0 };
		std::atomic<uint64_t> compaction_queue_jobs_completed{ 0 };
		std::atomic<uint64_t> compaction_peak_queue_depth{ 0 };
		std::atomic<uint64_t> compaction_enqueue_wait_total_us{ 0 };
		std::atomic<uint64_t> compaction_exec_time_total_us{ 0 };

		// Continuation scheduling delay — instrumented in AsyncOp::await_suspend.
		std::atomic<uint64_t> continuation_delay_total_us{ 0 };
		std::atomic<uint64_t> continuation_count{ 0 };

		// GetAsync DB-operation timing (synchronous DB::Get portion inside work lambda).
		std::atomic<uint64_t> get_async_db_op_total_us{ 0 };
		std::atomic<uint64_t> get_async_db_op_count{ 0 };

		// Async WAL write-path metrics.
		std::atomic<uint64_t> wal_append_reactor_count{ 0 };
		std::atomic<uint64_t> wal_append_fallback_count{ 0 };
		std::atomic<uint64_t> wal_fsync_reactor_count{ 0 };
		std::atomic<uint64_t> wal_fsync_fallback_count{ 0 };
		std::atomic<uint64_t> wal_append_latency_total_us{ 0 };
		std::atomic<uint64_t> wal_fsync_latency_total_us{ 0 };
		std::atomic<uint64_t> async_wal_inflight_total_us{ 0 };
		std::atomic<uint64_t> async_wal_inflight_count{ 0 };
		std::atomic<uint64_t> write_groups_completed{ 0 };
		std::atomic<uint64_t> write_group_requests_total{ 0 };
		std::atomic<uint64_t> write_group_bytes_total{ 0 };
		std::atomic<uint64_t> write_plan_mutex_wait_total_us{ 0 };
		std::atomic<uint64_t> write_make_room_total_us{ 0 };
		std::atomic<uint64_t> write_plan_mutex_total_us{ 0 };
		std::atomic<uint64_t> write_plan_mutex_count{ 0 };
		std::atomic<uint64_t> write_imm_wait_total_us{ 0 };
		std::atomic<uint64_t> write_imm_wait_count{ 0 };
		std::atomic<uint64_t> write_imm_wait_max_us{ 0 };
		std::atomic<uint64_t> write_l0_wait_total_us{ 0 };
		std::atomic<uint64_t> write_l0_wait_count{ 0 };
		std::atomic<uint64_t> write_slowdown_total_us{ 0 };
		std::atomic<uint64_t> write_pacing_total_us{ 0 };
		std::atomic<uint64_t> write_slowdown_count{ 0 };
		std::atomic<uint64_t> write_refill_count{ 0 };
		std::atomic<uint64_t> write_refill_requests{ 0 };
		std::atomic<uint64_t> write_refill_bytes{ 0 };
		std::atomic<uint64_t> write_pacing_count{ 0 };
		std::atomic<uint64_t> write_memtable_rotation_total_us{ 0 };
		std::atomic<uint64_t> write_memtable_rotation_count{ 0 };
		std::atomic<uint64_t> write_wal_prepare_hits{ 0 };
		std::atomic<uint64_t> write_wal_prepare_failures{ 0 };
		std::atomic<uint64_t> write_wal_prepare_wait_count{ 0 };
		std::atomic<uint64_t> write_wal_prepare_wait_total_us{ 0 };
		std::atomic<uint64_t> write_apply_total_us{ 0 };
		std::atomic<uint64_t> write_apply_count{ 0 };
		std::atomic<uint64_t> write_apply_batch_iterations_total{ 0 };
		std::atomic<uint64_t> write_publish_mutex_total_us{ 0 };
		std::atomic<uint64_t> write_publish_mutex_count{ 0 };
		std::atomic<uint64_t> write_commit_total_us{ 0 };
		std::atomic<uint64_t> write_commit_count{ 0 };

		// Compaction lifecycle counters — incremented when compaction work is
		// scheduled/completed by CompactionController.
		std::atomic<uint64_t> compaction_jobs_submitted{ 0 };
		std::atomic<uint64_t> compaction_jobs_completed{ 0 };
		std::atomic<uint64_t> compaction_memtable_flush_count{ 0 };
		std::atomic<uint64_t> compaction_memtable_flush_total_us{ 0 };
		std::atomic<uint64_t> compaction_memtable_flush_max_us{ 0 };
		std::atomic<uint64_t> compaction_level_count{ 0 };
		std::atomic<uint64_t> compaction_level_total_us{ 0 };
		std::atomic<uint64_t> compaction_level_max_us{ 0 };
		std::atomic<uint64_t> compaction_trivial_move_count{ 0 };
		std::atomic<uint64_t> compaction_in_job_flush_count{ 0 };
		std::atomic<uint64_t> compaction_in_job_flush_total_us{ 0 };

		// Flush and publication phases. Build includes SST sync and validation.
		std::atomic<uint64_t> flush_queue_total_us{ 0 };
		std::atomic<uint64_t> flush_queue_max_us{ 0 };
		std::atomic<uint64_t> flush_build_total_us{ 0 };
		std::atomic<uint64_t> flush_sst_sync_total_us{ 0 };
		std::atomic<uint64_t> flush_deferred_count{ 0 };
		std::atomic<uint64_t> merge_deferred_count{ 0 };
		std::atomic<uint64_t> flush_ready_wait_total_us{ 0 };
		std::atomic<uint64_t> merge_ready_wait_total_us{ 0 };
		std::atomic<uint64_t> flush_during_merge_count{ 0 };
		std::atomic<uint64_t> manifest_dir_sync_total_us{ 0 };
		std::atomic<uint64_t> manifest_file_sync_total_us{ 0 };
		std::atomic<uint64_t> write_retry_dispatch_total_us{ 0 };
		std::atomic<uint64_t> peak_l0_files{ 0 };

		// Scheduler-aware counters. Updates are compiled only with
		// PRISM_RUNTIME_METRICS so the default scheduler hot path is uninstrumented.
		std::atomic<uint64_t> foreground_fastpath_submits{ 0 };   // ordinary Submit calls routed to workers
		std::atomic<uint64_t> steal_attempts{ 0 };                // TrySteal() invocations
		std::atomic<uint64_t> steal_successes{ 0 };               // TrySteal() that moved jobs
		std::atomic<uint64_t> worker_local_jobs_completed{ 0 };   // jobs completed from own queue
		std::atomic<uint64_t> stolen_jobs_completed{ 0 };         // jobs completed after being stolen

		void Reset() noexcept;

		void PrintMetrics() const noexcept;

		static RuntimeMetrics& Instance() noexcept;
	};
} // namespace prism

#endif // PRISM_RUNTIME_METRICS_H
