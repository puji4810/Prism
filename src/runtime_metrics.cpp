#include "runtime_metrics.h"

#ifdef PRISM_RUNTIME_METRICS
#include <cstdio>
#endif

namespace prism
{
	void RuntimeMetrics::Reset() noexcept
	{
#ifdef PRISM_RUNTIME_METRICS
		cancelled_before_start.store(0, std::memory_order_relaxed);
		cooperative_checkpoint_cancel.store(0, std::memory_order_relaxed);
		late_completion_quarantined.store(0, std::memory_order_relaxed);
		fallback_to_blocking_count.store(0, std::memory_order_relaxed);
		active_compaction_lane.store(0, std::memory_order_relaxed);
		shutdown_wait_count.store(0, std::memory_order_relaxed);
		shutdown_wait_duration_us.store(0, std::memory_order_relaxed);

		blocking_io_jobs_submitted.store(0, std::memory_order_relaxed);
		blocking_io_jobs_completed.store(0, std::memory_order_relaxed);
		blocking_io_peak_queue_depth.store(0, std::memory_order_relaxed);
		blocking_io_enqueue_wait_total_us.store(0, std::memory_order_relaxed);
		blocking_io_exec_time_total_us.store(0, std::memory_order_relaxed);
		blocking_io_steal_attempts.store(0, std::memory_order_relaxed);
		blocking_io_steal_successes.store(0, std::memory_order_relaxed);

		compaction_queue_jobs_submitted.store(0, std::memory_order_relaxed);
		compaction_queue_jobs_completed.store(0, std::memory_order_relaxed);
		compaction_peak_queue_depth.store(0, std::memory_order_relaxed);
		compaction_enqueue_wait_total_us.store(0, std::memory_order_relaxed);
		compaction_exec_time_total_us.store(0, std::memory_order_relaxed);

		continuation_delay_total_us.store(0, std::memory_order_relaxed);
		continuation_count.store(0, std::memory_order_relaxed);

		get_async_db_op_total_us.store(0, std::memory_order_relaxed);
		get_async_db_op_count.store(0, std::memory_order_relaxed);

		wal_append_reactor_count.store(0, std::memory_order_relaxed);
		wal_append_fallback_count.store(0, std::memory_order_relaxed);
		wal_fsync_reactor_count.store(0, std::memory_order_relaxed);
		wal_fsync_fallback_count.store(0, std::memory_order_relaxed);
		wal_append_latency_total_us.store(0, std::memory_order_relaxed);
		wal_fsync_latency_total_us.store(0, std::memory_order_relaxed);
		async_wal_inflight_total_us.store(0, std::memory_order_relaxed);
		async_wal_inflight_count.store(0, std::memory_order_relaxed);
		write_groups_completed.store(0, std::memory_order_relaxed);
		write_group_requests_total.store(0, std::memory_order_relaxed);
		write_group_bytes_total.store(0, std::memory_order_relaxed);
		write_plan_mutex_wait_total_us.store(0, std::memory_order_relaxed);
		write_make_room_total_us.store(0, std::memory_order_relaxed);
		write_plan_mutex_total_us.store(0, std::memory_order_relaxed);
		write_plan_mutex_count.store(0, std::memory_order_relaxed);
		write_imm_wait_total_us.store(0, std::memory_order_relaxed);
		write_imm_wait_count.store(0, std::memory_order_relaxed);
		write_imm_wait_max_us.store(0, std::memory_order_relaxed);
		write_l0_wait_total_us.store(0, std::memory_order_relaxed);
		write_l0_wait_count.store(0, std::memory_order_relaxed);
		write_slowdown_total_us.store(0, std::memory_order_relaxed);
		write_pacing_total_us.store(0, std::memory_order_relaxed);
		write_slowdown_count.store(0, std::memory_order_relaxed);
		write_refill_count.store(0, std::memory_order_relaxed);
		write_refill_requests.store(0, std::memory_order_relaxed);
		write_refill_bytes.store(0, std::memory_order_relaxed);
		write_pacing_count.store(0, std::memory_order_relaxed);
		write_memtable_rotation_total_us.store(0, std::memory_order_relaxed);
		write_memtable_rotation_count.store(0, std::memory_order_relaxed);
		write_wal_prepare_hits.store(0, std::memory_order_relaxed);
		write_wal_prepare_failures.store(0, std::memory_order_relaxed);
		write_wal_prepare_wait_count.store(0, std::memory_order_relaxed);
		write_wal_prepare_wait_total_us.store(0, std::memory_order_relaxed);
		write_apply_total_us.store(0, std::memory_order_relaxed);
		write_apply_count.store(0, std::memory_order_relaxed);
		write_apply_batch_iterations_total.store(0, std::memory_order_relaxed);
		write_publish_mutex_total_us.store(0, std::memory_order_relaxed);
		write_publish_mutex_count.store(0, std::memory_order_relaxed);
		write_commit_total_us.store(0, std::memory_order_relaxed);
		write_commit_count.store(0, std::memory_order_relaxed);

		compaction_jobs_submitted.store(0, std::memory_order_relaxed);
		compaction_jobs_completed.store(0, std::memory_order_relaxed);
		compaction_memtable_flush_count.store(0, std::memory_order_relaxed);
		compaction_memtable_flush_total_us.store(0, std::memory_order_relaxed);
		compaction_memtable_flush_max_us.store(0, std::memory_order_relaxed);
		compaction_level_count.store(0, std::memory_order_relaxed);
		compaction_level_total_us.store(0, std::memory_order_relaxed);
		compaction_level_max_us.store(0, std::memory_order_relaxed);
		compaction_trivial_move_count.store(0, std::memory_order_relaxed);
		compaction_in_job_flush_count.store(0, std::memory_order_relaxed);
		compaction_in_job_flush_total_us.store(0, std::memory_order_relaxed);

		flush_queue_total_us.store(0, std::memory_order_relaxed);
		flush_queue_max_us.store(0, std::memory_order_relaxed);
		flush_build_total_us.store(0, std::memory_order_relaxed);
		flush_sst_sync_total_us.store(0, std::memory_order_relaxed);
		flush_deferred_count.store(0, std::memory_order_relaxed);
		merge_deferred_count.store(0, std::memory_order_relaxed);
		flush_ready_wait_total_us.store(0, std::memory_order_relaxed);
		merge_ready_wait_total_us.store(0, std::memory_order_relaxed);
		flush_during_merge_count.store(0, std::memory_order_relaxed);
		manifest_dir_sync_total_us.store(0, std::memory_order_relaxed);
		manifest_file_sync_total_us.store(0, std::memory_order_relaxed);
		write_retry_dispatch_total_us.store(0, std::memory_order_relaxed);
		peak_l0_files.store(0, std::memory_order_relaxed);

		foreground_fastpath_submits.store(0, std::memory_order_relaxed);
		steal_attempts.store(0, std::memory_order_relaxed);
		steal_successes.store(0, std::memory_order_relaxed);
		worker_local_jobs_completed.store(0, std::memory_order_relaxed);
		stolen_jobs_completed.store(0, std::memory_order_relaxed);
#endif
	}

	void RuntimeMetrics::PrintMetrics() const noexcept
	{
#ifdef PRISM_RUNTIME_METRICS
		const auto blocking_io_completed = blocking_io_jobs_completed.load(std::memory_order_relaxed);
		const auto wal_inflight_count = async_wal_inflight_count.load(std::memory_order_relaxed);
		const auto write_group_count = write_groups_completed.load(std::memory_order_relaxed);
		const auto write_plan_count = write_plan_mutex_count.load(std::memory_order_relaxed);
		const auto write_apply_stage_count = write_apply_count.load(std::memory_order_relaxed);
		const auto write_publish_count = write_publish_mutex_count.load(std::memory_order_relaxed);
		const auto write_commit_stage_count = write_commit_count.load(std::memory_order_relaxed);
		auto blocking_io_in_flight = blocking_io_jobs_submitted.load(std::memory_order_relaxed) - blocking_io_completed;
		auto compaction_in_flight = compaction_queue_jobs_submitted.load(std::memory_order_relaxed)
		    - compaction_queue_jobs_completed.load(std::memory_order_relaxed);

		std::fprintf(stderr,
		    "--- RuntimeMetrics ---\n"
		    "blocking_io_jobs_submitted: %lu\n"
		    "blocking_io_jobs_completed: %lu\n"
		    "blocking_io_in_flight:      %lu\n"
		    "blocking_io_peak_queue_depth: %lu\n"
		    "blocking_io_enqueue_wait_total_us: %lu\n"
		    "blocking_io_exec_time_total_us: %lu\n"
		    "blocking_io_avg_wait_us:    %.1f\n"
		    "blocking_io_avg_exec_us:    %.1f\n"
		    "blocking_io_steal_attempts: %lu\n"
		    "blocking_io_steal_successes:%lu\n"
		    "compaction_queue_jobs_submitted:    %lu\n"
		    "compaction_queue_jobs_completed:    %lu\n"
		    "compaction_queue_in_flight:         %lu\n"
		    "compaction_peak_queue_depth:        %lu\n"
		    "compaction_enqueue_wait_total_us:   %lu\n"
		    "compaction_exec_time_total_us:      %lu\n"
		    "compaction_avg_wait_us:             %.1f\n"
		    "compaction_avg_exec_us:             %.1f\n"
		    "continuation_count:         %lu\n"
		    "continuation_delay_total_us:%lu\n"
		    "continuation_avg_delay_us:  %.1f\n"
		    "get_async_db_op_count:      %lu\n"
		    "get_async_db_op_total_us:   %lu\n"
		    "get_async_avg_db_op_us:     %.1f\n"
		    "wal_append_reactor_count:   %lu\n"
		    "wal_append_fallback_count:  %lu\n"
		    "wal_fsync_reactor_count:    %lu\n"
		    "wal_fsync_fallback_count:   %lu\n"
		    "wal_append_latency_total_us:%lu\n"
		    "wal_fsync_latency_total_us: %lu\n"
		    "async_wal_inflight_count:   %lu\n"
		    "async_wal_inflight_total_us:%lu\n"
		    "async_wal_avg_inflight_us:  %.1f\n"
		    "write_groups_completed:     %lu\n"
		    "write_group_requests_total: %lu\n"
		    "write_group_bytes_total:    %lu\n"
		    "write_group_avg_requests:   %.1f\n"
		    "write_group_avg_bytes:      %.1f\n"
		    "write_plan_mutex_wait_total_us:%lu\n"
		    "write_plan_mutex_wait_avg_us:%.1f\n"
		    "write_plan_mutex_count:     %lu\n"
		    "write_plan_mutex_total_us:  %lu\n"
		    "write_plan_mutex_avg_us:    %.1f\n"
		    "write_apply_count:          %lu\n"
		    "write_apply_total_us:       %lu\n"
		    "write_apply_avg_us:         %.1f\n"
		    "write_apply_batch_iterations_total:%lu\n"
		    "write_apply_batches_per_group:%.1f\n"
		    "write_publish_mutex_count:  %lu\n"
		    "write_publish_mutex_total_us:%lu\n"
		    "write_publish_mutex_avg_us: %.1f\n"
		    "write_commit_count:         %lu\n"
		    "write_commit_total_us:      %lu\n"
		    "write_commit_avg_us:        %.1f\n"
		    "compaction_jobs_submitted:  %lu\n"
		    "compaction_jobs_completed:  %lu\n"
		    "active_compaction_lane:     %d\n"
		    "fallback_to_blocking_count: %lu\n"
		    "shutdown_wait_count:        %lu\n"
		    "shutdown_wait_duration_us:  %lu\n"
		    "foreground_fastpath_submits:    %lu\n"
		    "steal_attempts:             %lu\n"
		    "steal_successes:            %lu\n"
		    "worker_local_jobs_completed:%lu\n"
		    "stolen_jobs_completed:      %lu\n",
		    static_cast<unsigned long>(blocking_io_jobs_submitted.load(std::memory_order_relaxed)),
		    static_cast<unsigned long>(blocking_io_completed), static_cast<unsigned long>(blocking_io_in_flight),
		    static_cast<unsigned long>(blocking_io_peak_queue_depth.load(std::memory_order_relaxed)),
		    static_cast<unsigned long>(blocking_io_enqueue_wait_total_us.load(std::memory_order_relaxed)),
		    static_cast<unsigned long>(blocking_io_exec_time_total_us.load(std::memory_order_relaxed)),
		    blocking_io_completed > 0 ? static_cast<double>(blocking_io_enqueue_wait_total_us.load(std::memory_order_relaxed))
		            / static_cast<double>(blocking_io_completed)
		                              : 0.0,
		    blocking_io_completed > 0 ? static_cast<double>(blocking_io_exec_time_total_us.load(std::memory_order_relaxed))
		            / static_cast<double>(blocking_io_completed)
		                              : 0.0,
		    static_cast<unsigned long>(blocking_io_steal_attempts.load(std::memory_order_relaxed)),
		    static_cast<unsigned long>(blocking_io_steal_successes.load(std::memory_order_relaxed)),
		    static_cast<unsigned long>(compaction_queue_jobs_submitted.load(std::memory_order_relaxed)),
		    static_cast<unsigned long>(compaction_queue_jobs_completed.load(std::memory_order_relaxed)),
		    static_cast<unsigned long>(compaction_in_flight),
		    static_cast<unsigned long>(compaction_peak_queue_depth.load(std::memory_order_relaxed)),
		    static_cast<unsigned long>(compaction_enqueue_wait_total_us.load(std::memory_order_relaxed)),
		    static_cast<unsigned long>(compaction_exec_time_total_us.load(std::memory_order_relaxed)),
		    compaction_queue_jobs_completed > 0 ? static_cast<double>(compaction_enqueue_wait_total_us.load(std::memory_order_relaxed))
		            / static_cast<double>(compaction_queue_jobs_completed.load(std::memory_order_relaxed))
		                                        : 0.0,
		    compaction_queue_jobs_completed > 0 ? static_cast<double>(compaction_exec_time_total_us.load(std::memory_order_relaxed))
		            / static_cast<double>(compaction_queue_jobs_completed.load(std::memory_order_relaxed))
		                                        : 0.0,
		    static_cast<unsigned long>(continuation_count.load(std::memory_order_relaxed)),
		    static_cast<unsigned long>(continuation_delay_total_us.load(std::memory_order_relaxed)),
		    continuation_count > 0 ? static_cast<double>(continuation_delay_total_us.load(std::memory_order_relaxed))
		            / static_cast<double>(continuation_count.load(std::memory_order_relaxed))
		                           : 0.0,
		    static_cast<unsigned long>(get_async_db_op_count.load(std::memory_order_relaxed)),
		    static_cast<unsigned long>(get_async_db_op_total_us.load(std::memory_order_relaxed)),
		    get_async_db_op_count > 0 ? static_cast<double>(get_async_db_op_total_us.load(std::memory_order_relaxed))
		            / static_cast<double>(get_async_db_op_count.load(std::memory_order_relaxed))
		                              : 0.0,
		    static_cast<unsigned long>(wal_append_reactor_count.load(std::memory_order_relaxed)),
		    static_cast<unsigned long>(wal_append_fallback_count.load(std::memory_order_relaxed)),
		    static_cast<unsigned long>(wal_fsync_reactor_count.load(std::memory_order_relaxed)),
		    static_cast<unsigned long>(wal_fsync_fallback_count.load(std::memory_order_relaxed)),
		    static_cast<unsigned long>(wal_append_latency_total_us.load(std::memory_order_relaxed)),
		    static_cast<unsigned long>(wal_fsync_latency_total_us.load(std::memory_order_relaxed)),
		    static_cast<unsigned long>(wal_inflight_count),
		    static_cast<unsigned long>(async_wal_inflight_total_us.load(std::memory_order_relaxed)),
		    wal_inflight_count > 0
		        ? static_cast<double>(async_wal_inflight_total_us.load(std::memory_order_relaxed)) / static_cast<double>(wal_inflight_count)
		        : 0.0,
		    static_cast<unsigned long>(write_group_count),
		    static_cast<unsigned long>(write_group_requests_total.load(std::memory_order_relaxed)),
		    static_cast<unsigned long>(write_group_bytes_total.load(std::memory_order_relaxed)),
		    write_group_count > 0
		        ? static_cast<double>(write_group_requests_total.load(std::memory_order_relaxed)) / static_cast<double>(write_group_count)
		        : 0.0,
		    write_group_count > 0
		        ? static_cast<double>(write_group_bytes_total.load(std::memory_order_relaxed)) / static_cast<double>(write_group_count)
		        : 0.0,
		    static_cast<unsigned long>(write_plan_mutex_wait_total_us.load(std::memory_order_relaxed)),
		    write_plan_count > 0 ? static_cast<double>(write_plan_mutex_wait_total_us.load(std::memory_order_relaxed))
		            / static_cast<double>(write_plan_count)
		                         : 0.0,
		    static_cast<unsigned long>(write_plan_count),
		    static_cast<unsigned long>(write_plan_mutex_total_us.load(std::memory_order_relaxed)),
		    write_plan_count > 0
		        ? static_cast<double>(write_plan_mutex_total_us.load(std::memory_order_relaxed)) / static_cast<double>(write_plan_count)
		        : 0.0,
		    static_cast<unsigned long>(write_apply_stage_count),
		    static_cast<unsigned long>(write_apply_total_us.load(std::memory_order_relaxed)),
		    write_apply_stage_count > 0
		        ? static_cast<double>(write_apply_total_us.load(std::memory_order_relaxed)) / static_cast<double>(write_apply_stage_count)
		        : 0.0,
		    static_cast<unsigned long>(write_apply_batch_iterations_total.load(std::memory_order_relaxed)),
		    write_apply_stage_count > 0 ? static_cast<double>(write_apply_batch_iterations_total.load(std::memory_order_relaxed))
		            / static_cast<double>(write_apply_stage_count)
		                                : 0.0,
		    static_cast<unsigned long>(write_publish_count),
		    static_cast<unsigned long>(write_publish_mutex_total_us.load(std::memory_order_relaxed)),
		    write_publish_count > 0 ? static_cast<double>(write_publish_mutex_total_us.load(std::memory_order_relaxed))
		            / static_cast<double>(write_publish_count)
		                            : 0.0,
		    static_cast<unsigned long>(write_commit_stage_count),
		    static_cast<unsigned long>(write_commit_total_us.load(std::memory_order_relaxed)),
		    write_commit_stage_count > 0
		        ? static_cast<double>(write_commit_total_us.load(std::memory_order_relaxed)) / static_cast<double>(write_commit_stage_count)
		        : 0.0,
		    static_cast<unsigned long>(compaction_jobs_submitted.load(std::memory_order_relaxed)),
		    static_cast<unsigned long>(compaction_jobs_completed.load(std::memory_order_relaxed)),
		    active_compaction_lane.load(std::memory_order_relaxed),
		    static_cast<unsigned long>(fallback_to_blocking_count.load(std::memory_order_relaxed)),
		    static_cast<unsigned long>(shutdown_wait_count.load(std::memory_order_relaxed)),
		    static_cast<unsigned long>(shutdown_wait_duration_us.load(std::memory_order_relaxed)),
		    static_cast<unsigned long>(foreground_fastpath_submits.load(std::memory_order_relaxed)),
		    static_cast<unsigned long>(steal_attempts.load(std::memory_order_relaxed)),
		    static_cast<unsigned long>(steal_successes.load(std::memory_order_relaxed)),
		    static_cast<unsigned long>(worker_local_jobs_completed.load(std::memory_order_relaxed)),
		    static_cast<unsigned long>(stolen_jobs_completed.load(std::memory_order_relaxed)));

		std::fprintf(stderr,
		    "write_make_room_total_us:   %lu\n"
		    "write_make_room_avg_us:     %.1f\n"
		    "write_imm_wait_count:       %lu\n"
		    "write_imm_wait_total_us:    %lu\n"
		    "write_imm_wait_max_us:      %lu\n"
		    "write_l0_wait_count:        %lu\n"
		    "write_l0_wait_total_us:     %lu\n"
		    "write_slowdown_count:       %lu\n"
		    "write_refill_count:         %lu\n"
		    "write_refill_requests:      %lu\n"
		    "write_refill_bytes:         %lu\n"
		    "write_pacing_count:         %lu\n"
		    "write_slowdown_total_us:    %lu\n"
		    "write_pacing_total_us:      %lu\n"
		    "write_memtable_rotation_count:%lu\n"
		    "write_memtable_rotation_total_us:%lu\n"
		    "write_wal_prepare_hits:%lu\n"
		    "write_wal_prepare_failures:%lu\n"
		    "write_wal_prepare_wait_count:%lu\n"
		    "write_wal_prepare_wait_total_us:%lu\n"
		    "compaction_memtable_flush_count:%lu\n"
		    "compaction_memtable_flush_total_us:%lu\n"
		    "compaction_memtable_flush_max_us:%lu\n"
		    "compaction_level_count:      %lu\n"
		    "compaction_level_total_us:   %lu\n"
		    "compaction_level_max_us:     %lu\n"
		    "compaction_trivial_move_count:%lu\n"
		    "compaction_in_job_flush_count:%lu\n"
		    "compaction_in_job_flush_total_us:%lu\n",
		    static_cast<unsigned long>(write_make_room_total_us.load(std::memory_order_relaxed)),
		    write_plan_count > 0
		        ? static_cast<double>(write_make_room_total_us.load(std::memory_order_relaxed)) / static_cast<double>(write_plan_count)
		        : 0.0,
		    static_cast<unsigned long>(write_imm_wait_count.load(std::memory_order_relaxed)),
		    static_cast<unsigned long>(write_imm_wait_total_us.load(std::memory_order_relaxed)),
		    static_cast<unsigned long>(write_imm_wait_max_us.load(std::memory_order_relaxed)),
		    static_cast<unsigned long>(write_l0_wait_count.load(std::memory_order_relaxed)),
		    static_cast<unsigned long>(write_l0_wait_total_us.load(std::memory_order_relaxed)),
		    static_cast<unsigned long>(write_slowdown_count.load(std::memory_order_relaxed)),
		    static_cast<unsigned long>(write_refill_count.load(std::memory_order_relaxed)),
		    static_cast<unsigned long>(write_refill_requests.load(std::memory_order_relaxed)),
		    static_cast<unsigned long>(write_refill_bytes.load(std::memory_order_relaxed)),
		    static_cast<unsigned long>(write_pacing_count.load(std::memory_order_relaxed)),
		    static_cast<unsigned long>(write_slowdown_total_us.load(std::memory_order_relaxed)),
		    static_cast<unsigned long>(write_pacing_total_us.load(std::memory_order_relaxed)),
		    static_cast<unsigned long>(write_memtable_rotation_count.load(std::memory_order_relaxed)),
		    static_cast<unsigned long>(write_memtable_rotation_total_us.load(std::memory_order_relaxed)),
		    static_cast<unsigned long>(write_wal_prepare_hits.load(std::memory_order_relaxed)),
		    static_cast<unsigned long>(write_wal_prepare_failures.load(std::memory_order_relaxed)),
		    static_cast<unsigned long>(write_wal_prepare_wait_count.load(std::memory_order_relaxed)),
		    static_cast<unsigned long>(write_wal_prepare_wait_total_us.load(std::memory_order_relaxed)),
		    static_cast<unsigned long>(compaction_memtable_flush_count.load(std::memory_order_relaxed)),
		    static_cast<unsigned long>(compaction_memtable_flush_total_us.load(std::memory_order_relaxed)),
		    static_cast<unsigned long>(compaction_memtable_flush_max_us.load(std::memory_order_relaxed)),
		    static_cast<unsigned long>(compaction_level_count.load(std::memory_order_relaxed)),
		    static_cast<unsigned long>(compaction_level_total_us.load(std::memory_order_relaxed)),
		    static_cast<unsigned long>(compaction_level_max_us.load(std::memory_order_relaxed)),
		    static_cast<unsigned long>(compaction_trivial_move_count.load(std::memory_order_relaxed)),
		    static_cast<unsigned long>(compaction_in_job_flush_count.load(std::memory_order_relaxed)),
		    static_cast<unsigned long>(compaction_in_job_flush_total_us.load(std::memory_order_relaxed)));

		std::fprintf(stderr,
		    "flush_queue_total_us: %lu\n"
		    "flush_queue_max_us: %lu\n"
		    "flush_build_total_us: %lu\n"
		    "flush_sst_sync_total_us: %lu\n"
		    "flush_deferred_count: %lu\n"
		    "merge_deferred_count: %lu\n"
		    "flush_ready_wait_total_us: %lu\n"
		    "merge_ready_wait_total_us: %lu\n"
		    "flush_during_merge_count: %lu\n"
		    "manifest_dir_sync_total_us: %lu\n"
		    "manifest_file_sync_total_us: %lu\n"
		    "write_retry_dispatch_total_us: %lu\n"
		    "peak_l0_files: %lu\n",
		    static_cast<unsigned long>(flush_queue_total_us.load(std::memory_order_relaxed)),
		    static_cast<unsigned long>(flush_queue_max_us.load(std::memory_order_relaxed)),
		    static_cast<unsigned long>(flush_build_total_us.load(std::memory_order_relaxed)),
		    static_cast<unsigned long>(flush_sst_sync_total_us.load(std::memory_order_relaxed)),
		    static_cast<unsigned long>(flush_deferred_count.load(std::memory_order_relaxed)),
		    static_cast<unsigned long>(merge_deferred_count.load(std::memory_order_relaxed)),
		    static_cast<unsigned long>(flush_ready_wait_total_us.load(std::memory_order_relaxed)),
		    static_cast<unsigned long>(merge_ready_wait_total_us.load(std::memory_order_relaxed)),
		    static_cast<unsigned long>(flush_during_merge_count.load(std::memory_order_relaxed)),
		    static_cast<unsigned long>(manifest_dir_sync_total_us.load(std::memory_order_relaxed)),
		    static_cast<unsigned long>(manifest_file_sync_total_us.load(std::memory_order_relaxed)),
		    static_cast<unsigned long>(write_retry_dispatch_total_us.load(std::memory_order_relaxed)),
		    static_cast<unsigned long>(peak_l0_files.load(std::memory_order_relaxed)));
#endif
	}

	RuntimeMetrics& RuntimeMetrics::Instance() noexcept
	{
		static RuntimeMetrics metrics;
		return metrics;
	}
} // namespace prism
