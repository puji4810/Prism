#ifndef PRISM_ASYNC_OP_H
#define PRISM_ASYNC_OP_H

#include "continuation.h"

#ifdef PRISM_RUNTIME_METRICS
#include "runtime_metrics.h"
#include <chrono>
#endif

#include <exception>
#include <functional>
#include <memory>
#include <optional>
#include <type_traits>
#include <utility>

namespace prism
{
	// Lazy, single-use work. The work executor and continuation target are
	// independent. Keep both executors and the awaiting frame alive until resume.
	template <typename T>
	class AsyncOp
	{
		struct State;

	public:
		using ValueType = T;
		using Work = std::move_only_function<T()>;

		template <typename Executor>
		AsyncOp(Executor& executor, Work work)
		    : state_(std::make_unique<State>(ExecutorRef(executor), std::move(work)))
		{
			// Runtime lanes supply their CPU pool even when used directly.
			if constexpr (requires { executor.DefaultResumePool(); })
				state_->fallback = executor.DefaultResumePool();
			else if constexpr (std::is_same_v<Executor, CpuThreadPool>)
				state_->fallback = &executor;
		}

		template <typename Executor>
		AsyncOp(Executor& executor, void* keep_alive, void (*release_keep_alive)(void*), Work work)
		    : AsyncOp(executor, std::move(work))
		{
			state_->keep_alive.ptr = keep_alive;
			state_->keep_alive.release = release_keep_alive;
		}

		AsyncOp ResumeOn(ResumeTarget target) && noexcept
		{
			state_->continuation.Bind(target);
			return std::move(*this);
		}

		struct Awaiter
		{
			std::unique_ptr<State> state;
			bool await_ready() const noexcept { return false; }

			bool await_suspend(std::coroutine_handle<> handle) const
			{
				auto* st = state.get();
				st->continuation.Start(handle, st->fallback);
#ifdef PRISM_RUNTIME_METRICS
				st->suspend_time = std::chrono::steady_clock::now();
#endif
				st->executor.Submit([st] {
					try
					{
						if constexpr (std::is_void_v<T>)
							st->work();
						else
							st->value.emplace(st->work());
					}
					catch (...)
					{
						st->exception = std::current_exception();
					}
#ifdef PRISM_RUNTIME_METRICS
					const auto elapsed = std::chrono::steady_clock::now() - st->suspend_time;
					auto& metrics = RuntimeMetrics::Instance();
					metrics.continuation_delay_total_us.fetch_add(
					    std::chrono::duration_cast<std::chrono::microseconds>(elapsed).count(), std::memory_order_relaxed);
					metrics.continuation_count.fetch_add(1, std::memory_order_relaxed);
#endif
					st->continuation.Complete();
				});
				return st->continuation.TrySuspend();
			}

			T await_resume() const
			{
				if (state->exception)
					std::rethrow_exception(state->exception);
				if constexpr (!std::is_void_v<T>)
					return std::move(*state->value);
			}
		};

		Awaiter operator co_await() && noexcept { return Awaiter{ std::move(state_) }; }

	private:
		struct State
		{
			struct KeepAlive
			{
				~KeepAlive()
				{
					if (ptr)
						release(ptr);
				}
				void* ptr = nullptr;
				void (*release)(void*) = nullptr;
			};

			State(ExecutorRef exec, Work w)
			    : executor(exec)
			    , work(std::move(w))
			{
			}

			ExecutorRef executor;
			CpuThreadPool* fallback = nullptr;
			KeepAlive keep_alive;
			Work work;
			struct Empty
			{
			};
			[[no_unique_address]] std::conditional_t<std::is_void_v<T>, Empty, std::optional<T>> value;
			std::exception_ptr exception;
			Continuation continuation;
#ifdef PRISM_RUNTIME_METRICS
			std::chrono::steady_clock::time_point suspend_time;
#endif
		};

		std::unique_ptr<State> state_;
	};
}

#endif
