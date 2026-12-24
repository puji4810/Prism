#ifndef PRISM_OPERATION_SCOPE_H
#define PRISM_OPERATION_SCOPE_H

#include <array>
#include <atomic>
#include <cassert>
#include <cstddef>
#include <cstdint>
#include <functional>
#include <utility>

namespace prism
{
	// A guard follows one logical operation across executor hops. The high bit
	// seals each counter, so entry and the final release cannot miss each other.
	// Only the closing path touches the shared countdown.
	template <std::size_t N>
	class OperationScope
	{
		static constexpr uint32_t kClosed = uint32_t{ 1 } << 31;
		struct alignas(64) Slot
		{
			std::atomic<uint32_t> state{ 0 };
		};

	public:
		class Guard
		{
		public:
			Guard() = default;
			Guard(const Guard&) = delete;
			Guard& operator=(const Guard&) = delete;
			Guard(Guard&& other) noexcept
			    : scope_(std::exchange(other.scope_, nullptr))
			    , slot_(other.slot_)
			{
			}
			Guard& operator=(Guard&& other) noexcept
			{
				if (this != &other)
				{
					Reset();
					scope_ = std::exchange(other.scope_, nullptr);
					slot_ = other.slot_;
				}
				return *this;
			}
			~Guard() { Reset(); }
			explicit operator bool() const noexcept { return scope_ != nullptr; }

			void Reset() noexcept
			{
				if (auto* scope = std::exchange(scope_, nullptr))
					scope->Leave(*slot_);
			}

		private:
			friend class OperationScope;
			Guard(OperationScope& scope, Slot& slot)
			    : scope_(&scope)
			    , slot_(&slot)
			{
			}
			OperationScope* scope_ = nullptr;
			Slot* slot_ = nullptr;
		};

		[[nodiscard]] Guard TryEnter(std::size_t index) noexcept
		{
			auto& slot = slots_[index];
			auto state = slot.state.load(std::memory_order_relaxed);
			while (!(state & kClosed))
			{
				assert(state < kClosed - 1);
				if (slot.state.compare_exchange_weak(state, state + 1, std::memory_order_acq_rel, std::memory_order_relaxed))
					return Guard(*this, slot);
			}
			return { };
		}

		bool Idle(std::size_t index) const noexcept { return (slots_[index].state.load(std::memory_order_acquire) & ~kClosed) == 0; }

		// The owner elects one closer. An extra reference keeps the scope alive
		// until the scan itself finishes, including when the last slot is idle.
		void CloseAdmission(std::move_only_function<void()> drained)
		{
			drained_ = std::move(drained);
			std::size_t idle = 1;
			for (auto& slot : slots_)
			{
				const auto previous = slot.state.fetch_or(kClosed, std::memory_order_acq_rel);
				assert(!(previous & kClosed));
				if (previous == 0)
					++idle;
			}
			Arrive(idle);
		}

	private:
		void Leave(Slot& slot) noexcept
		{
			const auto previous = slot.state.fetch_sub(1, std::memory_order_acq_rel);
			assert((previous & ~kClosed) != 0);
			if (previous == kClosed + 1)
				Arrive(1);
		}

		void Arrive(std::size_t count)
		{
			if (remaining_.fetch_sub(count, std::memory_order_acq_rel) == count)
			{
				auto done = std::move(drained_);
				done();
			}
		}

		std::array<Slot, N> slots_;
		std::atomic<std::size_t> remaining_{ N + 1 };
		std::move_only_function<void()> drained_;
	};
}

#endif
