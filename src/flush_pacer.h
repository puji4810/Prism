#ifndef PRISM_FLUSH_PACER_H
#define PRISM_FLUSH_PACER_H

#include <algorithm>
#include <chrono>
#include <cstddef>

namespace prism
{
	// One sample per successful immutable flush, including compaction queue
	// and MANIFEST time. All calls are serialized by the DB mutex.
	class FlushPacer
	{
	public:
		using Clock = std::chrono::steady_clock;
		using Micros = std::chrono::microseconds;

		void Begin(Clock::time_point now, std::size_t immutable_bytes, std::size_t empty_bytes)
		{
			start_ = now;
			bytes_ = immutable_bytes;
			empty_ = empty_bytes;
			groups_ = 0;
		}

		void Finish(Clock::time_point now)
		{
			const auto elapsed = std::chrono::duration_cast<Micros>(now - start_).count();
			if (bytes_ && elapsed > 0)
			{
				const double sample = static_cast<double>(elapsed) / bytes_;
				// Give the latest observation 1/4 weight and limit the influence
				// of a single unusually long flush on subsequent rotations.
				us_per_byte_ = us_per_byte_ == 0 ? sample : 0.75 * us_per_byte_ + 0.25 * std::min(sample, 2 * us_per_byte_);
			}
			bytes_ = 0;
		}

		void RecordGroup() { ++groups_; }

		Micros Delay(Clock::time_point now, std::size_t used, std::size_t capacity) const
		{
			if (!groups_ || !bytes_ || us_per_byte_ == 0 || used <= empty_ || used > capacity)
				return Micros::zero();

			// Let bursts use the first quarter freely. The target elapsed time
			// grows faster near full. Time already spent on WAL or timers counts.
			const double fill = static_cast<double>(used - empty_) / (capacity - empty_);
			if (fill < 0.25)
				return Micros::zero();
			// A timer would dominate small groups. Skip pacing when even two
			// average groups consume less flush time than one useful timer.
			const double flush_us = us_per_byte_ * bytes_;
			if (flush_us * fill < groups_ * (kMinDelayUs / 2))
				return Micros::zero();
			const double target = flush_us * fill * fill;
			const auto elapsed = std::chrono::duration_cast<Micros>(now - start_).count();
			const double ahead = target - elapsed;
			if (ahead < kMinDelayUs)
				return Micros::zero();
			return Micros(static_cast<Micros::rep>(std::min(ahead, kMaxDelayUs)));
		}

	private:
		static constexpr double kMinDelayUs = 50;
		static constexpr double kMaxDelayUs = 250;
		Clock::time_point start_;
		std::size_t bytes_ = 0;
		std::size_t empty_ = 0;
		std::size_t groups_ = 0;
		double us_per_byte_ = 0;
	};
} // namespace prism

#endif // PRISM_FLUSH_PACER_H
