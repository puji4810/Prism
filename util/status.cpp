#include "status.h"
#include <array>
#include <cstdint>
#include <cstring>
#include <string_view>

namespace prism
{
	const char* Status::CopyState(const char* state)
	{
		uint32_t size;
		std::memcpy(&size, state, sizeof(size));
		char* result = new char[size + 5];
		std::memcpy(result, state, size + 5);
		return result;
	}

	Status::Status(Code code, const Slice& msg, const Slice& msg2)
	{
		assert(code != kOk);
		const uint32_t len1 = static_cast<uint32_t>(msg.size());
		const uint32_t len2 = static_cast<uint32_t>(msg2.size());
		const uint32_t size = len1 + (len2 ? (2 + len2) : 0);
		char* result = new char[size + 5];
		std::memcpy(result, &size, sizeof(size));
		result[4] = static_cast<char>(code);
		if (len1 != 0)
		{
			std::memcpy(result + 5, msg.data(), len1);
		}
		if (len2)
		{
			result[5 + len1] = ':';
			result[6 + len1] = ' ';
			std::memcpy(result + 7 + len1, msg2.data(), len2);
		}
		state_ = result;
	}

	std::string Status::ToString() const
	{
		static constexpr auto prefixes = std::to_array<std::string_view>(
		    { "OK", "NotFound: ", "Corruption: ", "Not implemented: ", "Invalid argument: ", "IO error: ", "Shutdown: ", "Busy: " });
		static_assert(prefixes.size() == kCodeCount);

		if (ok())
			return std::string(prefixes[kOk]);

		uint32_t length;
		std::memcpy(&length, state_, sizeof(length));
		const auto index = code();
		std::string result;
		if (index < prefixes.size())
		{
			const auto prefix = prefixes[index];
			result.reserve(prefix.size() + length);
			result.append(prefix);
		}
		else
		{
			result = "Unknown code(" + std::to_string(index) + "): ";
		}
		result.append(state_ + 5, length);
		return result;
	}

} // namespace prism
