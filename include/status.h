#ifndef STATUS_H_
#define STATUS_H_

#include <algorithm>
#include <string>
#include "slice.h"

namespace prism
{
	// A Status encapsulates the result of an operation. It may indicate success,
	// or it may indicate an error with an associated error message.
	//
	// Multiple threads can invoke const methods on a Status without
	// external synchronization, but if any of the threads may call a
	// non-const method, all threads accessing the same Status must use
	// external synchronization.
	class Status
	{
	public:
		// Create a success status.
		constexpr Status() noexcept
		    : state_(nullptr)
		{
		}

		constexpr ~Status() { delete[] state_; }

		Status(const Status& rhs);
		Status& operator=(const Status& rhs);

		Status(Status&& rhs) noexcept
		    : state_(rhs.state_)
		{
			rhs.state_ = nullptr;
		}

		Status& operator=(Status&& rhs) noexcept;

		// Return a success status.
		static constexpr Status OK() noexcept { return Status(); }

		// Return error status of an appropriate type.
		static Status NotFound(const Slice& msg, const Slice& msg2 = Slice()) { return Status(kNotFound, msg, msg2); }

		static Status Corruption(const Slice& msg, const Slice& msg2 = Slice()) { return Status(kCorruption, msg, msg2); }

		static Status NotSupported(const Slice& msg, const Slice& msg2 = Slice()) { return Status(kNotSupported, msg, msg2); }

		static Status InvalidArgument(const Slice& msg, const Slice& msg2 = Slice()) { return Status(kInvalidArgument, msg, msg2); }

		static Status IOError(const Slice& msg, const Slice& msg2 = Slice()) { return Status(kIOError, msg, msg2); }

		static Status Shutdown() { return Status(kShutdown, "database shutting down", Slice()); }

		static Status Busy(const Slice& message) { return Status(kBusy, message, Slice()); }

		constexpr bool IsShutdown() const { return code() == kShutdown; }

		constexpr bool IsBusy() const { return code() == kBusy; }

		// Returns true iff the status indicates success.
		constexpr bool ok() const { return (state_ == nullptr); }

		// Returns true iff the status indicates a NotFound error.
		constexpr bool IsNotFound() const { return code() == kNotFound; }

		// Returns true iff the status indicates a Corruption error.
		constexpr bool IsCorruption() const { return code() == kCorruption; }

		// Returns true iff the status indicates an IOError.
		constexpr bool IsIOError() const { return code() == kIOError; }

		// Returns true iff the status indicates a NotSupportedError.
		constexpr bool IsNotSupportedError() const { return code() == kNotSupported; }

		// Returns true iff the status indicates an InvalidArgument.
		constexpr bool IsInvalidArgument() const { return code() == kInvalidArgument; }

		// Return a string representation of this status suitable for printing.
		// Returns the string "OK" for success.
		std::string ToString() const;

	private:
		enum Code : unsigned char
		{
			kOk = 0,
			kNotFound = 1,
			kCorruption = 2,
			kNotSupported = 3,
			kInvalidArgument = 4,
			kIOError = 5,
			kShutdown = 6,
			kBusy = 7,
			kCodeCount
		};

		constexpr Code code() const { return (state_ == nullptr) ? kOk : static_cast<Code>(state_[4]); }

		Status(Code code, const Slice& msg, const Slice& msg2);
		static const char* CopyState(const char* s);

		// OK status has a null state_.  Otherwise, state_ is a new[] array
		// of the following form:
		//    state_[0..3] == length of message
		//    state_[4]    == code
		//    state_[5..]  == message
		const char* state_;
	};

	inline Status::Status(const Status& rhs) { state_ = (rhs.state_ == nullptr) ? nullptr : CopyState(rhs.state_); }

	inline Status& Status::operator=(const Status& rhs)
	{
		// The following condition catches both aliasing (when this == &rhs),
		// and the common case where both rhs and *this are ok.
		if (state_ != rhs.state_)
		{
			delete[] state_;
			state_ = (rhs.state_ == nullptr) ? nullptr : CopyState(rhs.state_);
		}
		return *this;
	}

	inline Status& Status::operator=(Status&& rhs) noexcept
	{
		std::swap(state_, rhs.state_);
		return *this;
	}

} // namespace prism

#endif // STATUS_H_
