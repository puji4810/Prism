#include "table.h"
#include "async_env.h"
#include "cache.h"
#include "coding.h"
#include "filter_policy.h"
#include "comparator.h"
#include <cstdint>
#include <memory>

namespace prism
{

	Status Table::Open(const Options& options, RandomAccessFile* file, uint64_t file_size, Table** table)
	{
		*table = nullptr;
		if (file_size < Footer::kEncodedLength)
		{
			return Status::Corruption("file is too short");
		}

		char footer_space[Footer::kEncodedLength];
		Slice footer_input;
		Status s = file->Read(file_size - Footer::kEncodedLength, Footer::kEncodedLength, &footer_input, footer_space);
		if (!s.ok())
		{
			return s;
		}

		Footer footer;
		s = footer.DecodeFrom(footer_input);
		if (!s.ok())
		{
			return s;
		}

		BlockContents index_block_contents;
		ReadOptions opt;
		if (options.paranoid_checks)
		{
			opt.verify_checksums = true;
		}
		s = ReadBlock(file, opt, footer.index_handle(), &index_block_contents);

		if (s.ok())
		{
			// We've successfully read the footer and the index block: we're
			// ready to serve requests.
			Block* index_block = new Block(index_block_contents);
			Rep* rep = new Table::Rep;
			rep->options = options;
			rep->file = file;
			rep->metaindex_handle = footer.metaindex_handle();
			rep->index_block = index_block;
			rep->cache_id = (options.block_cache ? options.block_cache->NewId() : 0);
			rep->filter_data = nullptr;
			rep->filter = nullptr;
			*table = new Table(rep);
			(*table)->ReadMeta(footer);
		}

		return s;
	}

	Table::~Table() { delete rep_; }

	void Table::ReadMeta(const Footer& footer)
	{
		if (rep_->options.filter_policy == nullptr)
		{
			return; // No filter configured.
		}

		ReadOptions opt;
		if (rep_->options.paranoid_checks)
		{
			opt.verify_checksums = true;
		}
		BlockContents contents;
		Status s = ReadBlock(rep_->file, opt, footer.metaindex_handle(), &contents);
		if (!s.ok())
		{
			// Meta information is optional; ignore errors.
			return;
		}

		Block* meta = new Block(contents);
		Iterator* iter = meta->NewIterator(BytewiseComparator());
		std::string key = "filter.";
		key.append(rep_->options.filter_policy->Name());
		iter->Seek(key);
		if (iter->Valid() && iter->key() == Slice(key))
		{
			ReadFilter(iter->value());
		}
		delete iter;
		delete meta;
	}

	void Table::ReadFilter(const Slice& filter_handle_value)
	{
		Slice v = filter_handle_value;
		BlockHandle filter_handle;
		Status s = filter_handle.DecodeFrom(v);
		if (!s.ok())
		{
			return;
		}

		ReadOptions opt;
		if (rep_->options.paranoid_checks)
		{
			opt.verify_checksums = true;
		}
		BlockContents block;
		s = ReadBlock(rep_->file, opt, filter_handle, &block);
		if (!s.ok())
		{
			return;
		}

		if (block.heap_allocated)
		{
			// Remember underlying buffer for later deletion.
			rep_->filter_data = block.data.data();
		}
		rep_->filter = new FilterBlockReader(rep_->options.filter_policy, block.data);
	}

	static void DeleteBlock(void* arg, void* /*ignored*/) { delete reinterpret_cast<Block*>(arg); }

	static void DeleteCachedBlock(const Slice& /*key*/, void* value)
	{
		Block* block = reinterpret_cast<Block*>(value);
		delete block;
	}

	static Status SaveSeekValue(void* arg, const Slice&, const Slice& value)
	{
		*static_cast<Slice*>(arg) = value;
		return Status::OK();
	}

	static void ReleaseBlock(void* arg, void* h)
	{
		Cache* cache = reinterpret_cast<Cache*>(arg);
		Cache::Handle* handle = reinterpret_cast<Cache::Handle*>(h);
		cache->Release(handle);
	}

	// The cache key is a pair of fixed-width integers. Keep it on the stack
	// for hits and rebuild it from the offset only when inserting a new block.
	struct BlockCacheKey
	{
		char bytes[16];

		BlockCacheKey(uint64_t table_id, uint64_t offset)
		{
			EncodeFixed64(bytes, table_id);
			EncodeFixed64(bytes + 8, offset);
		}
		Slice slice() const { return Slice(bytes, sizeof(bytes)); }
	};

	Iterator* Table::BlockReaderByHandle(Table* table, const ReadOptions& options, const BlockHandle& handle)
	{
		Cache* block_cache = table->rep_->options.block_cache;
		Block* block = nullptr;
		Cache::Handle* cache_handle = nullptr;

		BlockContents contents;
		if (block_cache != nullptr)
		{
			const BlockCacheKey cache_key(table->rep_->cache_id, handle.offset());
			const Slice key = cache_key.slice();

			cache_handle = block_cache->Lookup(key);
			if (cache_handle != nullptr)
			{
				block = reinterpret_cast<Block*>(block_cache->Value(cache_handle));
			}
			else
			{
				Status s = ReadBlock(table->rep_->file, options, handle, &contents);
				if (s.ok())
				{
					block = new Block(contents);
					if (contents.cachable && options.fill_cache)
					{
						cache_handle = block_cache->Insert(key, block, block->size(), &DeleteCachedBlock);
					}
				}
				else
				{
					return NewErrorIterator(s);
				}
			}
		}
		else
		{
			Status s = ReadBlock(table->rep_->file, options, handle, &contents);
			if (!s.ok())
			{
				return NewErrorIterator(s);
			}
			block = new Block(contents);
		}

		Iterator* iter = block->NewIterator(table->rep_->options.comparator);
		if (cache_handle == nullptr)
		{
			iter->RegisterCleanup(&DeleteBlock, block, nullptr);
		}
		else
		{
			iter->RegisterCleanup(&ReleaseBlock, block_cache, cache_handle);
		}
		return iter;
	}

	Iterator* Table::BlockReader(void* arg, const ReadOptions& options, const Slice& index_value)
	{
		Table* table = reinterpret_cast<Table*>(arg);
		BlockHandle handle;
		Slice input = index_value;
		Status s = handle.DecodeFrom(input);
		if (!s.ok())
		{
			return NewErrorIterator(s);
		}
		return table->BlockReaderByHandle(table, options, handle);
	}

	std::optional<Status> Table::ProbeBlock(const Slice& key, void* arg, HandleResult handle_result, BlockHandle& handle)
	{
		Slice encoded;
		bool found = false;
		Status status = rep_->index_block->Seek(rep_->options.comparator, key, &encoded, &SaveSeekValue, &found);
		if (!status.ok() || !found)
			return status;

		status = handle.DecodeFrom(encoded);
		if (!status.ok() || (rep_->filter && !rep_->filter->KeyMayMatch(handle.offset(), key)))
			return status;

		auto* cache = rep_->options.block_cache;
		if (cache != nullptr)
		{
			const BlockCacheKey cache_key(rep_->cache_id, handle.offset());
			if (auto* entry = cache->Lookup(cache_key.slice()))
			{
				auto* block = static_cast<Block*>(cache->Value(entry));
				status = block->Seek(rep_->options.comparator, key, arg, handle_result, &found);
				cache->Release(entry);
				return status;
			}
		}
		return std::nullopt;
	}

	Status Table::SeekLoadedBlock(
	    const BlockContents& contents, const BlockHandle& handle, bool fill_cache, const Slice& key, void* arg, HandleResult handle_result)
	{
		bool found = false;
		auto* cache = rep_->options.block_cache;
		if (cache == nullptr || !contents.cachable || !fill_cache)
		{
			Block block(contents);
			return block.Seek(rep_->options.comparator, key, arg, handle_result, &found);
		}

		const BlockCacheKey cache_key(rep_->cache_id, handle.offset());
		auto* block = new Block(contents);
		auto* entry = cache->Insert(cache_key.slice(), block, block->size(), &DeleteCachedBlock);
		Status status = block->Seek(rep_->options.comparator, key, arg, handle_result, &found);
		cache->Release(entry);
		return status;
	}

	Status Table::InternalGet(const ReadOptions& options, const Slice& key, void* arg, HandleResult handle_result)
	{
		BlockHandle handle;
		if (auto result = ProbeBlock(key, arg, handle_result, handle))
			return std::move(*result);

		BlockContents contents;
		Status status = ReadBlock(rep_->file, options, handle, &contents);
		if (!status.ok())
			return status;
		return SeekLoadedBlock(contents, handle, options.fill_cache, key, arg, handle_result);
	}

	void Table::InternalGetAsyncCallback(AsyncRuntime& runtime, RandomAccessFile& file, ReadOptions options, std::string key, void* arg,
	    HandleResult handle_result, AsyncGetCallback completion)
	{
		BlockHandle handle;
		if (auto result = ProbeBlock(key, arg, handle_result, handle))
		{
			completion(std::move(*result));
			return;
		}

		ReadBlockAsyncCallback(runtime, file, options, handle,
		    [this, handle, fill_cache = options.fill_cache, key = std::move(key), arg, handle_result, completion = std::move(completion)](
		        Result<BlockContents> contents) mutable {
			    if (!contents)
			    {
				    completion(std::move(contents.error()));
				    return;
			    }
			    completion(SeekLoadedBlock(*contents, handle, fill_cache, key, arg, handle_result));
		    });
	}

	Iterator* Table::NewIterator(const ReadOptions& options) const
	{
		return NewTwoLevelIterator(
		    rep_->index_block->NewIterator(rep_->options.comparator), &Table::BlockReader, const_cast<Table*>(this), options);
	}

	uint64_t Table::ApproximateOffsetOf(const Slice& key) const
	{
		Iterator* index_iter = rep_->index_block->NewIterator(rep_->options.comparator);
		index_iter->Seek(key);
		uint64_t result;
		if (index_iter->Valid())
		{
			BlockHandle handle;
			Slice input = index_iter->value();
			Status s = handle.DecodeFrom(input);
			if (s.ok())
			{
				result = handle.offset();
			}
			else
			{
				result = rep_->metaindex_handle.offset();
			}
		}
		else
		{
			result = rep_->metaindex_handle.offset();
		}

		delete index_iter;
		return result;
	}
}
