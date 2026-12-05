//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/execution/direct_join_key_set.hpp
//
//===----------------------------------------------------------------------===//

#pragma once

#include "duckdb/common/exception.hpp"
#include "duckdb/common/limits.hpp"
#include "duckdb/common/types/string_heap.hpp"
#include "duckdb/common/vector/vector_iterator.hpp"
#include "duckdb/common/vector_operations/vector_operations.hpp"
#include "duckdb/main/client_context.hpp"
#include "duckdb/storage/buffer_manager.hpp"

namespace duckdb {

//! In-memory existence-join keys stored directly in an open-addressing table.
class DirectJoinKeySet {
public:
	DirectJoinKeySet(ClientContext &context, const LogicalType &type)
	    : allocator(BufferAllocator::Get(context)), strings(type.InternalType() == PhysicalType::VARCHAR),
	      string_heap(allocator), capacity(INITIAL_CAPACITY) {
		entries = strings ? Allocate<string_t>(capacity) : Allocate<uint64_t>(capacity);
	}

	idx_t Count() const {
		return entry_count + (has_null ? 1 : 0);
	}

	void Insert(Vector &keys) {
		SelectionVector unused;
		Process<true>(keys, unused);
	}

	idx_t Lookup(Vector &keys, SelectionVector &found) {
		return Process<false>(keys, found);
	}

	void Combine(DirectJoinKeySet &other) {
		D_ASSERT(strings == other.strings);
		has_null = has_null || other.has_null;
		if (strings) {
			CombineTyped<string_t>(other);
		} else {
			CombineTyped<uint64_t>(other);
		}
	}

private:
	template <class KEY>
	static constexpr idx_t EntrySize() {
		return sizeof(KEY) + sizeof(hash_t) + sizeof(uint8_t);
	}

	template <class KEY>
	AllocatedData Allocate(idx_t table_capacity) {
		auto table = allocator.Allocate(table_capacity * EntrySize<KEY>());
		memset(table.get() + table_capacity * (sizeof(KEY) + sizeof(hash_t)), 0, table_capacity);
		return table;
	}

	template <class KEY>
	bool Occupied(idx_t slot) const {
		return entries.get()[capacity * (sizeof(KEY) + sizeof(hash_t)) + slot] != 0;
	}

	template <class KEY>
	idx_t FindSlot(const KEY &key, hash_t hash) const {
		auto slot = hash & (capacity - 1);
		while (Occupied<KEY>(slot) && Load<KEY>(entries.get() + slot * sizeof(KEY)) != key) {
			slot = (slot + 1) & (capacity - 1);
		}
		return slot;
	}

	template <class KEY>
	void StoreKey(idx_t slot, const KEY &key, hash_t hash) {
		Store<KEY>(key, entries.get() + slot * sizeof(KEY));
		Store<hash_t>(hash, entries.get() + capacity * sizeof(KEY) + slot * sizeof(hash_t));
		entries.get()[capacity * (sizeof(KEY) + sizeof(hash_t)) + slot] = 1;
	}

	void OwnKey(uint64_t &) {
	}

	void OwnKey(string_t &key) {
		if (!key.IsInlined()) {
			key = string_heap.AddString(key);
		}
	}

	template <class KEY>
	void Grow() {
		if (capacity > NumericLimits<idx_t>::Maximum() / 2 / EntrySize<KEY>()) {
			throw OutOfMemoryException("Direct join key set is too large");
		}
		auto old_capacity = capacity;
		auto old_entries = std::move(entries);
		auto new_entries = Allocate<KEY>(old_capacity * 2);
		entries = std::move(new_entries);
		capacity *= 2;
		for (idx_t slot = 0; slot < old_capacity; slot++) {
			if (!old_entries.get()[old_capacity * (sizeof(KEY) + sizeof(hash_t)) + slot]) {
				continue;
			}
			auto key = Load<KEY>(old_entries.get() + slot * sizeof(KEY));
			auto hash = Load<hash_t>(old_entries.get() + old_capacity * sizeof(KEY) + slot * sizeof(hash_t));
			StoreKey(FindSlot(key, hash), key, hash);
		}
	}

	template <class KEY>
	void InsertKey(KEY key, hash_t hash) {
		auto slot = FindSlot(key, hash);
		if (Occupied<KEY>(slot)) {
			return;
		}
		if (entry_count == capacity / 2) {
			Grow<KEY>();
			slot = FindSlot(key, hash);
		}
		OwnKey(key);
		StoreKey(slot, key, hash);
		entry_count++;
	}

	template <class KEY>
	void CombineTyped(DirectJoinKeySet &other) {
		for (idx_t slot = 0; slot < other.capacity; slot++) {
			if (!other.Occupied<KEY>(slot)) {
				continue;
			}
			auto key = Load<KEY>(other.entries.get() + slot * sizeof(KEY));
			auto hash = Load<hash_t>(other.entries.get() + other.capacity * sizeof(KEY) + slot * sizeof(hash_t));
			InsertKey(key, hash);
		}
	}

	template <bool INSERT, class T, class KEY = uint64_t>
	idx_t ProcessTyped(Vector &keys, Vector &hashes, SelectionVector &found) {
		auto values = keys.Values<T>();
		auto hash_values = hashes.Values<hash_t>();
		idx_t found_count = 0;
		for (auto value : values) {
			if (!value.IsValid()) {
				if (INSERT) {
					has_null = true;
				}
				continue;
			}
			auto key = static_cast<KEY>(value.GetValue());
			auto hash = hash_values[value.GetIndex()].GetValue();
			if (INSERT) {
				InsertKey(key, hash);
			} else if (Occupied<KEY>(FindSlot(key, hash))) {
				found.set_index(found_count++, value.GetIndex());
			}
		}
		return found_count;
	}

	template <bool INSERT>
	idx_t Process(Vector &keys, SelectionVector &found) {
		Vector hashes(LogicalType::HASH);
		VectorOperations::Hash(keys, hashes);
		switch (keys.GetType().InternalType()) {
		case PhysicalType::INT8:
			return ProcessTyped<INSERT, int8_t>(keys, hashes, found);
		case PhysicalType::INT16:
			return ProcessTyped<INSERT, int16_t>(keys, hashes, found);
		case PhysicalType::INT32:
			return ProcessTyped<INSERT, int32_t>(keys, hashes, found);
		case PhysicalType::INT64:
			return ProcessTyped<INSERT, int64_t>(keys, hashes, found);
		case PhysicalType::UINT8:
			return ProcessTyped<INSERT, uint8_t>(keys, hashes, found);
		case PhysicalType::UINT16:
			return ProcessTyped<INSERT, uint16_t>(keys, hashes, found);
		case PhysicalType::UINT32:
			return ProcessTyped<INSERT, uint32_t>(keys, hashes, found);
		case PhysicalType::UINT64:
			return ProcessTyped<INSERT, uint64_t>(keys, hashes, found);
		case PhysicalType::VARCHAR:
			return ProcessTyped<INSERT, string_t, string_t>(keys, hashes, found);
		default:
			throw InternalException("Unsupported direct join key type");
		}
	}

private:
	static constexpr idx_t INITIAL_CAPACITY = 16384;
	Allocator &allocator;
	bool strings;
	StringHeap string_heap;
	idx_t capacity;
	idx_t entry_count = 0;
	bool has_null = false;
	AllocatedData entries;
};

} // namespace duckdb
