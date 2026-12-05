//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/execution/join_dedup_profile.hpp
//
//===----------------------------------------------------------------------===//

#pragma once

#include "duckdb/common/chrono.hpp"
#include "duckdb/common/string_util.hpp"

#include <array>
#include <cstdio>
#include <cstdlib>

namespace duckdb {

//! Opt-in, thread-local phase counters for the join deduplication experiment.
class JoinDedupProfile {
public:
	static constexpr idx_t SINK_TOTAL = 0;
	static constexpr idx_t BUILD_KEYS = 1;
	static constexpr idx_t BUILD_HASH = 2;
	static constexpr idx_t BUILD_DEDUP = 3;
	static constexpr idx_t BUILD_APPEND = 4;
	static constexpr idx_t BUILD_INSERT = 5;
	static constexpr idx_t COMBINE_TOTAL = 6;
	static constexpr idx_t MERGE_SET = 7;
	static constexpr idx_t INDEX_BUILD = 8;
	static constexpr idx_t PROBE_TOTAL = 9;
	static constexpr idx_t PROBE_KEYS = 10;
	static constexpr idx_t PROBE_LOOKUP = 11;
	static constexpr idx_t PROBE_OUTPUT = 12;
	static constexpr idx_t FINALIZE_SETUP = 13;
	static constexpr idx_t DICTIONARY_PROBE = 14;
	static constexpr idx_t CONSTANT_PROBE = 15;
	static constexpr idx_t BUILD_COMPARE_PREP = 16;
	static constexpr idx_t BUILD_COMPARE = 17;
	static constexpr idx_t PROBE_COMPARE_PREP = 18;
	static constexpr idx_t PROBE_COMPARE = 19;
	static constexpr idx_t PROBE_HASH = 20;
	static constexpr idx_t GLOBAL_INIT = 21;
	static constexpr idx_t SINK_INIT = 22;
	static constexpr idx_t PROBE_INIT = 23;
	static constexpr idx_t STAGE_COUNT = 24;

	JoinDedupProfile(const char *backend, const char *owner) : enabled(Enabled()), backend(backend), owner(owner) {
	}
	~JoinDedupProfile() {
		if (!enabled) {
			return;
		}
		static const char *names[] = {"sink_total",         "build_keys",     "build_hash",         "build_dedup",
		                              "build_append",       "build_insert",   "combine_total",      "merge_set",
		                              "index_build",        "probe_total",    "probe_keys",         "probe_lookup",
		                              "probe_output",       "finalize_setup", "dictionary_probe",   "constant_probe",
		                              "build_compare_prep", "build_compare",  "probe_compare_prep", "probe_compare",
		                              "probe_hash",         "global_init",    "sink_init",          "probe_init"};
		string output =
		    StringUtil::Format("JOIN_DEDUP_PROFILE\t{\"backend\":\"%s\",\"owner\":\"%s\",\"stages\":{", backend, owner);
		bool first = true;
		for (idx_t i = 0; i < STAGE_COUNT; i++) {
			const auto &stage = stages[i];
			if (!stage.calls) {
				continue;
			}
			output += StringUtil::Format("%s\"%s\":{\"ns\":%llu,\"rows\":%llu,\"calls\":%llu}", first ? "" : ",",
			                             names[i], stage.nanos, stage.rows, stage.calls);
			first = false;
		}
		if (first) {
			return;
		}
		output += "}}\n";
		fprintf(stderr, "%s", output.c_str());
	}

	static bool Enabled() {
		const auto value = std::getenv("DUCKDB_JOIN_DEDUP_PROFILE");
		return value && string(value) == "1";
	}
	static bool UsePrefilter() {
		const auto value = std::getenv("DUCKDB_JOIN_DEDUP_BACKEND");
		return value && string(value) == "prefilter";
	}
	static bool UseDirectKeySet() {
		const auto value = std::getenv("DUCKDB_JOIN_DEDUP_BACKEND");
		return value && string(value) == "directset";
	}
	bool IsEnabled() const {
		return enabled;
	}
	void Add(idx_t stage, idx_t nanos, idx_t rows) {
		if (!enabled) {
			return;
		}
		stages[stage].nanos += nanos;
		stages[stage].rows += rows;
		stages[stage].calls++;
	}

private:
	struct StageData {
		idx_t nanos = 0;
		idx_t rows = 0;
		idx_t calls = 0;
	};
	bool enabled;
	const char *backend;
	const char *owner;
	std::array<StageData, STAGE_COUNT> stages;
};

inline JoinDedupProfile &JoinDedupTableProfile() {
	thread_local JoinDedupProfile profile {"prefilter", "table"};
	return profile;
}

inline JoinDedupProfile &JoinDedupKeySetProfile() {
	thread_local JoinDedupProfile profile {"keyset", "aggregate"};
	return profile;
}

inline JoinDedupProfile &JoinDedupSetupProfile(bool keyset) {
	thread_local JoinDedupProfile prefilter_profile {"prefilter", "setup"};
	thread_local JoinDedupProfile keyset_profile {"keyset", "setup"};
	return keyset ? keyset_profile : prefilter_profile;
}

class JoinDedupTimer {
public:
	JoinDedupTimer(JoinDedupProfile &profile, idx_t stage, idx_t rows) : JoinDedupTimer(&profile, stage, rows) {
	}
	JoinDedupTimer(optional_ptr<JoinDedupProfile> profile, idx_t stage, idx_t rows)
	    : profile(profile && profile->IsEnabled() ? profile : nullptr), stage(stage), rows(rows),
	      start(this->profile ? steady_clock::now() : steady_clock::time_point()) {
	}
	~JoinDedupTimer() {
		Finish();
	}
	void Finish() {
		if (!profile) {
			return;
		}
		profile->Add(stage, NumericCast<idx_t>(duration_cast<nanoseconds>(steady_clock::now() - start).count()), rows);
		profile = nullptr;
	}

private:
	optional_ptr<JoinDedupProfile> profile;
	idx_t stage;
	idx_t rows;
	steady_clock::time_point start;
};

} // namespace duckdb
