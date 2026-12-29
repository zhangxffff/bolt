/*
 * Copyright (c) ByteDance Ltd. and/or its affiliates
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

#pragma once

#include <array>
#include <cstdint>
#include <memory>
#include <optional>
#include <span>
#include <string>
#include <string_view>
#include <vector>

#include "bolt/buffer/Buffer.h"
#include "bolt/common/base/SpillConfig.h"
#include "bolt/common/base/SpillStats.h"
#include "bolt/common/memory/Memory.h"
#include "bolt/common/memory/MemoryAllocator.h"
#include "bolt/core/PlanNode.h"
#include "bolt/core/QueryConfig.h"
#include "bolt/exec/radixsort/RadixSortKey.h"
#include "bolt/exec/radixsort/RadixSortKeyCodec.h"
#include "bolt/exec/radixsort/RadixSortRunStorage.h"
#include "bolt/type/StringView.h"
#include "bolt/vector/ComplexVector.h"
#include "bolt/vector/DecodedVector.h"

namespace bytedance::bolt::exec {

class TopNRowNumber;

/// Zero-RowContainer TopNRowNumber implementation backed by:
/// - Direct single-column BIGINT/INTEGER/VARCHAR fast paths for PK and SK.
/// - RadixSortKeyCodec for composite/variable PKs and SKs.
/// - Payload columns stored as DenseRow values.
/// - Pooled open-addressing hash table with scatter DenseRow::serialize,
///   in-place payload slot reuse with adaptive slack-on-overflow for
///   limit == 1, and safe arena compaction.
/// - Single-file sorted-run compressed spill with streaming K-way merge.
class RadixDenseTopNRowNumber {
 public:
  static bool canUse(
      const std::shared_ptr<const core::TopNRowNumberNode>& node,
      const core::QueryConfig& queryConfig);

  RadixDenseTopNRowNumber(
      TopNRowNumber* owner,
      const std::shared_ptr<const core::TopNRowNumberNode>& node);

  ~RadixDenseTopNRowNumber();

  bool needsInput() const;
  void addInput(RowVectorPtr input);
  RowVectorPtr getOutput();
  void noMoreInput();
  bool isFinished() const;
  void close();
  void reclaim(uint64_t targetBytes, memory::MemoryReclaimer::Stats& stats);

 private:
  enum class KeyMode : uint8_t {
    kNone,
    kBigInt,
    kInteger,
    kString,
  };

  static constexpr uint64_t kNullPkHash = 0x9e3779b97f4a7c15ULL;
  static constexpr uint32_t kPendingChunk =
      std::numeric_limits<uint32_t>::max();
  static constexpr uint32_t kEmptyPayloadChunk =
      std::numeric_limits<uint32_t>::max() - 1;
  static constexpr uint32_t kUninitializedChunk =
      std::numeric_limits<uint32_t>::max() - 2;
  static constexpr uint32_t kEmptyBucket = 0;
  static constexpr uint32_t kInvalidSlot = std::numeric_limits<uint32_t>::max();
  static constexpr uint32_t kSkNullBit = 1u << 31;
  static constexpr uint32_t kPayloadCapMask = (1u << 31) - 1;
  static constexpr uint32_t kMinArenaChunkBytes = 64u << 10; // 64 KiB
  static constexpr uint32_t kDefaultArenaChunkBytes = 1u << 20; // 1 MiB
  static constexpr uint64_t kDefaultSpillBlockBytes = 1u << 20; // 1 MiB
  static constexpr uint64_t kCompactMinBytes = 4u << 20; // 4 MiB
  static constexpr size_t kMaxMergeFanIn = 32;

  struct Bucket {
    uint32_t hashTag{kEmptyBucket};
    uint32_t groupId{0};
  };

  struct EntryRef {
    // When pending (payloadChunk == kPendingChunk): batch row index.
    // When materialized and skMode_ == kNone or kString: permSkRecords_ slot.
    // When materialized and useIntSk(): bit-cast int64_t value.
    uint64_t skSlotOrVal{kInvalidSlot};
    uint32_t payloadChunk{kUninitializedChunk};
    uint32_t payloadOffset{0};
    uint32_t payloadLen{0};
    uint32_t payloadCapAndFlags{0}; // bit 31 = kSkNullBit, low 31 bits = cap

    uint32_t skSlot() const {
      return static_cast<uint32_t>(skSlotOrVal);
    }

    int64_t intSkVal() const {
      return static_cast<int64_t>(skSlotOrVal);
    }

    uint32_t payloadCap() const {
      return payloadCapAndFlags & kPayloadCapMask;
    }

    void setPayloadCap(uint32_t cap) {
      payloadCapAndFlags =
          (payloadCapAndFlags & kSkNullBit) | (cap & kPayloadCapMask);
    }

    bool skIsNull() const {
      return (payloadCapAndFlags & kSkNullBit) != 0;
    }

    void setSkIsNull(bool isNull) {
      if (isNull) {
        payloadCapAndFlags |= kSkNullBit;
      } else {
        payloadCapAndFlags &= ~kSkNullBit;
      }
    }

    bool isEmpty() const {
      return payloadChunk == kUninitializedChunk;
    }

    bool isPending() const {
      return payloadChunk == kPendingChunk;
    }
  };
  static_assert(sizeof(EntryRef) == 24);

  struct ReusableSlot {
    uint32_t chunk{kEmptyPayloadChunk};
    uint32_t offset{0};
    uint32_t len{0};
    uint32_t cap{0};
  };

  using GroupHeap = std::vector<EntryRef, memory::StlAllocator<EntryRef>>;

  struct SpillFileMeta {
    std::string path;
    uint64_t rowCount{0};
    common::CompressionKind compressionKind{common::CompressionKind_NONE};
  };

  class ByteArena {
   public:
    explicit ByteArena(memory::MemoryPool* pool);

    struct Slice {
      uint32_t chunk{0};
      uint32_t offset{0};
      char* ptr{nullptr};
    };

    Slice allocate(uint32_t bytes);
    uint64_t freeSlice(uint32_t chunk, uint32_t bytes);

    char* at(uint32_t chunk, uint32_t offset) const {
      return chunks_[chunk]->asMutable<char>() + offset;
    }

    const char* constAt(uint32_t chunk, uint32_t offset) const {
      return chunks_[chunk]->as<char>() + offset;
    }

    uint64_t totalBytes() const {
      return totalBytes_;
    }

    void clear();
    void swap(ByteArena& other) noexcept;

    uint32_t chunkCount() const {
      return static_cast<uint32_t>(chunks_.size());
    }

    uint32_t currentChunkRemaining() const {
      return currentChunkRemaining_;
    }

    char* currentChunkPtr() const {
      return currentChunkPtr_;
    }

    uint32_t currentChunkOffset() const {
      return currentChunkOffset_;
    }

    void advanceCurrentChunk(uint32_t bytes) {
      currentChunkPtr_ += bytes;
      currentChunkOffset_ += bytes;
      currentChunkRemaining_ -= bytes;
    }

   private:
    memory::MemoryPool* pool_;
    std::vector<BufferPtr> chunks_;
    std::vector<uint32_t> chunkLiveBytes_;
    std::vector<uint32_t> chunkDeadBytes_;
    char* currentChunkPtr_{nullptr};
    uint32_t currentChunkOffset_{0};
    uint32_t currentChunkRemaining_{0};
    uint64_t totalBytes_{0};
  };

  class FixedRecordPool {
   public:
    FixedRecordPool(memory::MemoryPool* pool, uint32_t width);

    uint32_t allocate();
    void release(uint32_t slot);

    char* at(uint32_t slot) const {
      return blocks_[slot / slotsPerBlock_]->asMutable<char>() +
          static_cast<uint64_t>(slot % slotsPerBlock_) * width_;
    }

    const char* constAt(uint32_t slot) const {
      return blocks_[slot / slotsPerBlock_]->as<char>() +
          static_cast<uint64_t>(slot % slotsPerBlock_) * width_;
    }

    uint32_t width() const {
      return width_;
    }

    uint64_t capacityBytes() const {
      return static_cast<uint64_t>(blocks_.size()) * slotsPerBlock_ * width_;
    }

    void clear();

   private:
    memory::MemoryPool* pool_;
    uint32_t width_;
    uint32_t slotsPerBlock_;
    uint32_t nextSlot_{0};
    std::vector<BufferPtr> blocks_;
    std::vector<uint32_t, memory::StlAllocator<uint32_t>> freeList_;
  };

  struct SpillCodecState;
  class SpillRunWriter;
  struct SpillRunReader;
  struct SpilledOutputReader;

  struct PendingEntry {
    uint32_t groupId;
    uint32_t entryIdx;
    vector_size_t batchRow;
    ReusableSlot oldSlot;
  };

  bool spillEnabled() const;
  bool hasValue() const {
    return !valueChannels_.empty();
  }
  bool useIntPk() const {
    return pkMode_ == KeyMode::kBigInt || pkMode_ == KeyMode::kInteger;
  }
  bool useStrPk() const {
    return pkMode_ == KeyMode::kString;
  }
  bool useRadixPk() const {
    return pkMode_ == KeyMode::kNone;
  }
  bool useIntSk() const {
    return skMode_ == KeyMode::kBigInt || skMode_ == KeyMode::kInteger;
  }
  bool useStrSk() const {
    return skMode_ == KeyMode::kString;
  }
  bool useRadixSk() const {
    return skMode_ == KeyMode::kNone;
  }

  uint32_t spillPkInlineLen() const;
  bool spillPkVar() const;
  uint32_t spillSkInlineLen() const;
  bool spillSkVar() const;

  static uint64_t hashIntPk(int64_t val, bool isNull);
  static uint64_t hashStrPk(StringView sv, bool isNull);
  uint64_t hashPkRecord(const char* record) const;
  bool pkEqual(const char* left, const char* right) const;
  int32_t compareIntPk(int64_t lVal, bool lNull, int64_t rVal, bool rNull)
      const;
  int32_t compareStrPk(StringView lVal, bool lNull, StringView rVal, bool rNull)
      const;
  int32_t compareRadixPk(const char* left, const char* right) const;
  int32_t compareGroupPk(uint32_t lhsGroup, uint32_t rhsGroup) const;
  int32_t comparePrimarySk(const char* left, const char* right) const;
  int32_t
  comparePrimaryIntSk(int64_t lVal, bool lNull, int64_t rVal, bool rNull) const;
  int32_t comparePrimaryStrSk(
      StringView lVal,
      bool lNull,
      StringView rVal,
      bool rNull) const;

  static StringView copyStringToArena(StringView sv, ByteArena& arena);
  StringView loadStoredStrSk(const EntryRef& ref) const;
  void storeStrSk(EntryRef& ref, StringView sv, bool isNull);

  int32_t compareMaterializedEntries(const EntryRef& lhs, const EntryRef& rhs);
  int32_t compareHeapEntries(const EntryRef& lhs, const EntryRef& rhs);
  int32_t compareBatchVsEntry(vector_size_t batchRow, const EntryRef& rhs);

  void readBatchIntSk(vector_size_t row, int64_t& val, bool& isNull) const;
  void readBatchStrSk(vector_size_t row, StringView& val, bool& isNull) const;

  void ensureBucketCapacity(uint32_t minGroups);
  void rehash(uint32_t newCapacity);
  uint32_t
  findOrCreateGroup(uint64_t pkHash, const char* pkRecord, bool& inserted);
  uint32_t findOrCreateIntGroup(int64_t pkVal, bool isNull, bool& inserted);
  uint32_t findOrCreateStrGroup(StringView pkVal, bool isNull, bool& inserted);

  const char* entrySkPtr(const EntryRef& ref) const;
  void accountDeadEntry(const EntryRef& ref);
  void accountDeadSk(const EntryRef& ref);
  void releaseEntrySk(const EntryRef& ref);

  void copyPkRecord(const char* src, char* dst);
  void copySkRecord(const char* src, char* dst);

  void processBatchEntry(uint32_t groupId, vector_size_t batchRow);
  void materializePending(const RowVectorPtr& input);
  void maybeCompactArenas();
  void compactPayloadArena();
  void compactSkArena();

  uint64_t estimateRehashBytes(uint32_t minGroups) const;
  uint64_t estimateVecGrowthBytes(uint32_t minGroups) const;
  void ensureInputFits(const RowVectorPtr& input);
  void updateEstimatedOutputRowSize();
  bool abandonPartialEarly() const;

  void spillCurrentState();
  void spillRemainingOutput();
  SpillCodecState& ensureSpillCodecState();
  int32_t compareReaderPk(const SpillRunReader& lhs, const SpillRunReader& rhs)
      const;
  int32_t compareReaderSk(const SpillRunReader& lhs, const SpillRunReader& rhs)
      const;
  bool readerEqualsCurPk(
      const SpillRunReader& reader,
      bool curPkIsNull,
      int64_t curIntPk,
      const std::string& curStrPk,
      const std::array<char, 32>& curRadixPkInline,
      const std::string& curRadixPkSuffix) const;
  void setCurPkFromReader(
      const SpillRunReader& reader,
      bool& curPkIsNull,
      int64_t& curIntPk,
      std::string& curStrPk,
      std::array<char, 32>& curRadixPkInline,
      std::string& curRadixPkSuffix) const;
  void preMergeRuns();
  void initSpillMerge();
  bool hasSpilledOutput() const;
  RowVectorPtr getOutputFromSpilledOutput();
  RowVectorPtr getOutputFromSpilledRuns();
  void flushSpillStats();
  void flushSpillReadStats();
  void clearInMemoryState(bool releasePool);
  void cleanupAllSpillFiles() noexcept;

  RowVectorPtr getOutputFromMemory();
  void writeIntColumnOutput(
      VectorPtr& outChild,
      KeyMode mode,
      const std::vector<int64_t>& vals,
      const std::vector<uint8_t>& nulls,
      vector_size_t count);
  void writeStringColumnOutput(
      VectorPtr& outChild,
      const std::vector<StringView>& vals,
      const std::vector<uint8_t>& nulls,
      vector_size_t count);
  void decodeKeyBatch(
      const radixsort::RadixSortKeyCodec& codec,
      const radixsort::RadixSortKeyLayout& layout,
      const std::vector<column_index_t>& outputChannels,
      const std::vector<uint8_t>& decodedMask,
      const std::vector<uint8_t>& mayHaveNulls,
      std::span<const char* const> keyPtrs,
      RowVector& output,
      BufferPtr& viewsBuf,
      BufferPtr& inlineBuf,
      BufferPtr& cursorBuf);

  TopNRowNumber* const owner_;
  memory::MemoryPool* const pool_;
  const int32_t limit_;
  const bool generateRowNumber_;
  const vector_size_t abandonPartialMinRows_;
  const int32_t abandonPartialMinPct_;
  const std::optional<common::SpillConfig> spillConfig_;

  KeyMode pkMode_{KeyMode::kNone};
  KeyMode skMode_{KeyMode::kNone};

  std::vector<column_index_t> pkChannels_;
  std::vector<column_index_t> skChannels_;
  std::vector<column_index_t> valueChannels_;

  RowTypePtr pkRowType_;
  RowTypePtr skRowType_;
  RowTypePtr valueRowType_;
  std::vector<column_index_t> pkOutputChannels_;
  std::vector<column_index_t> skOutputChannels_;
  std::vector<column_index_t> valueOutputChannels_;
  std::vector<uint8_t> pkDecodedMask_;
  std::vector<uint8_t> skDecodedMask_;
  std::vector<uint8_t> pkMayHaveNulls_;
  std::vector<uint8_t> skMayHaveNulls_;

  std::unique_ptr<radixsort::RadixSortKeyCodec> pkCodec_;
  std::unique_ptr<radixsort::RadixSortKeyCodec> skCodec_;
  radixsort::RadixSortKeyLayout pkLayout_;
  radixsort::RadixSortKeyLayout skLayout_;
  bool skHasFloat_{false};
  bool primarySkNullsFirst_{true};
  bool primarySkAscending_{true};
  uint32_t pkFirstSuffixColumn_{0};
  uint32_t skFirstSuffixColumn_{0};

  // Per-batch encoding scratch (cleared after Phase 2).
  std::unique_ptr<radixsort::RadixSortRunStorage> batchPkStorage_;
  std::unique_ptr<radixsort::RadixSortRunStorage> batchSkStorage_;
  BufferPtr pkSizeScratch_;
  BufferPtr skSizeScratch_;
  BufferPtr pendingIndicesBuf_;
  std::vector<const char*> batchPkPtrs_;
  std::vector<const char*> batchSkPtrs_;
  std::optional<DecodedVector> decodedPk_;
  std::optional<DecodedVector> decodedSk_;
  const int64_t* batchIntSk64_{nullptr};
  const int32_t* batchIntSk32_{nullptr};
  const StringView* batchStrSk_{nullptr};

  std::vector<PendingEntry> pendingEntries_;
  std::vector<uint32_t> dirtyGroups_;
  std::vector<uint32_t>
      groupDirtyIdx_; // 0 = clean, k + 1 = index in dirtyGroups_
  std::vector<ReusableSlot> pendingOldSlots_;

  // Hash table & permanent group storage (all allocated from pool_).
  std::vector<Bucket, memory::StlAllocator<Bucket>> bucketsVec_;
  Bucket* buckets_{nullptr};
  uint32_t bucketCapacity_{0};
  uint32_t bucketMask_{0};
  uint32_t numGroups_{0};
  uint32_t nullGroupId_{kInvalidSlot};
  uint64_t totalLiveRows_{0};
  uint64_t totalLivePayloadBytes_{0};
  uint64_t deadPayloadBytes_{0};
  uint64_t deadSkBytes_{0};

  FixedRecordPool permPkRecords_;
  ByteArena permPkArena_;
  std::vector<uint64_t, memory::StlAllocator<uint64_t>> permPkHashes_;
  std::vector<int64_t, memory::StlAllocator<int64_t>> permIntPk_;
  std::vector<StringView, memory::StlAllocator<StringView>> permStrPk_;

  FixedRecordPool permSkRecords_;
  ByteArena permSkArena_;
  ByteArena payloadArena_;

  std::vector<EntryRef, memory::StlAllocator<EntryRef>> singleEntries_;
  std::vector<GroupHeap, memory::StlAllocator<GroupHeap>> groupHeaps_;

  // Spill state.
  bool hasSpilled_{false};
  int32_t nextFileSeq_{0};
  std::unique_ptr<SpillCodecState> spillCodecState_;
  std::vector<char> sharedCompBuf_;
  std::vector<SpillFileMeta> spilledRuns_;
  std::vector<std::unique_ptr<SpillRunReader>> mergeReaders_;
  std::vector<uint32_t> mergeHeap_;
  bool mergeHasCurPk_{false};
  bool mergeCurPkIsNull_{false};
  int64_t mergeCurIntPk_{0};
  std::string mergeCurStrPk_;
  std::array<char, 32> mergeCurRadixPkInline_{};
  std::string mergeCurRadixPkSuffix_;
  int32_t mergeCurRank_{0};
  common::SpillStats pendingSpillStats_;
  common::SpillReadStats pendingSpillReadStats_;
  std::vector<SpillFileMeta> spilledOutputFiles_;
  std::unique_ptr<SpilledOutputReader> outputReader_;

  // Pass-through / output state.
  bool abandonedPartial_{false};
  bool noMoreInput_{false};
  bool finished_{false};
  RowVectorPtr input_;
  std::optional<int64_t> estimatedOutputRowSize_;
  vector_size_t outputBatchSize_{0};
  uint32_t emitGroupIdx_{0};
  uint32_t emitEntryIdx_{0};

  // Reusable output decode scratch.
  BufferPtr pkViewsBuf_;
  BufferPtr pkInlineBuf_;
  BufferPtr pkCursorBuf_;
  BufferPtr skViewsBuf_;
  BufferPtr skInlineBuf_;
  BufferPtr skCursorBuf_;
  std::vector<const char*> emitPkPtrs_;
  std::vector<const char*> emitSkPtrs_;
  std::vector<int64_t> emitIntPkVals_;
  std::vector<uint8_t> emitIntPkNulls_;
  std::vector<StringView> emitStrPkVals_;
  std::vector<uint8_t> emitStrPkNulls_;
  std::vector<int64_t> emitIntSkVals_;
  std::vector<uint8_t> emitIntSkNulls_;
  std::vector<StringView> emitStrSkVals_;
  std::vector<uint8_t> emitStrSkNulls_;
  std::vector<std::string_view> emitValueViews_;
};

} // namespace bytedance::bolt::exec
