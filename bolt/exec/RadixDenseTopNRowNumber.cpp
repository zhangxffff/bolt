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

#include "bolt/exec/RadixDenseTopNRowNumber.h"

#include <folly/hash/Hash.h>
#include <xxhash.h>
#include <zstd.h>

#include <algorithm>
#include <cstring>
#include <limits>
#include <type_traits>
#include <unordered_set>

#include "bolt/common/base/BitUtil.h"
#include "bolt/common/base/SparkCompatibility.h"
#include "bolt/common/file/File.h"
#include "bolt/common/file/FileSystems.h"
#include "bolt/common/time/Timer.h"
#include "bolt/exec/OperatorUtils.h"
#include "bolt/exec/Spill.h"
#include "bolt/exec/SpillFile.h"
#include "bolt/exec/TopNRowNumber.h"
#include "bolt/exec/radixsort/RadixSortUtils.h"
#include "bolt/row/dense/DenseRow.h"
#include "bolt/vector/BaseVector.h"
#include "bolt/vector/FlatVector.h"
#include "bolt/vector/SimpleVector.h"

namespace bytedance::bolt::exec {
namespace {

bool containsFloatingPoint(const Type& type) {
  switch (type.kind()) {
    case TypeKind::REAL:
    case TypeKind::DOUBLE:
      return true;
    case TypeKind::ARRAY:
      return containsFloatingPoint(*type.childAt(0));
    case TypeKind::MAP:
      return containsFloatingPoint(*type.childAt(0)) ||
          containsFloatingPoint(*type.childAt(1));
    case TypeKind::ROW:
      for (uint32_t i = 0; i < type.size(); ++i) {
        if (containsFloatingPoint(*type.childAt(i))) {
          return true;
        }
      }
      return false;
    default:
      return false;
  }
}

bool supportsDenseRowType(const Type& type) {
  switch (type.kind()) {
    case TypeKind::BOOLEAN:
    case TypeKind::TINYINT:
    case TypeKind::SMALLINT:
    case TypeKind::INTEGER:
    case TypeKind::BIGINT:
    case TypeKind::HUGEINT:
    case TypeKind::REAL:
    case TypeKind::DOUBLE:
    case TypeKind::VARCHAR:
    case TypeKind::VARBINARY:
    case TypeKind::UNKNOWN:
      return true;
    case TypeKind::TIMESTAMP:
      return ::bytedance::bolt::kSparkCompatible;
    case TypeKind::ARRAY:
      return supportsDenseRowType(*type.childAt(0));
    case TypeKind::MAP:
      return supportsDenseRowType(*type.childAt(0)) &&
          supportsDenseRowType(*type.childAt(1));
    case TypeKind::ROW:
      for (uint32_t i = 0; i < type.size(); ++i) {
        if (!supportsDenseRowType(*type.childAt(i))) {
          return false;
        }
      }
      return true;
    default:
      return false;
  }
}

radixsort::RadixSortKeyLayout selectKeyLayout(
    const radixsort::RadixSortKeyCodec& codec) {
  auto layout =
      radixsort::RadixSortKeyLayout::select(codec.maximumEncodedSize(), false);
  if (layout.isVariable()) {
    layout = radixsort::RadixSortKeyLayout::select(
        codec.maximumEncodedSize(),
        false,
        codec.heapKeyOffsetForVariableLayout(layout.inlineCapacity()));
  }
  return layout;
}

uint32_t inlineKeyBytes(const radixsort::RadixSortKeyLayout& layout) {
  return layout.isVariable() ? layout.inlineCapacity() : layout.width();
}

int32_t compareFixedKeyByKind(
    radixsort::RadixSortKeyLayoutKind kind,
    const char* left,
    const char* right) {
  switch (kind) {
    case radixsort::RadixSortKeyLayoutKind::kKeyOnlyFixed8:
      return radixsort::RadixSortKeyOps<
          radixsort::RadixSortKeyLayoutKind::kKeyOnlyFixed8>::
          compare(left, right, 0);
    case radixsort::RadixSortKeyLayoutKind::kKeyOnlyFixed16:
      return radixsort::RadixSortKeyOps<
          radixsort::RadixSortKeyLayoutKind::kKeyOnlyFixed16>::
          compare(left, right, 0);
    case radixsort::RadixSortKeyLayoutKind::kKeyOnlyFixed24:
      return radixsort::RadixSortKeyOps<
          radixsort::RadixSortKeyLayoutKind::kKeyOnlyFixed24>::
          compare(left, right, 0);
    case radixsort::RadixSortKeyLayoutKind::kKeyOnlyFixed32:
      return radixsort::RadixSortKeyOps<
          radixsort::RadixSortKeyLayoutKind::kKeyOnlyFixed32>::
          compare(left, right, 0);
    default:
      BOLT_UNREACHABLE();
  }
}

void removeSpillFileNoThrow(const std::string& path) noexcept {
  if (path.empty()) {
    return;
  }
  try {
    auto fs = filesystems::getFileSystem(path, nullptr);
    if (fs->exists(path)) {
      fs->remove(path);
    }
  } catch (const std::exception& e) {
    LOG(WARNING) << "Failed to remove RadixDenseTopNRowNumber spill file '"
                 << path << "': " << e.what();
  } catch (...) {
    LOG(WARNING) << "Failed to remove RadixDenseTopNRowNumber spill file '"
                 << path << "'";
  }
}

struct SpillBlockHeader {
  uint32_t storedSize{0};
  uint32_t rawSize{0};
  uint32_t recordCount{0};
  uint32_t flags{0}; // bit 0: compressed
};
static_assert(sizeof(SpillBlockHeader) == 16);
constexpr uint32_t kSpillFlagCompressed = 1u;

template <typename T>
void ensureBufferSize(BufferPtr& buf, size_t count, memory::MemoryPool* pool) {
  const uint64_t bytes = count * sizeof(T);
  if (buf == nullptr || buf->pool() != pool || !buf->isMutable() ||
      buf->capacity() < bytes) {
    buf = AlignedBuffer::allocate<T>(std::max<size_t>(1, count), pool);
  }
  buf->setSize(bytes);
}

inline void
reserveRawBufGeometric(std::vector<char>& buf, size_t needed, size_t blockCap) {
  if (FOLLY_UNLIKELY(needed > buf.capacity())) {
    const size_t minInit = 64u << 10;
    size_t nextCap = buf.capacity() == 0
        ? std::min<size_t>(blockCap, std::max<size_t>(minInit, needed))
        : buf.capacity() * 2;
    if (nextCap < needed) {
      nextCap = needed;
    } else if (nextCap > blockCap && needed <= blockCap) {
      nextCap = blockCap;
    }
    buf.reserve(nextCap);
  }
}

inline void writeBytesAdvance(char*& dst, const void* data, size_t len) {
  if (len == 0) {
    return;
  }
  std::memcpy(dst, data, len);
  dst += len;
}

template <typename T>
inline void writeValueAdvance(char*& dst, T val) {
  std::memcpy(dst, &val, sizeof(T));
  dst += sizeof(T);
}

inline void packIntKey(int64_t val, bool isNull, char out[9]) {
  out[0] = isNull ? 1 : 0;
  std::memcpy(out + 1, &val, sizeof(int64_t));
}

inline void unpackIntKey(const char* in, int64_t& val, bool& isNull) {
  isNull = (in[0] != 0);
  std::memcpy(&val, in + 1, sizeof(int64_t));
}

inline uint32_t payloadAllocCap(uint32_t len, int32_t limit, uint32_t maxCap) {
  if (limit != 1 || len == 0) {
    return len <= maxCap ? len : 0;
  }
  if (len <= 128) {
    const uint32_t rounded = (len + 7u) & ~7u;
    return rounded <= maxCap ? rounded : len;
  }
  const uint64_t cap = (static_cast<uint64_t>(len) + (len >> 3) + 15u) & ~15ull;
  return cap <= maxCap ? static_cast<uint32_t>(cap) : (len <= maxCap ? len : 0);
}

template <typename T>
inline T readValue(const char*& cur, const char* end) {
  BOLT_CHECK_GE(static_cast<size_t>(end - cur), sizeof(T));
  T val;
  std::memcpy(&val, cur, sizeof(T));
  cur += sizeof(T);
  return val;
}

inline const char* readBytes(const char*& cur, const char* end, size_t len) {
  BOLT_CHECK_GE(static_cast<size_t>(end - cur), len);
  const char* ptr = cur;
  cur += len;
  return ptr;
}

} // namespace

// ============================================================================
// ByteArena
// ============================================================================

RadixDenseTopNRowNumber::ByteArena::ByteArena(memory::MemoryPool* pool)
    : pool_(pool) {}

RadixDenseTopNRowNumber::ByteArena::Slice
RadixDenseTopNRowNumber::ByteArena::allocate(uint32_t bytes) {
  if (bytes == 0) {
    return {0, 0, nullptr};
  }
  if (currentChunkRemaining_ < bytes) {
    const uint32_t shift =
        std::min<uint32_t>(static_cast<uint32_t>(chunks_.size()), 4u);
    const uint32_t defaultChunk = (kMinArenaChunkBytes << shift) -
        static_cast<uint32_t>(AlignedBuffer::kPaddedSize);
    const uint32_t requestBytes = std::max(defaultChunk, bytes);
    auto buf = AlignedBuffer::allocate<char>(requestBytes, pool_);
    const uint32_t usableCap = static_cast<uint32_t>(std::min<uint64_t>(
        buf->capacity(), std::numeric_limits<uint32_t>::max()));
    buf->setSize(usableCap);
    currentChunkPtr_ = buf->asMutable<char>();
    currentChunkOffset_ = 0;
    currentChunkRemaining_ = usableCap;
    chunks_.push_back(std::move(buf));
    chunkLiveBytes_.push_back(0);
    chunkDeadBytes_.push_back(0);
    totalBytes_ += usableCap;
  }
  const uint32_t chunkIdx = static_cast<uint32_t>(chunks_.size() - 1);
  chunkLiveBytes_[chunkIdx] += bytes;
  Slice slice{chunkIdx, currentChunkOffset_, currentChunkPtr_};
  advanceCurrentChunk(bytes);
  return slice;
}

uint64_t RadixDenseTopNRowNumber::ByteArena::freeSlice(
    uint32_t chunk,
    uint32_t bytes) {
  if (bytes == 0 || chunk >= chunks_.size() || chunks_[chunk] == nullptr) {
    return 0;
  }
  BOLT_DCHECK_GE(chunkLiveBytes_[chunk], bytes);
  chunkLiveBytes_[chunk] -= bytes;
  chunkDeadBytes_[chunk] += bytes;
  if (chunkLiveBytes_[chunk] == 0 && chunk + 1 < chunks_.size()) {
    const uint64_t reclaimedDead = chunkDeadBytes_[chunk];
    totalBytes_ -= chunks_[chunk]->size();
    chunks_[chunk].reset();
    chunkDeadBytes_[chunk] = 0;
    return reclaimedDead;
  }
  return 0;
}

void RadixDenseTopNRowNumber::ByteArena::clear() {
  chunks_.clear();
  chunkLiveBytes_.clear();
  chunkDeadBytes_.clear();
  currentChunkPtr_ = nullptr;
  currentChunkOffset_ = 0;
  currentChunkRemaining_ = 0;
  totalBytes_ = 0;
}

void RadixDenseTopNRowNumber::ByteArena::swap(ByteArena& other) noexcept {
  chunks_.swap(other.chunks_);
  chunkLiveBytes_.swap(other.chunkLiveBytes_);
  chunkDeadBytes_.swap(other.chunkDeadBytes_);
  std::swap(currentChunkPtr_, other.currentChunkPtr_);
  std::swap(currentChunkOffset_, other.currentChunkOffset_);
  std::swap(currentChunkRemaining_, other.currentChunkRemaining_);
  std::swap(totalBytes_, other.totalBytes_);
}

// ============================================================================
// FixedRecordPool
// ============================================================================

RadixDenseTopNRowNumber::FixedRecordPool::FixedRecordPool(
    memory::MemoryPool* pool,
    uint32_t width)
    : pool_(pool),
      width_(width),
      slotsPerBlock_(
          static_cast<uint32_t>(std::max<uint64_t>(
              1,
              ((64u << 10) -
               static_cast<uint64_t>(AlignedBuffer::kPaddedSize)) /
                  width))),
      freeList_(memory::StlAllocator<uint32_t>(pool)) {}

uint32_t RadixDenseTopNRowNumber::FixedRecordPool::allocate() {
  if (!freeList_.empty()) {
    const uint32_t slot = freeList_.back();
    freeList_.pop_back();
    return slot;
  }
  const uint32_t blockIdx = nextSlot_ / slotsPerBlock_;
  if (blockIdx >= blocks_.size()) {
    const uint64_t bytes = static_cast<uint64_t>(slotsPerBlock_) * width_;
    auto buf = AlignedBuffer::allocate<char>(bytes, pool_);
    buf->setSize(bytes);
    blocks_.push_back(std::move(buf));
  }
  return nextSlot_++;
}

void RadixDenseTopNRowNumber::FixedRecordPool::release(uint32_t slot) {
  freeList_.push_back(slot);
}

void RadixDenseTopNRowNumber::FixedRecordPool::clear() {
  blocks_.clear();
  decltype(freeList_)(memory::StlAllocator<uint32_t>(pool_)).swap(freeList_);
  nextSlot_ = 0;
}

// ============================================================================
// SpillCodecState
// ============================================================================

struct RadixDenseTopNRowNumber::SpillCodecState {
  ZSTD_CCtx* cctx{nullptr};
  ZSTD_DCtx* dctx{nullptr};

  ~SpillCodecState() {
    if (cctx != nullptr) {
      ZSTD_freeCCtx(cctx);
    }
    if (dctx != nullptr) {
      ZSTD_freeDCtx(dctx);
    }
  }

  int32_t compress(
      common::CompressionKind kind,
      const char* src,
      int32_t srcSize,
      char* dst,
      int32_t dstCap) {
    if (kind == common::CompressionKind_ZSTD) {
      if (cctx == nullptr) {
        cctx = ZSTD_createCCtx();
        BOLT_CHECK_NOT_NULL(cctx);
      }
      const size_t result = ZSTD_compressCCtx(
          cctx,
          dst,
          static_cast<size_t>(dstCap),
          src,
          static_cast<size_t>(srcSize),
          1);
      BOLT_CHECK(!ZSTD_isError(result), "{}", ZSTD_getErrorName(result));
      return static_cast<int32_t>(result);
    }
    return compressSpillBlock(kind, src, srcSize, dst, dstCap);
  }

  void decompress(
      common::CompressionKind kind,
      const char* src,
      int32_t srcSize,
      char* dst,
      int32_t dstSize) {
    if (kind == common::CompressionKind_ZSTD) {
      if (dctx == nullptr) {
        dctx = ZSTD_createDCtx();
        BOLT_CHECK_NOT_NULL(dctx);
      }
      const size_t result = ZSTD_decompressDCtx(
          dctx,
          dst,
          static_cast<size_t>(dstSize),
          src,
          static_cast<size_t>(srcSize));
      BOLT_CHECK(!ZSTD_isError(result), "{}", ZSTD_getErrorName(result));
      BOLT_CHECK_EQ(result, static_cast<size_t>(dstSize));
      return;
    }
    decompressSpillBlock(kind, src, srcSize, dst, dstSize);
  }
};

// ============================================================================
// SpillRunWriter & SpillRunReader
// ============================================================================

class RadixDenseTopNRowNumber::SpillRunWriter {
 public:
  SpillRunWriter(
      std::string path,
      const common::SpillConfig& spillConfig,
      common::SpillStats& stats,
      std::vector<char>& sharedCompBuf,
      SpillCodecState& codecState)
      : path_(std::move(path)),
        spillConfig_(spillConfig),
        stats_(stats),
        sharedCompBuf_(sharedCompBuf),
        codecState_(codecState) {}

  ~SpillRunWriter() {
    if (!finished_ && fileCreated_) {
      file_.reset();
      removeSpillFileNoThrow(path_);
    }
  }

  void appendRecord(
      const char* pkInline,
      uint32_t pkInlineLen,
      bool pkVar,
      uint32_t pkSuffixLen,
      const char* pkSuffix,
      const char* skInline,
      uint32_t skInlineLen,
      bool skVar,
      uint32_t skSuffixLen,
      const char* skSuffix,
      bool hasValue,
      uint32_t payloadLen,
      const char* payloadBytes) {
    const uint64_t recBytes = pkInlineLen +
        (pkVar ? sizeof(uint32_t) + pkSuffixLen : 0) + skInlineLen +
        (skVar ? sizeof(uint32_t) + skSuffixLen : 0) +
        (hasValue ? sizeof(uint32_t) + payloadLen : 0);
    if (recordCount_ > 0 &&
        (rawBuf_.size() - sizeof(SpillBlockHeader)) + recBytes >
            kDefaultSpillBlockBytes) {
      flushBlock();
    }
    const size_t oldSize =
        (recordCount_ == 0) ? sizeof(SpillBlockHeader) : rawBuf_.size();
    reserveRawBufGeometric(
        rawBuf_,
        oldSize + recBytes,
        kDefaultSpillBlockBytes + sizeof(SpillBlockHeader));
    rawBuf_.resize(oldSize + recBytes);
    char* dst = rawBuf_.data() + oldSize;
    writeBytesAdvance(dst, pkInline, pkInlineLen);
    if (pkVar) {
      writeValueAdvance(dst, pkSuffixLen);
      writeBytesAdvance(dst, pkSuffix, pkSuffixLen);
    }
    writeBytesAdvance(dst, skInline, skInlineLen);
    if (skVar) {
      writeValueAdvance(dst, skSuffixLen);
      writeBytesAdvance(dst, skSuffix, skSuffixLen);
    }
    if (hasValue) {
      writeValueAdvance(dst, payloadLen);
      writeBytesAdvance(dst, payloadBytes, payloadLen);
    }
    ++recordCount_;
    ++rowCount_;
  }

  void flushBlock() {
    if (recordCount_ == 0) {
      return;
    }
    const size_t rawSizeSz = rawBuf_.size() - sizeof(SpillBlockHeader);
    BOLT_CHECK_LE(
        rawSizeSz, static_cast<size_t>(std::numeric_limits<int32_t>::max()));
    const auto rawSize = static_cast<uint32_t>(rawSizeSz);
    const char* rawData = rawBuf_.data() + sizeof(SpillBlockHeader);
    stats_.spilledInputBytes += rawSize;

    char* framePtr = rawBuf_.data();
    uint32_t storedSize = rawSize;
    uint32_t flags = 0;

    if (spillConfig_.compressionKind != common::CompressionKind_NONE) {
      MicrosecondTimer flushTimer(&stats_.spillFlushTimeUs);
      const int32_t bound =
          spillCompressionBound(spillConfig_.compressionKind, rawSize);
      if (bound > 0) {
        const size_t compCap =
            sizeof(SpillBlockHeader) + static_cast<size_t>(bound);
        if (sharedCompBuf_.size() < compCap) {
          sharedCompBuf_.resize(compCap);
        }
        const int32_t compSize = codecState_.compress(
            spillConfig_.compressionKind,
            rawData,
            static_cast<int32_t>(rawSize),
            sharedCompBuf_.data() + sizeof(SpillBlockHeader),
            bound);
        if (compSize > 0 && static_cast<uint32_t>(compSize) < rawSize) {
          framePtr = sharedCompBuf_.data();
          storedSize = static_cast<uint32_t>(compSize);
          flags = kSpillFlagCompressed;
        }
      }
    }

    SpillBlockHeader header{storedSize, rawSize, recordCount_, flags};
    std::memcpy(framePtr, &header, sizeof(header));
    const uint64_t writtenBytes = sizeof(SpillBlockHeader) + storedSize;
    if (spillConfig_.updateAndCheckSpillLimitCb) {
      spillConfig_.updateAndCheckSpillLimitCb(writtenBytes);
    }

    {
      MicrosecondTimer writeTimer(&stats_.spillWriteTimeUs);
      ensureOpen();
      file_->append(std::string_view(framePtr, writtenBytes));
      ++stats_.spillWrites;
    }

    stats_.spilledBytes += writtenBytes;
    stats_.spilledRows += recordCount_;
    rawBuf_.resize(sizeof(SpillBlockHeader));
    recordCount_ = 0;
  }

  std::optional<SpillFileMeta> finish() {
    flushBlock();
    finished_ = true;
    std::vector<char>().swap(rawBuf_);
    if (!fileCreated_) {
      return std::nullopt;
    }
    file_->close();
    file_.reset();
    return SpillFileMeta{path_, rowCount_, spillConfig_.compressionKind};
  }

 private:
  void ensureOpen() {
    if (file_ != nullptr) {
      return;
    }
    auto fs = filesystems::getFileSystem(path_, nullptr);
    filesystems::FileOptions options;
    if (!spillConfig_.fileCreateConfig.empty()) {
      options.values.emplace(
          filesystems::FileOptions::kFileCreateConfig.str(),
          spillConfig_.fileCreateConfig);
    }
    options.shouldCreateParentDirectories = true;
    file_ = fs->openFileForWrite(path_, options);
    fileCreated_ = true;
    ++stats_.spilledFiles;
  }

  std::string path_;
  const common::SpillConfig& spillConfig_;
  common::SpillStats& stats_;
  std::vector<char>& sharedCompBuf_;
  SpillCodecState& codecState_;
  std::unique_ptr<WriteFile> file_;
  bool fileCreated_{false};
  bool finished_{false};
  std::vector<char> rawBuf_;
  uint32_t recordCount_{0};
  uint64_t rowCount_{0};
};

struct RadixDenseTopNRowNumber::SpillRunReader {
  SpillFileMeta meta;
  std::unique_ptr<ReadFile> file;
  uint64_t fileSize{0};
  uint64_t fileOffset{0};
  std::vector<char> rawBuf;
  const char* blockCur{nullptr};
  const char* blockEnd{nullptr};
  uint32_t blockRemaining{0};
  bool eof{false};

  bool pkIsNull{false};
  int64_t pkIntVal{0};
  StringView pkStr;
  const char* pkInline{nullptr};
  uint32_t pkSuffixLen{0};
  const char* pkSuffix{nullptr};
  alignas(8) char pkRec[32]{};

  bool skIsNull{false};
  int64_t skIntVal{0};
  StringView skStr;
  const char* skInline{nullptr};
  uint32_t skSuffixLen{0};
  const char* skSuffix{nullptr};
  alignas(8) char skRec[32]{};

  uint32_t payloadLen{0};
  const char* payloadPtr{nullptr};

  ~SpillRunReader() {
    file.reset();
    removeSpillFileNoThrow(meta.path);
  }

  bool advance(
      KeyMode pkMode,
      KeyMode skMode,
      uint32_t pkInlineLen,
      bool pkVar,
      const radixsort::RadixSortKeyLayout& pkLayout,
      uint32_t skInlineLen,
      bool skVar,
      const radixsort::RadixSortKeyLayout& skLayout,
      bool withValue,
      std::vector<char>& sharedCompBuf,
      SpillCodecState& codecState,
      common::SpillReadStats& readStats,
      std::vector<std::vector<char>>* heldBlocks) {
    if (eof) {
      return false;
    }
    if (blockRemaining == 0) {
      if (fileOffset >= fileSize) {
        eof = true;
        return false;
      }
      if (heldBlocks != nullptr && !rawBuf.empty()) {
        heldBlocks->push_back(std::move(rawBuf));
      }
      MicrosecondTimer readTimer(&readStats.spillReadTimeUs);
      SpillBlockHeader header;
      {
        MicrosecondTimer ioTimer(&readStats.spillReadIOTimeUs);
        file->pread(fileOffset, sizeof(header), &header);
      }
      fileOffset += sizeof(header);
      if (rawBuf.size() < header.rawSize) {
        rawBuf.resize(header.rawSize);
      }
      if (header.flags & kSpillFlagCompressed) {
        if (sharedCompBuf.size() < header.storedSize) {
          sharedCompBuf.resize(header.storedSize);
        }
        {
          MicrosecondTimer ioTimer(&readStats.spillReadIOTimeUs);
          file->pread(fileOffset, header.storedSize, sharedCompBuf.data());
        }
        {
          MicrosecondTimer decompTimer(&readStats.spillDecompressTimeUs);
          codecState.decompress(
              meta.compressionKind,
              sharedCompBuf.data(),
              static_cast<int32_t>(header.storedSize),
              rawBuf.data(),
              static_cast<int32_t>(header.rawSize));
        }
      } else {
        MicrosecondTimer ioTimer(&readStats.spillReadIOTimeUs);
        file->pread(fileOffset, header.rawSize, rawBuf.data());
      }
      fileOffset += header.storedSize;
      blockCur = rawBuf.data();
      blockEnd = blockCur + header.rawSize;
      blockRemaining = header.recordCount;
      if (blockRemaining == 0) {
        eof = true;
        return false;
      }
    }

    pkInline = readBytes(blockCur, blockEnd, pkInlineLen);
    if (pkMode == KeyMode::kBigInt || pkMode == KeyMode::kInteger) {
      unpackIntKey(pkInline, pkIntVal, pkIsNull);
      pkSuffixLen = 0;
      pkSuffix = nullptr;
    } else if (pkMode == KeyMode::kString) {
      pkIsNull = (pkInline[0] != 0);
      pkSuffixLen = readValue<uint32_t>(blockCur, blockEnd);
      pkSuffix = readBytes(blockCur, blockEnd, pkSuffixLen);
      pkStr = (pkIsNull || pkSuffixLen == 0)
          ? StringView()
          : StringView(pkSuffix, pkSuffixLen);
    } else if (pkVar) {
      pkIsNull = false;
      pkSuffixLen = readValue<uint32_t>(blockCur, blockEnd);
      pkSuffix = readBytes(blockCur, blockEnd, pkSuffixLen);
      std::memcpy(pkRec, pkInline, pkInlineLen);
      std::memset(pkRec + pkInlineLen, 0, pkLayout.width() - pkInlineLen);
      radixsort::storeUnaligned<uint64_t>(
          pkRec + *pkLayout.sizeOffset(),
          pkLayout.heapKeyOffset() + pkSuffixLen);
      radixsort::storeCompactPointer(pkRec + *pkLayout.dataOffset(), pkSuffix);
    } else {
      pkIsNull = false;
      pkSuffixLen = 0;
      pkSuffix = nullptr;
      std::memcpy(pkRec, pkInline, pkInlineLen);
    }

    skInline = readBytes(blockCur, blockEnd, skInlineLen);
    if (skMode == KeyMode::kBigInt || skMode == KeyMode::kInteger) {
      unpackIntKey(skInline, skIntVal, skIsNull);
      skSuffixLen = 0;
      skSuffix = nullptr;
    } else if (skMode == KeyMode::kString) {
      skIsNull = (skInline[0] != 0);
      skSuffixLen = readValue<uint32_t>(blockCur, blockEnd);
      skSuffix = readBytes(blockCur, blockEnd, skSuffixLen);
      skStr = (skIsNull || skSuffixLen == 0)
          ? StringView()
          : StringView(skSuffix, skSuffixLen);
    } else if (skVar) {
      skIsNull = false;
      skSuffixLen = readValue<uint32_t>(blockCur, blockEnd);
      skSuffix = readBytes(blockCur, blockEnd, skSuffixLen);
      std::memcpy(skRec, skInline, skInlineLen);
      std::memset(skRec + skInlineLen, 0, skLayout.width() - skInlineLen);
      radixsort::storeUnaligned<uint64_t>(
          skRec + *skLayout.sizeOffset(),
          skLayout.heapKeyOffset() + skSuffixLen);
      radixsort::storeCompactPointer(skRec + *skLayout.dataOffset(), skSuffix);
    } else {
      skIsNull = false;
      skSuffixLen = 0;
      skSuffix = nullptr;
      std::memcpy(skRec, skInline, skInlineLen);
    }

    if (withValue) {
      payloadLen = readValue<uint32_t>(blockCur, blockEnd);
      payloadPtr = readBytes(blockCur, blockEnd, payloadLen);
    } else {
      payloadLen = 0;
      payloadPtr = nullptr;
    }
    --blockRemaining;
    return true;
  }
};

struct RadixDenseTopNRowNumber::SpilledOutputReader {
  SpillFileMeta meta;
  std::unique_ptr<ReadFile> file;
  uint64_t fileSize{0};
  uint64_t fileOffset{0};
  std::vector<char> rawBuf;
  std::vector<char> compBuf;
  const char* blockCur{nullptr};
  const char* blockEnd{nullptr};
  uint32_t blockRemaining{0};

  ~SpilledOutputReader() {
    file.reset();
    removeSpillFileNoThrow(meta.path);
  }
};

// ============================================================================
// RadixDenseTopNRowNumber
// ============================================================================

bool RadixDenseTopNRowNumber::canUse(
    const std::shared_ptr<const core::TopNRowNumberNode>& node,
    const core::QueryConfig& queryConfig) {
  if (!queryConfig.topNRowNumberRadixDenseEnabled()) {
    return false;
  }
  if (node->limit() < 1 || node->partitionKeys().empty() ||
      node->sortingKeys().empty()) {
    return false;
  }
  const auto& inputType = node->inputType();
  std::unordered_set<std::string> keyNames;
  for (const auto& pk : node->partitionKeys()) {
    const auto ch = exprToChannel(pk.get(), inputType);
    const auto& type = *inputType->childAt(ch);
    if (!radixsort::RadixSortKeyCodec::supportsEncodeDecode(type) ||
        containsFloatingPoint(type)) {
      return false;
    }
    keyNames.insert(pk->name());
  }
  for (const auto& sk : node->sortingKeys()) {
    const auto ch = exprToChannel(sk.get(), inputType);
    const auto& type = *inputType->childAt(ch);
    if (!radixsort::RadixSortKeyCodec::supportsEncodeDecode(type)) {
      return false;
    }
    keyNames.insert(sk->name());
  }
  for (uint32_t i = 0; i < inputType->size(); ++i) {
    if (keyNames.count(inputType->nameOf(i)) == 0) {
      if (!supportsDenseRowType(*inputType->childAt(i))) {
        return false;
      }
    }
  }
  return true;
}

RadixDenseTopNRowNumber::RadixDenseTopNRowNumber(
    TopNRowNumber* owner,
    const std::shared_ptr<const core::TopNRowNumberNode>& node)
    : owner_(owner),
      pool_(owner->pool()),
      limit_(node->limit()),
      generateRowNumber_(node->generateRowNumber()),
      abandonPartialMinRows_(owner->operatorCtx()
                                 ->driverCtx()
                                 ->queryConfig()
                                 .abandonPartialTopNRowNumberMinRows()),
      abandonPartialMinPct_(owner->operatorCtx()
                                ->driverCtx()
                                ->queryConfig()
                                .abandonPartialTopNRowNumberMinPct()),
      spillConfig_(owner->spillConfig_),
      bucketsVec_(memory::StlAllocator<Bucket>(pool_)),
      permPkRecords_(pool_, 8),
      permPkArena_(pool_),
      permPkHashes_(memory::StlAllocator<uint64_t>(pool_)),
      permIntPk_(memory::StlAllocator<int64_t>(pool_)),
      permStrPk_(memory::StlAllocator<StringView>(pool_)),
      permSkRecords_(pool_, 8),
      permSkArena_(pool_),
      payloadArena_(pool_),
      singleEntries_(memory::StlAllocator<EntryRef>(pool_)),
      groupHeaps_(memory::StlAllocator<GroupHeap>(pool_)) {
  const auto& inputType = node->inputType();
  std::unordered_set<std::string> keyNames;

  // Partition keys.
  std::vector<std::string> pkNames;
  std::vector<TypePtr> pkTypes;
  std::vector<CompareFlags> pkFlags;
  for (const auto& pk : node->partitionKeys()) {
    const auto ch = exprToChannel(pk.get(), inputType);
    pkChannels_.push_back(ch);
    pkOutputChannels_.push_back(ch);
    pkNames.push_back(inputType->nameOf(ch));
    pkTypes.push_back(inputType->childAt(ch));
    pkFlags.push_back({});
    keyNames.insert(pk->name());
  }
  pkRowType_ = ROW(std::move(pkNames), std::move(pkTypes));
  if (pkChannels_.size() == 1) {
    const auto kind = pkRowType_->childAt(0)->kind();
    if (kind == TypeKind::BIGINT) {
      pkMode_ = KeyMode::kBigInt;
    } else if (kind == TypeKind::INTEGER) {
      pkMode_ = KeyMode::kInteger;
    } else if (kind == TypeKind::VARCHAR || kind == TypeKind::VARBINARY) {
      pkMode_ = KeyMode::kString;
    }
  }
  if (useRadixPk()) {
    radixsort::RadixSortKeyCodec::bind(
        pkRowType_->children(), pkFlags, pkCodec_);
    pkLayout_ = selectKeyLayout(*pkCodec_);
    pkDecodedMask_.assign(pkChannels_.size(), 1);
    pkMayHaveNulls_.assign(pkChannels_.size(), 1);
    if (pkLayout_.isVariable()) {
      pkFirstSuffixColumn_ =
          pkCodec_->fixedPrefixColumnCount(pkLayout_.heapKeyOffset());
    }
    batchPkStorage_ =
        std::make_unique<radixsort::RadixSortRunStorage>(pool_, pkLayout_);
    permPkRecords_ = FixedRecordPool(pool_, pkLayout_.width());
  }

  // Sorting keys.
  const auto& sortOrders = node->sortingOrders();
  std::vector<std::string> skNames;
  std::vector<TypePtr> skTypes;
  std::vector<CompareFlags> skFlags;
  for (uint32_t i = 0; i < node->sortingKeys().size(); ++i) {
    const auto& sk = node->sortingKeys()[i];
    const auto ch = exprToChannel(sk.get(), inputType);
    const auto& type = inputType->childAt(ch);
    CompareFlags cf{
        sortOrders[i].isNullsFirst(),
        sortOrders[i].isAscending(),
        false /*equalsOnly*/};
    keyNames.insert(sk->name());
    skChannels_.push_back(ch);
    skOutputChannels_.push_back(ch);
    skNames.push_back(inputType->nameOf(ch));
    skTypes.push_back(type);
    if (containsFloatingPoint(*type)) {
      skHasFloat_ = true;
    }
    skFlags.push_back(cf);
  }
  primarySkNullsFirst_ = sortOrders[0].isNullsFirst();
  primarySkAscending_ = sortOrders[0].isAscending();

  skRowType_ = ROW(std::move(skNames), std::move(skTypes));
  if (skChannels_.size() == 1) {
    const auto kind = skRowType_->childAt(0)->kind();
    if (kind == TypeKind::BIGINT) {
      skMode_ = KeyMode::kBigInt;
    } else if (kind == TypeKind::INTEGER) {
      skMode_ = KeyMode::kInteger;
    } else if (kind == TypeKind::VARCHAR || kind == TypeKind::VARBINARY) {
      skMode_ = KeyMode::kString;
    }
  }
  if (useStrSk()) {
    permSkRecords_ = FixedRecordPool(pool_, sizeof(StringView));
  } else if (useRadixSk()) {
    radixsort::RadixSortKeyCodec::bind(
        skRowType_->children(), skFlags, skCodec_);
    skLayout_ = selectKeyLayout(*skCodec_);
    skDecodedMask_.assign(skChannels_.size(), 1);
    skMayHaveNulls_.assign(skChannels_.size(), 1);
    if (skLayout_.isVariable()) {
      skFirstSuffixColumn_ =
          skCodec_->fixedPrefixColumnCount(skLayout_.heapKeyOffset());
    }
    batchSkStorage_ =
        std::make_unique<radixsort::RadixSortRunStorage>(pool_, skLayout_);
    permSkRecords_ = FixedRecordPool(pool_, skLayout_.width());
  }

  // Payload columns encoded as DenseRow values.
  std::vector<std::string> valNames;
  std::vector<TypePtr> valTypes;
  for (uint32_t i = 0; i < inputType->size(); ++i) {
    if (keyNames.count(inputType->nameOf(i)) == 0) {
      valueChannels_.push_back(i);
      valueOutputChannels_.push_back(i);
      valNames.push_back(inputType->nameOf(i));
      valTypes.push_back(inputType->childAt(i));
    }
  }
  if (!valueChannels_.empty()) {
    valueRowType_ = ROW(std::move(valNames), std::move(valTypes));
  }
}

RadixDenseTopNRowNumber::~RadixDenseTopNRowNumber() {
  mergeReaders_.clear();
  cleanupAllSpillFiles();
}

bool RadixDenseTopNRowNumber::spillEnabled() const {
  return spillConfig_.has_value();
}

bool RadixDenseTopNRowNumber::needsInput() const {
  if (abandonedPartial_ && (totalLiveRows_ > 0 || input_ != nullptr)) {
    return false;
  }
  return true;
}

bool RadixDenseTopNRowNumber::isFinished() const {
  return finished_;
}

uint32_t RadixDenseTopNRowNumber::spillPkInlineLen() const {
  if (useIntPk()) {
    return 9u;
  }
  if (useStrPk()) {
    return 1u;
  }
  return inlineKeyBytes(pkLayout_);
}

bool RadixDenseTopNRowNumber::spillPkVar() const {
  if (useIntPk()) {
    return false;
  }
  if (useStrPk()) {
    return true;
  }
  return pkLayout_.isVariable();
}

uint32_t RadixDenseTopNRowNumber::spillSkInlineLen() const {
  if (useIntSk()) {
    return 9u;
  }
  if (useStrSk()) {
    return 1u;
  }
  return inlineKeyBytes(skLayout_);
}

bool RadixDenseTopNRowNumber::spillSkVar() const {
  if (useIntSk()) {
    return false;
  }
  if (useStrSk()) {
    return true;
  }
  return skLayout_.isVariable();
}

uint64_t RadixDenseTopNRowNumber::hashIntPk(int64_t val, bool isNull) {
  return isNull ? kNullPkHash
                : folly::hash::twang_mix64(static_cast<uint64_t>(val));
}

uint64_t RadixDenseTopNRowNumber::hashStrPk(StringView sv, bool isNull) {
  if (isNull) {
    return kNullPkHash;
  }
  return XXH3_64bits(sv.data(), sv.size());
}

StringView RadixDenseTopNRowNumber::copyStringToArena(
    StringView sv,
    ByteArena& arena) {
  if (sv.size() == 0) {
    return StringView();
  }
  if (sv.size() <= StringView::kInlineSize) {
    return StringView(sv.data(), sv.size());
  }
  auto slice = arena.allocate(static_cast<uint32_t>(sv.size()));
  std::memcpy(slice.ptr, sv.data(), sv.size());
  return StringView(slice.ptr, sv.size());
}

StringView RadixDenseTopNRowNumber::loadStoredStrSk(const EntryRef& ref) const {
  if (ref.skIsNull() || ref.skSlot() == kInvalidSlot) {
    return StringView();
  }
  StringView sv;
  std::memcpy(&sv, permSkRecords_.constAt(ref.skSlot()), sizeof(StringView));
  return sv;
}

void RadixDenseTopNRowNumber::storeStrSk(
    EntryRef& ref,
    StringView sv,
    bool isNull) {
  if (isNull) {
    ref.skSlotOrVal = kInvalidSlot;
    ref.setSkIsNull(true);
    return;
  }
  const uint32_t slot = permSkRecords_.allocate();
  const StringView stored = copyStringToArena(sv, permSkArena_);
  std::memcpy(permSkRecords_.at(slot), &stored, sizeof(StringView));
  ref.skSlotOrVal = slot;
  ref.setSkIsNull(false);
}

uint64_t RadixDenseTopNRowNumber::hashPkRecord(const char* record) const {
  if (!pkLayout_.isVariable()) {
    return XXH3_64bits(record, pkLayout_.width());
  }
  const auto heapOff = pkLayout_.heapKeyOffset();
  const auto totalSize =
      radixsort::loadUnaligned<uint64_t>(record + *pkLayout_.sizeOffset());
  const auto suffixLen = totalSize - heapOff;
  const auto* suffixPtr =
      radixsort::loadCompactPointer(record + *pkLayout_.dataOffset());
  if (heapOff == 0) {
    return XXH3_64bits(suffixPtr, suffixLen);
  }
  const uint64_t prefixHash = XXH3_64bits(record, heapOff);
  return XXH3_64bits_withSeed(suffixPtr, suffixLen, prefixHash);
}

bool RadixDenseTopNRowNumber::pkEqual(const char* left, const char* right)
    const {
  if (!pkLayout_.isVariable()) {
    return std::memcmp(left, right, pkLayout_.width()) == 0;
  }
  const auto leftSize =
      radixsort::loadUnaligned<uint64_t>(left + *pkLayout_.sizeOffset());
  const auto rightSize =
      radixsort::loadUnaligned<uint64_t>(right + *pkLayout_.sizeOffset());
  if (leftSize != rightSize) {
    return false;
  }
  const auto heapOff = pkLayout_.heapKeyOffset();
  const auto inlineCap = pkLayout_.inlineCapacity();
  if (heapOff > 0 && std::memcmp(left, right, heapOff) != 0) {
    return false;
  }
  const auto suffixLen = leftSize - heapOff;
  const auto crossing = std::min<uint64_t>(suffixLen, inlineCap - heapOff);
  if (crossing > 0 &&
      std::memcmp(left + heapOff, right + heapOff, crossing) != 0) {
    return false;
  }
  if (suffixLen > crossing) {
    const auto* leftData =
        radixsort::loadCompactPointer(left + *pkLayout_.dataOffset());
    const auto* rightData =
        radixsort::loadCompactPointer(right + *pkLayout_.dataOffset());
    return std::memcmp(
               leftData + crossing,
               rightData + crossing,
               suffixLen - crossing) == 0;
  }
  return true;
}

int32_t RadixDenseTopNRowNumber::compareIntPk(
    int64_t lVal,
    bool lNull,
    int64_t rVal,
    bool rNull) const {
  if (lNull || rNull) {
    if (lNull && rNull) {
      return 0;
    }
    return lNull ? -1 : 1;
  }
  return (lVal < rVal) ? -1 : (lVal > rVal ? 1 : 0);
}

int32_t RadixDenseTopNRowNumber::compareStrPk(
    StringView lVal,
    bool lNull,
    StringView rVal,
    bool rNull) const {
  if (lNull || rNull) {
    if (lNull && rNull) {
      return 0;
    }
    return lNull ? -1 : 1;
  }
  return std::string_view(lVal.data(), lVal.size())
      .compare(std::string_view(rVal.data(), rVal.size()));
}

int32_t RadixDenseTopNRowNumber::compareRadixPk(
    const char* left,
    const char* right) const {
  if (pkCodec_->hasSpecialValues()) {
    return pkCodec_->comparePhysical(pkLayout_, left, right);
  }
  if (!pkLayout_.isVariable()) {
    return compareFixedKeyByKind(pkLayout_.kind(), left, right);
  }
  return radixsort::RadixSortKeyOps<
      radixsort::RadixSortKeyLayoutKind::kKeyOnlyVariable32>::
      compare(left, right, pkLayout_.heapKeyOffset());
}

int32_t RadixDenseTopNRowNumber::compareGroupPk(
    uint32_t lhsGroup,
    uint32_t rhsGroup) const {
  if (useIntPk()) {
    const bool lNull = (lhsGroup == nullGroupId_);
    const bool rNull = (rhsGroup == nullGroupId_);
    return compareIntPk(
        lNull ? 0 : permIntPk_[lhsGroup],
        lNull,
        rNull ? 0 : permIntPk_[rhsGroup],
        rNull);
  }
  if (useStrPk()) {
    const bool lNull = (lhsGroup == nullGroupId_);
    const bool rNull = (rhsGroup == nullGroupId_);
    return compareStrPk(
        lNull ? StringView() : permStrPk_[lhsGroup],
        lNull,
        rNull ? StringView() : permStrPk_[rhsGroup],
        rNull);
  }
  return compareRadixPk(
      permPkRecords_.constAt(lhsGroup), permPkRecords_.constAt(rhsGroup));
}

int32_t RadixDenseTopNRowNumber::comparePrimarySk(
    const char* left,
    const char* right) const {
  if (skHasFloat_ || skCodec_->hasSpecialValues()) {
    return skCodec_->comparePhysical(skLayout_, left, right);
  }
  if (!skLayout_.isVariable()) {
    return compareFixedKeyByKind(skLayout_.kind(), left, right);
  }
  return radixsort::RadixSortKeyOps<
      radixsort::RadixSortKeyLayoutKind::kKeyOnlyVariable32>::
      compare(left, right, skLayout_.heapKeyOffset());
}

int32_t RadixDenseTopNRowNumber::comparePrimaryIntSk(
    int64_t lVal,
    bool lNull,
    int64_t rVal,
    bool rNull) const {
  if (lNull || rNull) {
    if (lNull && rNull) {
      return 0;
    }
    return lNull ? (primarySkNullsFirst_ ? -1 : 1)
                 : (primarySkNullsFirst_ ? 1 : -1);
  }
  const int32_t cmp = (lVal < rVal) ? -1 : (lVal > rVal ? 1 : 0);
  return primarySkAscending_ ? cmp : -cmp;
}

int32_t RadixDenseTopNRowNumber::comparePrimaryStrSk(
    StringView lVal,
    bool lNull,
    StringView rVal,
    bool rNull) const {
  if (lNull || rNull) {
    if (lNull && rNull) {
      return 0;
    }
    return lNull ? (primarySkNullsFirst_ ? -1 : 1)
                 : (primarySkNullsFirst_ ? 1 : -1);
  }
  const int32_t cmp = std::string_view(lVal.data(), lVal.size())
                          .compare(std::string_view(rVal.data(), rVal.size()));
  return primarySkAscending_ ? cmp : -cmp;
}

void RadixDenseTopNRowNumber::readBatchIntSk(
    vector_size_t row,
    int64_t& val,
    bool& isNull) const {
  if (batchIntSk64_ != nullptr) {
    val = batchIntSk64_[row];
    isNull = false;
    return;
  }
  if (batchIntSk32_ != nullptr) {
    val = batchIntSk32_[row];
    isNull = false;
    return;
  }
  isNull = decodedSk_->isNullAt(row);
  if (isNull) {
    val = 0;
  } else if (skMode_ == KeyMode::kBigInt) {
    val = decodedSk_->valueAt<int64_t>(row);
  } else {
    val = decodedSk_->valueAt<int32_t>(row);
  }
}

void RadixDenseTopNRowNumber::readBatchStrSk(
    vector_size_t row,
    StringView& val,
    bool& isNull) const {
  if (batchStrSk_ != nullptr) {
    val = batchStrSk_[row];
    isNull = false;
    return;
  }
  isNull = decodedSk_->isNullAt(row);
  if (isNull) {
    val = StringView();
  } else {
    val = decodedSk_->valueAt<StringView>(row);
  }
}

int32_t RadixDenseTopNRowNumber::compareMaterializedEntries(
    const EntryRef& lhs,
    const EntryRef& rhs) {
  if (useIntSk()) {
    return comparePrimaryIntSk(
        lhs.intSkVal(), lhs.skIsNull(), rhs.intSkVal(), rhs.skIsNull());
  }
  if (useStrSk()) {
    return comparePrimaryStrSk(
        loadStoredStrSk(lhs),
        lhs.skIsNull(),
        loadStoredStrSk(rhs),
        rhs.skIsNull());
  }
  return comparePrimarySk(
      permSkRecords_.constAt(lhs.skSlot()),
      permSkRecords_.constAt(rhs.skSlot()));
}

int32_t RadixDenseTopNRowNumber::compareHeapEntries(
    const EntryRef& lhs,
    const EntryRef& rhs) {
  const bool lp = lhs.isPending();
  const bool rp = rhs.isPending();
  if (useIntSk()) {
    int64_t lVal = 0;
    bool lNull = false;
    int64_t rVal = 0;
    bool rNull = false;
    if (lp) {
      readBatchIntSk(static_cast<vector_size_t>(lhs.skSlotOrVal), lVal, lNull);
    } else {
      lVal = lhs.intSkVal();
      lNull = lhs.skIsNull();
    }
    if (rp) {
      readBatchIntSk(static_cast<vector_size_t>(rhs.skSlotOrVal), rVal, rNull);
    } else {
      rVal = rhs.intSkVal();
      rNull = rhs.skIsNull();
    }
    return comparePrimaryIntSk(lVal, lNull, rVal, rNull);
  }
  if (useStrSk()) {
    StringView lVal;
    bool lNull = false;
    StringView rVal;
    bool rNull = false;
    if (lp) {
      readBatchStrSk(static_cast<vector_size_t>(lhs.skSlotOrVal), lVal, lNull);
    } else {
      lVal = loadStoredStrSk(lhs);
      lNull = lhs.skIsNull();
    }
    if (rp) {
      readBatchStrSk(static_cast<vector_size_t>(rhs.skSlotOrVal), rVal, rNull);
    } else {
      rVal = loadStoredStrSk(rhs);
      rNull = rhs.skIsNull();
    }
    return comparePrimaryStrSk(lVal, lNull, rVal, rNull);
  }
  return comparePrimarySk(entrySkPtr(lhs), entrySkPtr(rhs));
}

int32_t RadixDenseTopNRowNumber::compareBatchVsEntry(
    vector_size_t batchRow,
    const EntryRef& rhs) {
  const bool rp = rhs.isPending();
  if (useIntSk()) {
    int64_t lVal = 0;
    bool lNull = false;
    int64_t rVal = 0;
    bool rNull = false;
    readBatchIntSk(batchRow, lVal, lNull);
    if (rp) {
      readBatchIntSk(static_cast<vector_size_t>(rhs.skSlotOrVal), rVal, rNull);
    } else {
      rVal = rhs.intSkVal();
      rNull = rhs.skIsNull();
    }
    return comparePrimaryIntSk(lVal, lNull, rVal, rNull);
  }
  if (useStrSk()) {
    StringView lVal;
    bool lNull = false;
    StringView rVal;
    bool rNull = false;
    readBatchStrSk(batchRow, lVal, lNull);
    if (rp) {
      readBatchStrSk(static_cast<vector_size_t>(rhs.skSlotOrVal), rVal, rNull);
    } else {
      rVal = loadStoredStrSk(rhs);
      rNull = rhs.skIsNull();
    }
    return comparePrimaryStrSk(lVal, lNull, rVal, rNull);
  }
  return comparePrimarySk(batchSkPtrs_[batchRow], entrySkPtr(rhs));
}

void RadixDenseTopNRowNumber::ensureBucketCapacity(uint32_t minGroups) {
  if (bucketCapacity_ > 0 &&
      static_cast<uint64_t>(minGroups) * 10 <=
          static_cast<uint64_t>(bucketCapacity_) * 7) {
    return;
  }
  uint32_t newCap = std::max<uint32_t>(64, bucketCapacity_ * 2);
  while (static_cast<uint64_t>(minGroups) * 10 >
         static_cast<uint64_t>(newCap) * 7) {
    newCap *= 2;
  }
  rehash(newCap);
}

void RadixDenseTopNRowNumber::rehash(uint32_t newCapacity) {
  std::vector<Bucket, memory::StlAllocator<Bucket>> newVec(
      newCapacity,
      Bucket{kEmptyBucket, 0},
      memory::StlAllocator<Bucket>(pool_));
  auto* newBuckets = newVec.data();
  const uint32_t newMask = newCapacity - 1;
  if (useIntPk()) {
    for (uint32_t g = 0; g < numGroups_; ++g) {
      if (g == nullGroupId_) {
        continue;
      }
      const uint64_t h = hashIntPk(permIntPk_[g], false);
      const uint32_t tag = static_cast<uint32_t>(h >> 32) | 1u;
      uint32_t idx = static_cast<uint32_t>(h) & newMask;
      while (newBuckets[idx].hashTag != kEmptyBucket) {
        idx = (idx + 1) & newMask;
      }
      newBuckets[idx] = {tag, g};
    }
  } else {
    for (uint32_t g = 0; g < numGroups_; ++g) {
      if (g == nullGroupId_) {
        continue;
      }
      const uint64_t h = permPkHashes_[g];
      const uint32_t tag = static_cast<uint32_t>(h >> 32) | 1u;
      uint32_t idx = static_cast<uint32_t>(h) & newMask;
      while (newBuckets[idx].hashTag != kEmptyBucket) {
        idx = (idx + 1) & newMask;
      }
      newBuckets[idx] = {tag, g};
    }
  }
  bucketsVec_.swap(newVec);
  buckets_ = bucketsVec_.data();
  bucketCapacity_ = newCapacity;
  bucketMask_ = newMask;
}

uint32_t RadixDenseTopNRowNumber::findOrCreateGroup(
    uint64_t pkHash,
    const char* pkRecord,
    bool& inserted) {
  const uint32_t tag = static_cast<uint32_t>(pkHash >> 32) | 1u;
  uint32_t idx = static_cast<uint32_t>(pkHash) & bucketMask_;
  while (true) {
    const auto& bucket = buckets_[idx];
    if (bucket.hashTag == kEmptyBucket) {
      if (FOLLY_UNLIKELY(
              static_cast<uint64_t>(numGroups_ + 1) * 10 >
              static_cast<uint64_t>(bucketCapacity_) * 7)) {
        rehash(bucketCapacity_ * 2);
        idx = static_cast<uint32_t>(pkHash) & bucketMask_;
        while (buckets_[idx].hashTag != kEmptyBucket) {
          idx = (idx + 1) & bucketMask_;
        }
      }
      const uint32_t groupId = numGroups_++;
      const uint32_t slot = permPkRecords_.allocate();
      BOLT_DCHECK_EQ(slot, groupId);
      copyPkRecord(pkRecord, permPkRecords_.at(slot));
      permPkHashes_.push_back(pkHash);
      if (limit_ == 1) {
        singleEntries_.push_back({kInvalidSlot, kUninitializedChunk, 0, 0, 0});
      } else {
        groupHeaps_.emplace_back(memory::StlAllocator<EntryRef>(pool_));
      }
      if (!noMoreInput_) {
        groupDirtyIdx_.push_back(0);
      }
      buckets_[idx] = {tag, groupId};
      inserted = true;
      return groupId;
    }
    if (bucket.hashTag == tag && permPkHashes_[bucket.groupId] == pkHash &&
        pkEqual(permPkRecords_.constAt(bucket.groupId), pkRecord)) {
      inserted = false;
      return bucket.groupId;
    }
    idx = (idx + 1) & bucketMask_;
  }
}

uint32_t RadixDenseTopNRowNumber::findOrCreateIntGroup(
    int64_t pkVal,
    bool isNull,
    bool& inserted) {
  if (FOLLY_UNLIKELY(isNull)) {
    if (nullGroupId_ != kInvalidSlot) {
      inserted = false;
      return nullGroupId_;
    }
    const uint32_t groupId = numGroups_++;
    nullGroupId_ = groupId;
    permIntPk_.push_back(0);
    if (limit_ == 1) {
      singleEntries_.push_back({kInvalidSlot, kUninitializedChunk, 0, 0, 0});
    } else {
      groupHeaps_.emplace_back(memory::StlAllocator<EntryRef>(pool_));
    }
    if (!noMoreInput_) {
      groupDirtyIdx_.push_back(0);
    }
    inserted = true;
    return groupId;
  }

  const uint64_t pkHash = hashIntPk(pkVal, false);
  const uint32_t tag = static_cast<uint32_t>(pkHash >> 32) | 1u;
  uint32_t idx = static_cast<uint32_t>(pkHash) & bucketMask_;
  while (true) {
    const auto& bucket = buckets_[idx];
    if (bucket.hashTag == kEmptyBucket) {
      if (FOLLY_UNLIKELY(
              static_cast<uint64_t>(numGroups_ + 1) * 10 >
              static_cast<uint64_t>(bucketCapacity_) * 7)) {
        rehash(bucketCapacity_ * 2);
        idx = static_cast<uint32_t>(pkHash) & bucketMask_;
        while (buckets_[idx].hashTag != kEmptyBucket) {
          idx = (idx + 1) & bucketMask_;
        }
      }
      const uint32_t groupId = numGroups_++;
      permIntPk_.push_back(pkVal);
      if (limit_ == 1) {
        singleEntries_.push_back({kInvalidSlot, kUninitializedChunk, 0, 0, 0});
      } else {
        groupHeaps_.emplace_back(memory::StlAllocator<EntryRef>(pool_));
      }
      if (!noMoreInput_) {
        groupDirtyIdx_.push_back(0);
      }
      buckets_[idx] = {tag, groupId};
      inserted = true;
      return groupId;
    }
    if (bucket.hashTag == tag && permIntPk_[bucket.groupId] == pkVal) {
      inserted = false;
      return bucket.groupId;
    }
    idx = (idx + 1) & bucketMask_;
  }
}

uint32_t RadixDenseTopNRowNumber::findOrCreateStrGroup(
    StringView pkVal,
    bool isNull,
    bool& inserted) {
  if (FOLLY_UNLIKELY(isNull)) {
    if (nullGroupId_ != kInvalidSlot) {
      inserted = false;
      return nullGroupId_;
    }
    const uint32_t groupId = numGroups_++;
    nullGroupId_ = groupId;
    permStrPk_.push_back(StringView());
    permPkHashes_.push_back(kNullPkHash);
    if (limit_ == 1) {
      singleEntries_.push_back({kInvalidSlot, kUninitializedChunk, 0, 0, 0});
    } else {
      groupHeaps_.emplace_back(memory::StlAllocator<EntryRef>(pool_));
    }
    if (!noMoreInput_) {
      groupDirtyIdx_.push_back(0);
    }
    inserted = true;
    return groupId;
  }

  const uint64_t pkHash = hashStrPk(pkVal, false);
  const uint32_t tag = static_cast<uint32_t>(pkHash >> 32) | 1u;
  uint32_t idx = static_cast<uint32_t>(pkHash) & bucketMask_;
  while (true) {
    const auto& bucket = buckets_[idx];
    if (bucket.hashTag == kEmptyBucket) {
      if (FOLLY_UNLIKELY(
              static_cast<uint64_t>(numGroups_ + 1) * 10 >
              static_cast<uint64_t>(bucketCapacity_) * 7)) {
        rehash(bucketCapacity_ * 2);
        idx = static_cast<uint32_t>(pkHash) & bucketMask_;
        while (buckets_[idx].hashTag != kEmptyBucket) {
          idx = (idx + 1) & bucketMask_;
        }
      }
      const uint32_t groupId = numGroups_++;
      permStrPk_.push_back(copyStringToArena(pkVal, permPkArena_));
      permPkHashes_.push_back(pkHash);
      if (limit_ == 1) {
        singleEntries_.push_back({kInvalidSlot, kUninitializedChunk, 0, 0, 0});
      } else {
        groupHeaps_.emplace_back(memory::StlAllocator<EntryRef>(pool_));
      }
      if (!noMoreInput_) {
        groupDirtyIdx_.push_back(0);
      }
      buckets_[idx] = {tag, groupId};
      inserted = true;
      return groupId;
    }
    if (bucket.hashTag == tag && permPkHashes_[bucket.groupId] == pkHash &&
        permStrPk_[bucket.groupId] == pkVal) {
      inserted = false;
      return bucket.groupId;
    }
    idx = (idx + 1) & bucketMask_;
  }
}

void RadixDenseTopNRowNumber::copyPkRecord(const char* src, char* dst) {
  if (!pkLayout_.isVariable()) {
    std::memcpy(dst, src, pkLayout_.width());
    return;
  }
  const auto inlineCap = pkLayout_.inlineCapacity();
  std::memcpy(dst, src, inlineCap);
  const auto totalSize =
      radixsort::loadUnaligned<uint64_t>(src + *pkLayout_.sizeOffset());
  const auto suffixLen =
      static_cast<uint32_t>(totalSize - pkLayout_.heapKeyOffset());
  const auto* srcSuffix =
      radixsort::loadCompactPointer(src + *pkLayout_.dataOffset());
  auto slice = permPkArena_.allocate(suffixLen);
  if (suffixLen > 0) {
    std::memcpy(slice.ptr, srcSuffix, suffixLen);
  }
  radixsort::storeUnaligned<uint64_t>(dst + *pkLayout_.sizeOffset(), totalSize);
  radixsort::storeCompactPointer(dst + *pkLayout_.dataOffset(), slice.ptr);
}

void RadixDenseTopNRowNumber::copySkRecord(const char* src, char* dst) {
  if (!skLayout_.isVariable()) {
    std::memcpy(dst, src, skLayout_.width());
    return;
  }
  const auto inlineCap = skLayout_.inlineCapacity();
  std::memcpy(dst, src, inlineCap);
  const auto totalSize =
      radixsort::loadUnaligned<uint64_t>(src + *skLayout_.sizeOffset());
  const auto suffixLen =
      static_cast<uint32_t>(totalSize - skLayout_.heapKeyOffset());
  const auto* srcSuffix =
      radixsort::loadCompactPointer(src + *skLayout_.dataOffset());
  auto slice = permSkArena_.allocate(suffixLen);
  if (suffixLen > 0) {
    std::memcpy(slice.ptr, srcSuffix, suffixLen);
  }
  radixsort::storeUnaligned<uint64_t>(dst + *skLayout_.sizeOffset(), totalSize);
  radixsort::storeCompactPointer(dst + *skLayout_.dataOffset(), slice.ptr);
}

const char* RadixDenseTopNRowNumber::entrySkPtr(const EntryRef& ref) const {
  if (ref.isPending()) {
    return batchSkPtrs_[static_cast<size_t>(ref.skSlotOrVal)];
  }
  return permSkRecords_.constAt(ref.skSlot());
}

void RadixDenseTopNRowNumber::accountDeadSk(const EntryRef& ref) {
  if (useIntSk() || ref.isPending() || ref.isEmpty()) {
    return;
  }
  if (useStrSk()) {
    if (!ref.skIsNull() && ref.skSlot() != kInvalidSlot) {
      const auto sv = loadStoredStrSk(ref);
      if (!sv.isInline()) {
        deadSkBytes_ += sv.size();
      }
    }
    return;
  }
  if (skLayout_.isVariable() && ref.skSlot() != kInvalidSlot) {
    const auto* rec = permSkRecords_.constAt(ref.skSlot());
    const auto totalSize =
        radixsort::loadUnaligned<uint64_t>(rec + *skLayout_.sizeOffset());
    deadSkBytes_ += (totalSize - skLayout_.heapKeyOffset());
  }
}

void RadixDenseTopNRowNumber::accountDeadEntry(const EntryRef& ref) {
  if (ref.isPending() || ref.isEmpty()) {
    return;
  }
  if (ref.payloadChunk != kEmptyPayloadChunk) {
    const uint32_t oldBytes =
        ref.payloadCap() > 0 ? ref.payloadCap() : ref.payloadLen;
    deadPayloadBytes_ += oldBytes;
    deadPayloadBytes_ -= payloadArena_.freeSlice(ref.payloadChunk, oldBytes);
    totalLivePayloadBytes_ -= ref.payloadLen;
  }
  accountDeadSk(ref);
}

void RadixDenseTopNRowNumber::releaseEntrySk(const EntryRef& ref) {
  if (!useIntSk() && !ref.isPending() && !ref.isEmpty() &&
      ref.skSlot() != kInvalidSlot) {
    permSkRecords_.release(ref.skSlot());
  }
}

void RadixDenseTopNRowNumber::processBatchEntry(
    uint32_t groupId,
    vector_size_t batchRow) {
  if (limit_ == 1) {
    auto& entry = singleEntries_[groupId];
    if (entry.isEmpty()) {
      entry = {static_cast<uint64_t>(batchRow), kPendingChunk, 0, 0, 0};
      ++totalLiveRows_;
      if (groupDirtyIdx_[groupId] == 0) {
        dirtyGroups_.push_back(groupId);
        pendingOldSlots_.push_back({kEmptyPayloadChunk, 0, 0, 0});
        groupDirtyIdx_[groupId] = static_cast<uint32_t>(dirtyGroups_.size());
      }
      return;
    }
    if (compareBatchVsEntry(batchRow, entry) < 0) {
      if (groupDirtyIdx_[groupId] == 0) {
        ReusableSlot oldSlot{kEmptyPayloadChunk, 0, 0, 0};
        if (!entry.isPending() && entry.payloadChunk != kEmptyPayloadChunk) {
          oldSlot = {
              entry.payloadChunk,
              entry.payloadOffset,
              entry.payloadLen,
              entry.payloadCap()};
        }
        if (!entry.isPending()) {
          accountDeadSk(entry);
          releaseEntrySk(entry);
        }
        dirtyGroups_.push_back(groupId);
        pendingOldSlots_.push_back(oldSlot);
        groupDirtyIdx_[groupId] = static_cast<uint32_t>(dirtyGroups_.size());
      }
      entry = {static_cast<uint64_t>(batchRow), kPendingChunk, 0, 0, 0};
    }
    return;
  }

  auto& heap = groupHeaps_[groupId];
  auto heapLess = [this](const EntryRef& lhs, const EntryRef& rhs) {
    return compareHeapEntries(lhs, rhs) < 0;
  };
  auto markDirty = [&]() {
    if (groupDirtyIdx_[groupId] == 0) {
      dirtyGroups_.push_back(groupId);
      groupDirtyIdx_[groupId] = static_cast<uint32_t>(dirtyGroups_.size());
    }
  };
  if (static_cast<int32_t>(heap.size()) < limit_) {
    heap.push_back({static_cast<uint64_t>(batchRow), kPendingChunk, 0, 0, 0});
    std::push_heap(heap.begin(), heap.end(), heapLess);
    ++totalLiveRows_;
    markDirty();
  } else if (compareBatchVsEntry(batchRow, heap.front()) < 0) {
    std::pop_heap(heap.begin(), heap.end(), heapLess);
    auto old = heap.back();
    if (!old.isPending()) {
      accountDeadEntry(old);
      releaseEntrySk(old);
    }
    heap.back() = {static_cast<uint64_t>(batchRow), kPendingChunk, 0, 0, 0};
    std::push_heap(heap.begin(), heap.end(), heapLess);
    markDirty();
  }
}

void RadixDenseTopNRowNumber::addInput(RowVectorPtr input) {
  if (abandonedPartial_) {
    input_ = std::move(input);
    return;
  }
  const auto numInput = input->size();
  if (numInput == 0) {
    return;
  }

  ensureInputFits(input);

  if (FOLLY_UNLIKELY(bucketCapacity_ == 0)) {
    rehash(64);
  }

  // Prepare primary SK access.
  batchIntSk64_ = nullptr;
  batchIntSk32_ = nullptr;
  batchStrSk_ = nullptr;
  if (useIntSk()) {
    auto& skCol = *input->childAt(skChannels_[0]);
    if (skCol.encoding() == VectorEncoding::Simple::FLAT &&
        !skCol.mayHaveNulls()) {
      if (skMode_ == KeyMode::kBigInt) {
        batchIntSk64_ = skCol.asUnchecked<FlatVector<int64_t>>()->rawValues();
      } else {
        batchIntSk32_ = skCol.asUnchecked<FlatVector<int32_t>>()->rawValues();
      }
    } else {
      if (!decodedSk_) {
        decodedSk_.emplace();
      }
      decodedSk_->decode(skCol);
    }
  } else if (useStrSk()) {
    auto& skCol = *input->childAt(skChannels_[0]);
    if (skCol.encoding() == VectorEncoding::Simple::FLAT &&
        !skCol.mayHaveNulls()) {
      batchStrSk_ = skCol.asUnchecked<FlatVector<StringView>>()->rawValues();
    } else {
      if (!decodedSk_) {
        decodedSk_.emplace();
      }
      decodedSk_->decode(skCol);
    }
  } else {
    std::vector<VectorPtr> skChildren;
    skChildren.reserve(skChannels_.size());
    for (auto ch : skChannels_) {
      skChildren.push_back(input->childAt(ch));
    }
    RowVector skView(
        pool_, skRowType_, nullptr, numInput, std::move(skChildren));
    batchSkStorage_->clear();
    skCodec_->append(skView, *batchSkStorage_, {}, skSizeScratch_);
    if (skHasFloat_ || skCodec_->hasSpecialValues()) {
      skCodec_->prepareSpecialComparators();
    }
    batchSkPtrs_.resize(numInput);
    vector_size_t pos = 0;
    while (pos < numInput) {
      auto range = batchSkStorage_->keyRangeAt(pos, numInput - pos);
      for (vector_size_t i = 0; i < range.count; ++i) {
        batchSkPtrs_[pos + i] =
            range.data + static_cast<uint64_t>(i) * skLayout_.width();
      }
      pos += range.count;
    }
  }

  dirtyGroups_.clear();
  pendingOldSlots_.clear();

  // Phase 1: key-first competition.
  if (useIntPk()) {
    auto& pkCol = *input->childAt(pkChannels_[0]);
    const bool pkFlatNoNull =
        pkCol.encoding() == VectorEncoding::Simple::FLAT &&
        !pkCol.mayHaveNulls();
    const bool skFlatNoNull =
        (batchIntSk64_ != nullptr || batchIntSk32_ != nullptr);
    if (pkFlatNoNull && limit_ == 1 && useIntSk() && skFlatNoNull) {
      // Tight fused hot loop: inline bucket probe + inline integer SK reject.
      const int64_t* rawPk64 = pkMode_ == KeyMode::kBigInt
          ? pkCol.asUnchecked<FlatVector<int64_t>>()->rawValues()
          : nullptr;
      const int32_t* rawPk32 = pkMode_ == KeyMode::kInteger
          ? pkCol.asUnchecked<FlatVector<int32_t>>()->rawValues()
          : nullptr;
      for (vector_size_t r = 0; r < numInput; ++r) {
        const int64_t pkVal =
            rawPk64 ? rawPk64[r] : static_cast<int64_t>(rawPk32[r]);
        const uint64_t pkHash = hashIntPk(pkVal, false);
        const uint32_t tag = static_cast<uint32_t>(pkHash >> 32) | 1u;
        uint32_t idx = static_cast<uint32_t>(pkHash) & bucketMask_;
        while (true) {
          const auto& bucket = buckets_[idx];
          if (bucket.hashTag == tag && permIntPk_[bucket.groupId] == pkVal) {
            const uint32_t groupId = bucket.groupId;
            const auto& entry = singleEntries_[groupId];
            if (FOLLY_LIKELY(
                    !entry.isEmpty() && !entry.isPending() &&
                    !entry.skIsNull())) {
              const int64_t newSk = batchIntSk64_
                  ? batchIntSk64_[r]
                  : static_cast<int64_t>(batchIntSk32_[r]);
              const int64_t oldSk = entry.intSkVal();
              if (FOLLY_LIKELY(
                      primarySkAscending_ ? (newSk > oldSk)
                                          : (newSk < oldSk))) {
                break;
              }
            }
            processBatchEntry(groupId, r);
            break;
          }
          if (bucket.hashTag == kEmptyBucket) {
            if (FOLLY_UNLIKELY(
                    static_cast<uint64_t>(numGroups_ + 1) * 10 >
                    static_cast<uint64_t>(bucketCapacity_) * 7)) {
              rehash(bucketCapacity_ * 2);
              idx = static_cast<uint32_t>(pkHash) & bucketMask_;
              while (buckets_[idx].hashTag != kEmptyBucket) {
                idx = (idx + 1) & bucketMask_;
              }
            }
            const uint32_t groupId = numGroups_++;
            permIntPk_.push_back(pkVal);
            singleEntries_.push_back(
                {kInvalidSlot, kUninitializedChunk, 0, 0, 0});
            if (!noMoreInput_) {
              groupDirtyIdx_.push_back(0);
            }
            buckets_[idx] = {tag, groupId};
            processBatchEntry(groupId, r);
            break;
          }
          idx = (idx + 1) & bucketMask_;
        }
      }
    } else if (pkFlatNoNull) {
      if (pkMode_ == KeyMode::kBigInt) {
        const auto* rawPk =
            pkCol.asUnchecked<FlatVector<int64_t>>()->rawValues();
        for (vector_size_t r = 0; r < numInput; ++r) {
          bool inserted = false;
          const uint32_t groupId =
              findOrCreateIntGroup(rawPk[r], false, inserted);
          processBatchEntry(groupId, r);
        }
      } else {
        const auto* rawPk =
            pkCol.asUnchecked<FlatVector<int32_t>>()->rawValues();
        for (vector_size_t r = 0; r < numInput; ++r) {
          bool inserted = false;
          const uint32_t groupId = findOrCreateIntGroup(
              static_cast<int64_t>(rawPk[r]), false, inserted);
          processBatchEntry(groupId, r);
        }
      }
    } else {
      if (!decodedPk_) {
        decodedPk_.emplace();
      }
      decodedPk_->decode(pkCol);
      for (vector_size_t r = 0; r < numInput; ++r) {
        const bool isNull = decodedPk_->isNullAt(r);
        int64_t val = 0;
        if (!isNull) {
          val = (pkMode_ == KeyMode::kBigInt)
              ? decodedPk_->valueAt<int64_t>(r)
              : static_cast<int64_t>(decodedPk_->valueAt<int32_t>(r));
        }
        bool inserted = false;
        const uint32_t groupId = findOrCreateIntGroup(val, isNull, inserted);
        processBatchEntry(groupId, r);
      }
    }
  } else if (useStrPk()) {
    auto& pkCol = *input->childAt(pkChannels_[0]);
    if (pkCol.encoding() == VectorEncoding::Simple::FLAT &&
        !pkCol.mayHaveNulls()) {
      const auto* rawPk =
          pkCol.asUnchecked<FlatVector<StringView>>()->rawValues();
      for (vector_size_t r = 0; r < numInput; ++r) {
        bool inserted = false;
        const uint32_t groupId =
            findOrCreateStrGroup(rawPk[r], false, inserted);
        processBatchEntry(groupId, r);
      }
    } else {
      if (!decodedPk_) {
        decodedPk_.emplace();
      }
      decodedPk_->decode(pkCol);
      for (vector_size_t r = 0; r < numInput; ++r) {
        const bool isNull = decodedPk_->isNullAt(r);
        const StringView val =
            isNull ? StringView() : decodedPk_->valueAt<StringView>(r);
        bool inserted = false;
        const uint32_t groupId = findOrCreateStrGroup(val, isNull, inserted);
        processBatchEntry(groupId, r);
      }
    }
  } else {
    std::vector<VectorPtr> pkChildren;
    pkChildren.reserve(pkChannels_.size());
    for (auto ch : pkChannels_) {
      pkChildren.push_back(input->childAt(ch));
    }
    RowVector pkView(
        pool_, pkRowType_, nullptr, numInput, std::move(pkChildren));
    batchPkStorage_->clear();
    pkCodec_->append(pkView, *batchPkStorage_, {}, pkSizeScratch_);
    batchPkPtrs_.resize(numInput);
    vector_size_t pos = 0;
    while (pos < numInput) {
      auto range = batchPkStorage_->keyRangeAt(pos, numInput - pos);
      for (vector_size_t i = 0; i < range.count; ++i) {
        batchPkPtrs_[pos + i] =
            range.data + static_cast<uint64_t>(i) * pkLayout_.width();
      }
      pos += range.count;
    }
    for (vector_size_t r = 0; r < numInput; ++r) {
      const uint64_t pkHash = hashPkRecord(batchPkPtrs_[r]);
      bool inserted = false;
      const uint32_t groupId =
          findOrCreateGroup(pkHash, batchPkPtrs_[r], inserted);
      processBatchEntry(groupId, r);
    }
  }

  // Phase 2: materialize ONLY winning pending rows.
  materializePending(input);

  batchIntSk64_ = nullptr;
  batchIntSk32_ = nullptr;
  batchStrSk_ = nullptr;
  if (useRadixPk()) {
    batchPkStorage_->clear();
    batchPkPtrs_.clear();
  }
  if (useRadixSk()) {
    batchSkStorage_->clear();
    batchSkPtrs_.clear();
  }

  maybeCompactArenas();

  if (abandonPartialEarly()) {
    abandonedPartial_ = true;
    owner_->addRuntimeStat("abandonedPartial", RuntimeCounter(1));
    updateEstimatedOutputRowSize();
    outputBatchSize_ = std::max<vector_size_t>(
        1, owner_->outputBatchRows(estimatedOutputRowSize_));
  }
}

void RadixDenseTopNRowNumber::materializePending(const RowVectorPtr& input) {
  pendingEntries_.clear();
  if (limit_ == 1) {
    pendingEntries_.reserve(dirtyGroups_.size());
    for (size_t i = 0; i < dirtyGroups_.size(); ++i) {
      const uint32_t groupId = dirtyGroups_[i];
      groupDirtyIdx_[groupId] = 0;
      const auto& entry = singleEntries_[groupId];
      if (entry.isPending()) {
        pendingEntries_.push_back(
            {groupId,
             0,
             static_cast<vector_size_t>(entry.skSlotOrVal),
             pendingOldSlots_[i]});
      }
    }
  } else {
    for (uint32_t groupId : dirtyGroups_) {
      groupDirtyIdx_[groupId] = 0;
      auto& heap = groupHeaps_[groupId];
      for (uint32_t i = 0; i < heap.size(); ++i) {
        if (heap[i].isPending()) {
          pendingEntries_.push_back(
              {groupId,
               i,
               static_cast<vector_size_t>(heap[i].skSlotOrVal),
               {kEmptyPayloadChunk, 0, 0, 0}});
        }
      }
    }
  }
  dirtyGroups_.clear();
  pendingOldSlots_.clear();

  if (pendingEntries_.empty()) {
    return;
  }

  // Materialize primary SK into permanent storage.
  if (useIntSk()) {
    for (const auto& p : pendingEntries_) {
      int64_t val = 0;
      bool isNull = false;
      readBatchIntSk(p.batchRow, val, isNull);
      auto& entry = (limit_ == 1) ? singleEntries_[p.groupId]
                                  : groupHeaps_[p.groupId][p.entryIdx];
      entry.skSlotOrVal = static_cast<uint64_t>(val);
      entry.setSkIsNull(isNull);
    }
  } else if (useStrSk()) {
    for (const auto& p : pendingEntries_) {
      StringView val;
      bool isNull = false;
      readBatchStrSk(p.batchRow, val, isNull);
      auto& entry = (limit_ == 1) ? singleEntries_[p.groupId]
                                  : groupHeaps_[p.groupId][p.entryIdx];
      storeStrSk(entry, val, isNull);
    }
  } else {
    for (const auto& p : pendingEntries_) {
      const uint32_t slot = permSkRecords_.allocate();
      copySkRecord(batchSkPtrs_[p.batchRow], permSkRecords_.at(slot));
      auto& entry = (limit_ == 1) ? singleEntries_[p.groupId]
                                  : groupHeaps_[p.groupId][p.entryIdx];
      entry.skSlotOrVal = slot;
      entry.setSkIsNull(false);
    }
  }

  if (!hasValue()) {
    for (const auto& p : pendingEntries_) {
      if (limit_ == 1 && p.oldSlot.chunk != kEmptyPayloadChunk) {
        const uint32_t oldBytes =
            p.oldSlot.cap > 0 ? p.oldSlot.cap : p.oldSlot.len;
        deadPayloadBytes_ += oldBytes;
        deadPayloadBytes_ -= payloadArena_.freeSlice(p.oldSlot.chunk, oldBytes);
        totalLivePayloadBytes_ -= p.oldSlot.len;
      }
      auto& entry = (limit_ == 1) ? singleEntries_[p.groupId]
                                  : groupHeaps_[p.groupId][p.entryIdx];
      entry.payloadChunk = kEmptyPayloadChunk;
      entry.payloadOffset = 0;
      entry.payloadLen = 0;
      entry.setPayloadCap(0);
    }
    return;
  }

  const auto numPending = static_cast<vector_size_t>(pendingEntries_.size());
  bool isIdentity = (numPending == input->size());
  if (isIdentity) {
    for (vector_size_t i = 0; i < numPending; ++i) {
      if (pendingEntries_[i].batchRow != i) {
        isIdentity = false;
        break;
      }
    }
  }

  std::vector<VectorPtr> valChildren;
  valChildren.reserve(valueChannels_.size());
  if (isIdentity) {
    for (auto ch : valueChannels_) {
      valChildren.push_back(BaseVector::loadedVectorShared(input->childAt(ch)));
    }
  } else {
    ensureBufferSize<vector_size_t>(pendingIndicesBuf_, numPending, pool_);
    auto* rawIdx = pendingIndicesBuf_->asMutable<vector_size_t>();
    for (vector_size_t i = 0; i < numPending; ++i) {
      rawIdx[i] = pendingEntries_[i].batchRow;
    }
    for (auto ch : valueChannels_) {
      valChildren.push_back(
          BaseVector::wrapInDictionary(
              nullptr,
              pendingIndicesBuf_,
              numPending,
              BaseVector::loadedVectorShared(input->childAt(ch))));
    }
  }

  auto valVec = std::make_shared<RowVector>(
      pool_, valueRowType_, nullptr, numPending, std::move(valChildren));
  row::DenseRow denseRow(valVec);
  const auto& rowSizes = denseRow.rowSizes();

  // Single scatter pass: reuse in-place when limit_ == 1 and newLen <= cap,
  // otherwise allocate with slack headroom for limit_ == 1.
  std::vector<uint8_t*> dstPtrs(numPending, nullptr);
  for (vector_size_t i = 0; i < numPending; ++i) {
    const auto newLen = static_cast<uint32_t>(rowSizes[i]);
    const auto& p = pendingEntries_[i];
    auto& entry = (limit_ == 1) ? singleEntries_[p.groupId]
                                : groupHeaps_[p.groupId][p.entryIdx];
    if (limit_ == 1 && p.oldSlot.chunk != kEmptyPayloadChunk && newLen > 0 &&
        newLen <= p.oldSlot.cap) {
      dstPtrs[i] = reinterpret_cast<uint8_t*>(
          payloadArena_.at(p.oldSlot.chunk, p.oldSlot.offset));
      totalLivePayloadBytes_ = totalLivePayloadBytes_ - p.oldSlot.len + newLen;
      entry.payloadChunk = p.oldSlot.chunk;
      entry.payloadOffset = p.oldSlot.offset;
      entry.payloadLen = newLen;
      entry.setPayloadCap(p.oldSlot.cap);
      continue;
    }

    if (limit_ == 1 && p.oldSlot.chunk != kEmptyPayloadChunk) {
      const uint32_t oldBytes =
          p.oldSlot.cap > 0 ? p.oldSlot.cap : p.oldSlot.len;
      deadPayloadBytes_ += oldBytes;
      deadPayloadBytes_ -= payloadArena_.freeSlice(p.oldSlot.chunk, oldBytes);
      totalLivePayloadBytes_ -= p.oldSlot.len;
    }
    if (newLen == 0) {
      entry.payloadChunk = kEmptyPayloadChunk;
      entry.payloadOffset = 0;
      entry.payloadLen = 0;
      entry.setPayloadCap(0);
      continue;
    }
    const bool overflowed =
        (limit_ == 1 && p.oldSlot.chunk != kEmptyPayloadChunk);
    const uint32_t allocCap = overflowed
        ? payloadAllocCap(newLen, limit_, kPayloadCapMask)
        : (newLen <= kPayloadCapMask ? newLen : 0);
    const uint32_t arenaBytes = allocCap > 0 ? allocCap : newLen;
    auto slice = payloadArena_.allocate(arenaBytes);
    dstPtrs[i] = reinterpret_cast<uint8_t*>(slice.ptr);
    entry.payloadChunk = slice.chunk;
    entry.payloadOffset = slice.offset;
    entry.payloadLen = newLen;
    entry.setPayloadCap(allocCap);
    totalLivePayloadBytes_ += newLen;
  }

  denseRow.serialize(
      folly::Range<uint8_t* const*>(dstPtrs.data(), dstPtrs.size()));
}

void RadixDenseTopNRowNumber::maybeCompactArenas() {
  const uint64_t maxCompactBytes = (pool_->availableReservation() * 3) / 4;
  if (payloadArena_.totalBytes() > kCompactMinBytes &&
      deadPayloadBytes_ * 3 > payloadArena_.totalBytes() &&
      totalLivePayloadBytes_ > 0 && totalLivePayloadBytes_ <= maxCompactBytes) {
    compactPayloadArena();
  }
  const bool skHasArena =
      useStrSk() || (useRadixSk() && skLayout_.isVariable());
  if (skHasArena && permSkArena_.totalBytes() > kCompactMinBytes &&
      deadSkBytes_ * 3 > permSkArena_.totalBytes() &&
      permSkArena_.totalBytes() > deadSkBytes_ &&
      (permSkArena_.totalBytes() - deadSkBytes_) <= maxCompactBytes) {
    compactSkArena();
  }
}

void RadixDenseTopNRowNumber::compactPayloadArena() {
  ByteArena newArena(pool_);
  auto relocate = [&](EntryRef& ref) {
    if (ref.isEmpty() || ref.isPending() || ref.payloadLen == 0 ||
        ref.payloadChunk == kEmptyPayloadChunk) {
      return;
    }
    const uint32_t allocCap =
        ref.payloadLen <= kPayloadCapMask ? ref.payloadLen : 0;
    const uint32_t arenaBytes = allocCap > 0 ? allocCap : ref.payloadLen;
    const char* src =
        payloadArena_.constAt(ref.payloadChunk, ref.payloadOffset);
    auto slice = newArena.allocate(arenaBytes);
    std::memcpy(slice.ptr, src, ref.payloadLen);
    ref.payloadChunk = slice.chunk;
    ref.payloadOffset = slice.offset;
    ref.setPayloadCap(allocCap);
  };

  if (limit_ == 1) {
    for (uint32_t g = 0; g < numGroups_; ++g) {
      relocate(singleEntries_[g]);
    }
  } else {
    for (uint32_t g = 0; g < numGroups_; ++g) {
      for (auto& ref : groupHeaps_[g]) {
        relocate(ref);
      }
    }
  }
  payloadArena_.swap(newArena);
  deadPayloadBytes_ = 0;
}

void RadixDenseTopNRowNumber::compactSkArena() {
  ByteArena newArena(pool_);
  if (useStrSk()) {
    auto relocate = [&](const EntryRef& ref) {
      if (ref.isEmpty() || ref.isPending() || ref.skIsNull() ||
          ref.skSlot() == kInvalidSlot) {
        return;
      }
      const StringView sv = loadStoredStrSk(ref);
      if (sv.isInline()) {
        return;
      }
      auto slice = newArena.allocate(static_cast<uint32_t>(sv.size()));
      std::memcpy(slice.ptr, sv.data(), sv.size());
      const StringView moved(slice.ptr, sv.size());
      std::memcpy(permSkRecords_.at(ref.skSlot()), &moved, sizeof(StringView));
    };
    if (limit_ == 1) {
      for (uint32_t g = 0; g < numGroups_; ++g) {
        relocate(singleEntries_[g]);
      }
    } else {
      for (uint32_t g = 0; g < numGroups_; ++g) {
        for (const auto& ref : groupHeaps_[g]) {
          relocate(ref);
        }
      }
    }
  } else {
    const auto heapOff = skLayout_.heapKeyOffset();
    auto relocate = [&](const EntryRef& ref) {
      if (ref.isEmpty() || ref.isPending() || ref.skSlot() == kInvalidSlot) {
        return;
      }
      char* rec = permSkRecords_.at(ref.skSlot());
      const auto totalSize =
          radixsort::loadUnaligned<uint64_t>(rec + *skLayout_.sizeOffset());
      const auto suffixLen = static_cast<uint32_t>(totalSize - heapOff);
      if (suffixLen == 0) {
        return;
      }
      const char* src =
          radixsort::loadCompactPointer(rec + *skLayout_.dataOffset());
      auto slice = newArena.allocate(suffixLen);
      std::memcpy(slice.ptr, src, suffixLen);
      radixsort::storeCompactPointer(rec + *skLayout_.dataOffset(), slice.ptr);
    };
    if (limit_ == 1) {
      for (uint32_t g = 0; g < numGroups_; ++g) {
        relocate(singleEntries_[g]);
      }
    } else {
      for (uint32_t g = 0; g < numGroups_; ++g) {
        for (const auto& ref : groupHeaps_[g]) {
          relocate(ref);
        }
      }
    }
  }
  permSkArena_.swap(newArena);
  deadSkBytes_ = 0;
}

uint64_t RadixDenseTopNRowNumber::estimateRehashBytes(
    uint32_t minGroups) const {
  if (bucketCapacity_ > 0 &&
      static_cast<uint64_t>(minGroups) * 10 <=
          static_cast<uint64_t>(bucketCapacity_) * 7) {
    return 0;
  }
  uint64_t nextBuckets =
      std::max<uint64_t>(64, static_cast<uint64_t>(bucketCapacity_) * 2);
  while (static_cast<uint64_t>(minGroups) * 10 > nextBuckets * 7) {
    nextBuckets *= 2;
  }
  return pool_->preferredSize(nextBuckets * sizeof(Bucket));
}

uint64_t RadixDenseTopNRowNumber::estimateVecGrowthBytes(
    uint32_t minGroups) const {
  uint64_t bytes = 0;
  if (useIntPk()) {
    if (minGroups > permIntPk_.capacity()) {
      const uint64_t nextCap =
          std::max<uint64_t>(minGroups, permIntPk_.capacity() * 2);
      bytes += pool_->preferredSize(nextCap * sizeof(int64_t));
    }
  } else if (useStrPk()) {
    if (minGroups > permStrPk_.capacity()) {
      const uint64_t nextCap =
          std::max<uint64_t>(minGroups, permStrPk_.capacity() * 2);
      bytes += pool_->preferredSize(nextCap * sizeof(StringView));
    }
    if (minGroups > permPkHashes_.capacity()) {
      const uint64_t nextCap =
          std::max<uint64_t>(minGroups, permPkHashes_.capacity() * 2);
      bytes += pool_->preferredSize(nextCap * sizeof(uint64_t));
    }
  } else if (minGroups > permPkHashes_.capacity()) {
    const uint64_t nextCap =
        std::max<uint64_t>(minGroups, permPkHashes_.capacity() * 2);
    bytes += pool_->preferredSize(nextCap * sizeof(uint64_t));
  }
  if (limit_ == 1) {
    if (minGroups > singleEntries_.capacity()) {
      const uint64_t nextCap =
          std::max<uint64_t>(minGroups, singleEntries_.capacity() * 2);
      bytes += pool_->preferredSize(nextCap * sizeof(EntryRef));
    }
  } else {
    if (minGroups > groupHeaps_.capacity()) {
      const uint64_t nextCap =
          std::max<uint64_t>(minGroups, groupHeaps_.capacity() * 2);
      bytes += pool_->preferredSize(nextCap * sizeof(GroupHeap));
    }
  }
  return bytes;
}

void RadixDenseTopNRowNumber::ensureInputFits(const RowVectorPtr& input) {
  if (!spillEnabled() || totalLiveRows_ == 0) {
    return;
  }
  if (testingTriggerSpill()) {
    spillCurrentState();
    return;
  }

  const uint64_t currentUsage = pool_->currentBytes();
  const uint64_t minReservationBytes =
      currentUsage * spillConfig_->minSpillableReservationPct / 100;
  const uint64_t availableReservationBytes = pool_->availableReservation();
  const uint64_t avgRowBytes =
      std::max<uint64_t>(16, currentUsage / totalLiveRows_);
  const uint64_t inputSize = static_cast<uint64_t>(input->size());
  const uint32_t minGroups = static_cast<uint32_t>(std::min<uint64_t>(
      std::numeric_limits<uint32_t>::max(),
      static_cast<uint64_t>(numGroups_) + inputSize));
  const uint64_t batchFlatBytes = input->estimateFlatSize();
  const uint64_t estInputBytes = std::max<uint64_t>(
      inputSize * avgRowBytes, batchFlatBytes + (batchFlatBytes >> 2));
  const uint64_t incrementBytes = estInputBytes +
      estimateRehashBytes(minGroups) + estimateVecGrowthBytes(minGroups) +
      (4u << 20);

  if (availableReservationBytes >= minReservationBytes &&
      availableReservationBytes >= incrementBytes) {
    return;
  }

  const auto targetIncrementBytes = static_cast<int64_t>(std::max<uint64_t>(
      incrementBytes * 2,
      currentUsage * spillConfig_->spillableReservationGrowthPct / 100));
  {
    Operator::ReclaimableSectionGuard guard(owner_);
    if (pool_->maybeReserve(targetIncrementBytes)) {
      return;
    }
  }
  if (totalLiveRows_ == 0) {
    return;
  }

  const uint64_t minNeeded = incrementBytes + (4u << 20);
  if (targetIncrementBytes > static_cast<int64_t>(minNeeded)) {
    Operator::ReclaimableSectionGuard guard(owner_);
    if (pool_->maybeReserve(static_cast<int64_t>(minNeeded))) {
      return;
    }
  }
  if (totalLiveRows_ == 0) {
    return;
  }
  spillCurrentState();
}

void RadixDenseTopNRowNumber::updateEstimatedOutputRowSize() {
  if (totalLiveRows_ == 0) {
    return;
  }
  uint64_t rowBytes = (totalLivePayloadBytes_ / totalLiveRows_);
  if (useIntPk()) {
    rowBytes += (pkMode_ == KeyMode::kBigInt) ? 8 : 4;
  } else if (useStrPk()) {
    rowBytes += sizeof(StringView) +
        permPkArena_.totalBytes() / std::max<uint32_t>(1, numGroups_);
  } else {
    rowBytes += permPkRecords_.width();
    if (pkLayout_.isVariable()) {
      rowBytes += permPkArena_.totalBytes() / std::max<uint32_t>(1, numGroups_);
    }
  }
  if (useIntSk()) {
    rowBytes += (skMode_ == KeyMode::kBigInt) ? 8 : 4;
  } else if (useStrSk()) {
    rowBytes += sizeof(StringView) + permSkArena_.totalBytes() / totalLiveRows_;
  } else {
    rowBytes += permSkRecords_.width();
    if (skLayout_.isVariable()) {
      rowBytes += permSkArena_.totalBytes() / totalLiveRows_;
    }
  }
  if (generateRowNumber_) {
    rowBytes += sizeof(int64_t);
  }
  const auto est = static_cast<int64_t>(std::max<uint64_t>(1, rowBytes));
  if (!estimatedOutputRowSize_.has_value() || est > *estimatedOutputRowSize_) {
    estimatedOutputRowSize_ = est;
  }
}

bool RadixDenseTopNRowNumber::abandonPartialEarly() const {
  if (generateRowNumber_ || hasSpilled_) {
    return false;
  }
  const auto numInput = owner_->stats_.rlock()->inputPositions;
  if (numInput < abandonPartialMinRows_) {
    return false;
  }
  return (100 * static_cast<int64_t>(totalLiveRows_) / numInput) >=
      abandonPartialMinPct_;
}

RadixDenseTopNRowNumber::SpillCodecState&
RadixDenseTopNRowNumber::ensureSpillCodecState() {
  if (spillCodecState_ == nullptr) {
    spillCodecState_ = std::make_unique<SpillCodecState>();
  }
  return *spillCodecState_;
}

void RadixDenseTopNRowNumber::spillCurrentState() {
  BOLT_CHECK(spillEnabled());
  if (totalLiveRows_ == 0) {
    return;
  }
  MicrosecondTimer totalTimer(&pendingSpillStats_.spillTotalTimeUs);
  ++pendingSpillStats_.spillRuns;
  updateEstimatedOutputRowSize();
  hasSpilled_ = true;

  if (useRadixPk() && pkCodec_->hasSpecialValues()) {
    pkCodec_->prepareSpecialComparators();
  }

  std::vector<uint32_t> sortedGroups(numGroups_);
  for (uint32_t g = 0; g < numGroups_; ++g) {
    sortedGroups[g] = g;
  }
  {
    MicrosecondTimer sortTimer(&pendingSpillStats_.spillSortTimeUs);
    std::sort(
        sortedGroups.begin(),
        sortedGroups.end(),
        [this](uint32_t lhs, uint32_t rhs) {
          return compareGroupPk(lhs, rhs) < 0;
        });
  }

  const std::string& spillDir = spillConfig_->getSpillDirPathCb();
  auto path = fmt::format(
      "{}/{}-RUN-{}.bin",
      spillDir,
      spillConfig_->fileNamePrefix,
      nextFileSeq_++);
  auto& codecState = ensureSpillCodecState();
  SpillRunWriter writer(
      std::move(path),
      *spillConfig_,
      pendingSpillStats_,
      sharedCompBuf_,
      codecState);

  const uint32_t pkInlineLen = spillPkInlineLen();
  const bool pkVar = spillPkVar();
  const uint32_t skInlineLen = spillSkInlineLen();
  const bool skVar = spillSkVar();
  const bool withValue = hasValue();

  auto writeEntry = [&](uint32_t groupId, const EntryRef& ref) {
    if (ref.isEmpty()) {
      return;
    }
    char intPkBuf[9];
    char strPkFlag = 0;
    const char* pkRec = nullptr;
    uint32_t pkSuffixLen = 0;
    const char* pkSuffix = nullptr;
    if (useIntPk()) {
      const bool isNull = (groupId == nullGroupId_);
      const int64_t val = isNull ? 0 : permIntPk_[groupId];
      packIntKey(val, isNull, intPkBuf);
      pkRec = intPkBuf;
    } else if (useStrPk()) {
      const bool isNull = (groupId == nullGroupId_);
      strPkFlag = isNull ? 1 : 0;
      pkRec = &strPkFlag;
      if (!isNull) {
        const auto& sv = permStrPk_[groupId];
        pkSuffixLen = static_cast<uint32_t>(sv.size());
        pkSuffix = pkSuffixLen > 0 ? sv.data() : nullptr;
      }
    } else {
      pkRec = permPkRecords_.constAt(groupId);
      if (pkVar) {
        pkSuffixLen = static_cast<uint32_t>(
            radixsort::loadUnaligned<uint64_t>(
                pkRec + *pkLayout_.sizeOffset()) -
            pkLayout_.heapKeyOffset());
        pkSuffix =
            radixsort::loadCompactPointer(pkRec + *pkLayout_.dataOffset());
      }
    }

    char intSkBuf[9];
    char strSkFlag = 0;
    StringView storedSkStr;
    const char* skRec = nullptr;
    uint32_t skSuffixLen = 0;
    const char* skSuffix = nullptr;
    if (useIntSk()) {
      packIntKey(ref.intSkVal(), ref.skIsNull(), intSkBuf);
      skRec = intSkBuf;
    } else if (useStrSk()) {
      const bool isNull = ref.skIsNull();
      strSkFlag = isNull ? 1 : 0;
      skRec = &strSkFlag;
      if (!isNull) {
        storedSkStr = loadStoredStrSk(ref);
        skSuffixLen = static_cast<uint32_t>(storedSkStr.size());
        skSuffix = skSuffixLen > 0 ? storedSkStr.data() : nullptr;
      }
    } else {
      skRec = permSkRecords_.constAt(ref.skSlot());
      if (skVar) {
        skSuffixLen = static_cast<uint32_t>(
            radixsort::loadUnaligned<uint64_t>(
                skRec + *skLayout_.sizeOffset()) -
            skLayout_.heapKeyOffset());
        skSuffix =
            radixsort::loadCompactPointer(skRec + *skLayout_.dataOffset());
      }
    }

    const char* payBytes = (withValue && ref.payloadLen > 0 &&
                            ref.payloadChunk != kEmptyPayloadChunk)
        ? payloadArena_.constAt(ref.payloadChunk, ref.payloadOffset)
        : nullptr;

    writer.appendRecord(
        pkRec,
        pkInlineLen,
        pkVar,
        pkSuffixLen,
        pkSuffix,
        skRec,
        skInlineLen,
        skVar,
        skSuffixLen,
        skSuffix,
        withValue,
        ref.payloadLen,
        payBytes);
  };

  auto heapLess = [this](const EntryRef& lhs, const EntryRef& rhs) {
    return compareMaterializedEntries(lhs, rhs) < 0;
  };

  if (limit_ == 1) {
    for (uint32_t g : sortedGroups) {
      writeEntry(g, singleEntries_[g]);
    }
  } else {
    for (uint32_t g : sortedGroups) {
      auto& heap = groupHeaps_[g];
      if (heap.size() > 1) {
        std::sort_heap(heap.begin(), heap.end(), heapLess);
      }
      for (const auto& ref : heap) {
        writeEntry(g, ref);
      }
    }
  }

  if (auto meta = writer.finish()) {
    ++pendingSpillStats_.spilledPartitions;
    spilledRuns_.push_back(std::move(*meta));
  }
  std::vector<char>().swap(sharedCompBuf_);
  clearInMemoryState(true);
}

int32_t RadixDenseTopNRowNumber::compareReaderPk(
    const SpillRunReader& lhs,
    const SpillRunReader& rhs) const {
  if (useIntPk()) {
    return compareIntPk(lhs.pkIntVal, lhs.pkIsNull, rhs.pkIntVal, rhs.pkIsNull);
  }
  if (useStrPk()) {
    return compareStrPk(lhs.pkStr, lhs.pkIsNull, rhs.pkStr, rhs.pkIsNull);
  }
  return compareRadixPk(lhs.pkRec, rhs.pkRec);
}

int32_t RadixDenseTopNRowNumber::compareReaderSk(
    const SpillRunReader& lhs,
    const SpillRunReader& rhs) const {
  if (useIntSk()) {
    return comparePrimaryIntSk(
        lhs.skIntVal, lhs.skIsNull, rhs.skIntVal, rhs.skIsNull);
  }
  if (useStrSk()) {
    return comparePrimaryStrSk(
        lhs.skStr, lhs.skIsNull, rhs.skStr, rhs.skIsNull);
  }
  return comparePrimarySk(lhs.skRec, rhs.skRec);
}

bool RadixDenseTopNRowNumber::readerEqualsCurPk(
    const SpillRunReader& reader,
    bool curPkIsNull,
    int64_t curIntPk,
    const std::string& curStrPk,
    const std::array<char, 32>& curRadixPkInline,
    const std::string& curRadixPkSuffix) const {
  if (useIntPk()) {
    return compareIntPk(
               reader.pkIntVal, reader.pkIsNull, curIntPk, curPkIsNull) == 0;
  }
  if (useStrPk()) {
    return compareStrPk(
               reader.pkStr,
               reader.pkIsNull,
               StringView(curStrPk.data(), curStrPk.size()),
               curPkIsNull) == 0;
  }
  if (!pkLayout_.isVariable()) {
    return compareRadixPk(reader.pkRec, curRadixPkInline.data()) == 0;
  }
  alignas(8) char curRec[32];
  std::memcpy(curRec, curRadixPkInline.data(), pkLayout_.inlineCapacity());
  std::memset(
      curRec + pkLayout_.inlineCapacity(),
      0,
      pkLayout_.width() - pkLayout_.inlineCapacity());
  radixsort::storeUnaligned<uint64_t>(
      curRec + *pkLayout_.sizeOffset(),
      pkLayout_.heapKeyOffset() + curRadixPkSuffix.size());
  radixsort::storeCompactPointer(
      curRec + *pkLayout_.dataOffset(),
      curRadixPkSuffix.empty() ? nullptr : curRadixPkSuffix.data());
  return compareRadixPk(reader.pkRec, curRec) == 0;
}

void RadixDenseTopNRowNumber::setCurPkFromReader(
    const SpillRunReader& reader,
    bool& curPkIsNull,
    int64_t& curIntPk,
    std::string& curStrPk,
    std::array<char, 32>& curRadixPkInline,
    std::string& curRadixPkSuffix) const {
  if (useIntPk()) {
    curPkIsNull = reader.pkIsNull;
    curIntPk = reader.pkIntVal;
  } else if (useStrPk()) {
    curPkIsNull = reader.pkIsNull;
    if (reader.pkIsNull || reader.pkStr.size() == 0) {
      curStrPk.clear();
    } else {
      curStrPk.assign(reader.pkStr.data(), reader.pkStr.size());
    }
  } else {
    curPkIsNull = false;
    const uint32_t inlineLen = spillPkInlineLen();
    std::memcpy(curRadixPkInline.data(), reader.pkInline, inlineLen);
    if (pkLayout_.isVariable()) {
      if (reader.pkSuffixLen > 0) {
        curRadixPkSuffix.assign(reader.pkSuffix, reader.pkSuffixLen);
      } else {
        curRadixPkSuffix.clear();
      }
    }
  }
}

void RadixDenseTopNRowNumber::flushSpillStats() {
  if (!noMoreInput_ || pendingSpillStats_.spillRuns == 0) {
    return;
  }
  owner_->recordSpillStats(pendingSpillStats_);
  pendingSpillStats_ = common::SpillStats{};
}

void RadixDenseTopNRowNumber::flushSpillReadStats() {
  if (pendingSpillReadStats_.spillReadTimeUs == 0 &&
      pendingSpillReadStats_.spillDecompressTimeUs == 0 &&
      pendingSpillReadStats_.spillReadIOTimeUs == 0) {
    return;
  }
  owner_->recordSpillReadStats(pendingSpillReadStats_);
  pendingSpillReadStats_ = common::SpillReadStats{};
}

void RadixDenseTopNRowNumber::spillRemainingOutput() {
  BOLT_CHECK(spillEnabled());
  if (totalLiveRows_ == 0 || emitGroupIdx_ >= numGroups_) {
    return;
  }
  {
    MicrosecondTimer totalTimer(&pendingSpillStats_.spillTotalTimeUs);
    ++pendingSpillStats_.spillRuns;
    updateEstimatedOutputRowSize();

    const std::string& spillDir = spillConfig_->getSpillDirPathCb();
    const auto path = fmt::format(
        "{}/{}-OUT-{}.bin",
        spillDir,
        spillConfig_->fileNamePrefix,
        nextFileSeq_++);

    const uint32_t pkInlineLen = spillPkInlineLen();
    const bool pkVar = spillPkVar();
    const uint32_t skInlineLen = spillSkInlineLen();
    const bool skVar = spillSkVar();
    const bool withValue = hasValue();

    std::unique_ptr<WriteFile> file;
    bool fileCreated = false;
    bool finished = false;
    auto cleanupGuard = folly::makeGuard([&]() {
      if (!finished && fileCreated) {
        file.reset();
        removeSpillFileNoThrow(path);
      }
    });

    auto& codecState = ensureSpillCodecState();
    std::vector<char> rawBuf;
    uint32_t recordCount = 0;
    uint64_t totalRows = 0;

    auto flushBlock = [&]() {
      if (recordCount == 0) {
        return;
      }
      const size_t rawSizeSz = rawBuf.size() - sizeof(SpillBlockHeader);
      BOLT_CHECK_LE(
          rawSizeSz, static_cast<size_t>(std::numeric_limits<int32_t>::max()));
      const auto rawSize = static_cast<uint32_t>(rawSizeSz);
      const char* rawData = rawBuf.data() + sizeof(SpillBlockHeader);
      pendingSpillStats_.spilledInputBytes += rawSize;

      char* framePtr = rawBuf.data();
      uint32_t storedSize = rawSize;
      uint32_t flags = 0;
      if (spillConfig_->compressionKind != common::CompressionKind_NONE) {
        MicrosecondTimer flushTimer(&pendingSpillStats_.spillFlushTimeUs);
        const int32_t bound =
            spillCompressionBound(spillConfig_->compressionKind, rawSize);
        if (bound > 0) {
          const size_t compCap =
              sizeof(SpillBlockHeader) + static_cast<size_t>(bound);
          if (sharedCompBuf_.size() < compCap) {
            sharedCompBuf_.resize(compCap);
          }
          const int32_t compSize = codecState.compress(
              spillConfig_->compressionKind,
              rawData,
              static_cast<int32_t>(rawSize),
              sharedCompBuf_.data() + sizeof(SpillBlockHeader),
              bound);
          if (compSize > 0 && static_cast<uint32_t>(compSize) < rawSize) {
            framePtr = sharedCompBuf_.data();
            storedSize = static_cast<uint32_t>(compSize);
            flags = kSpillFlagCompressed;
          }
        }
      }

      SpillBlockHeader header{storedSize, rawSize, recordCount, flags};
      std::memcpy(framePtr, &header, sizeof(header));
      const uint64_t writtenBytes = sizeof(SpillBlockHeader) + storedSize;
      if (spillConfig_->updateAndCheckSpillLimitCb) {
        spillConfig_->updateAndCheckSpillLimitCb(writtenBytes);
      }
      {
        MicrosecondTimer writeTimer(&pendingSpillStats_.spillWriteTimeUs);
        if (!file) {
          auto fs = filesystems::getFileSystem(path, nullptr);
          filesystems::FileOptions options;
          if (!spillConfig_->fileCreateConfig.empty()) {
            options.values.emplace(
                filesystems::FileOptions::kFileCreateConfig.str(),
                spillConfig_->fileCreateConfig);
          }
          options.shouldCreateParentDirectories = true;
          file = fs->openFileForWrite(path, options);
          fileCreated = true;
          ++pendingSpillStats_.spilledFiles;
        }
        file->append(std::string_view(framePtr, writtenBytes));
        ++pendingSpillStats_.spillWrites;
      }
      pendingSpillStats_.spilledBytes += writtenBytes;
      pendingSpillStats_.spilledRows += recordCount;
      rawBuf.resize(sizeof(SpillBlockHeader));
      recordCount = 0;
    };

    auto appendEntry = [&](uint32_t groupId,
                           const EntryRef& ref,
                           int32_t rank) {
      if (ref.isEmpty()) {
        return;
      }
      char intPkBuf[9];
      char strPkFlag = 0;
      const char* pkRec = nullptr;
      uint32_t pkSuffixLen = 0;
      const char* pkSuffix = nullptr;
      if (useIntPk()) {
        const bool isNull = (groupId == nullGroupId_);
        packIntKey(isNull ? 0 : permIntPk_[groupId], isNull, intPkBuf);
        pkRec = intPkBuf;
      } else if (useStrPk()) {
        const bool isNull = (groupId == nullGroupId_);
        strPkFlag = isNull ? 1 : 0;
        pkRec = &strPkFlag;
        if (!isNull) {
          const auto& sv = permStrPk_[groupId];
          pkSuffixLen = static_cast<uint32_t>(sv.size());
          pkSuffix = pkSuffixLen > 0 ? sv.data() : nullptr;
        }
      } else {
        pkRec = permPkRecords_.constAt(groupId);
        if (pkVar) {
          pkSuffixLen = static_cast<uint32_t>(
              radixsort::loadUnaligned<uint64_t>(
                  pkRec + *pkLayout_.sizeOffset()) -
              pkLayout_.heapKeyOffset());
          pkSuffix =
              radixsort::loadCompactPointer(pkRec + *pkLayout_.dataOffset());
        }
      }

      char intSkBuf[9];
      char strSkFlag = 0;
      StringView storedSkStr;
      const char* skRec = nullptr;
      uint32_t skSuffixLen = 0;
      const char* skSuffix = nullptr;
      if (useIntSk()) {
        packIntKey(ref.intSkVal(), ref.skIsNull(), intSkBuf);
        skRec = intSkBuf;
      } else if (useStrSk()) {
        const bool isNull = ref.skIsNull();
        strSkFlag = isNull ? 1 : 0;
        skRec = &strSkFlag;
        if (!isNull) {
          storedSkStr = loadStoredStrSk(ref);
          skSuffixLen = static_cast<uint32_t>(storedSkStr.size());
          skSuffix = skSuffixLen > 0 ? storedSkStr.data() : nullptr;
        }
      } else {
        skRec = permSkRecords_.constAt(ref.skSlot());
        if (skVar) {
          skSuffixLen = static_cast<uint32_t>(
              radixsort::loadUnaligned<uint64_t>(
                  skRec + *skLayout_.sizeOffset()) -
              skLayout_.heapKeyOffset());
          skSuffix =
              radixsort::loadCompactPointer(skRec + *skLayout_.dataOffset());
        }
      }

      const char* payBytes = (withValue && ref.payloadLen > 0 &&
                              ref.payloadChunk != kEmptyPayloadChunk)
          ? payloadArena_.constAt(ref.payloadChunk, ref.payloadOffset)
          : nullptr;

      const uint64_t recBytes = sizeof(int32_t) + pkInlineLen +
          (pkVar ? sizeof(uint32_t) + pkSuffixLen : 0) + skInlineLen +
          (skVar ? sizeof(uint32_t) + skSuffixLen : 0) +
          (withValue ? sizeof(uint32_t) + ref.payloadLen : 0);
      if (recordCount > 0 &&
          (rawBuf.size() - sizeof(SpillBlockHeader)) + recBytes >
              kDefaultSpillBlockBytes) {
        flushBlock();
      }
      const size_t oldSize =
          (recordCount == 0) ? sizeof(SpillBlockHeader) : rawBuf.size();
      reserveRawBufGeometric(
          rawBuf,
          oldSize + recBytes,
          kDefaultSpillBlockBytes + sizeof(SpillBlockHeader));
      rawBuf.resize(oldSize + recBytes);
      char* dst = rawBuf.data() + oldSize;
      writeValueAdvance(dst, rank);
      writeBytesAdvance(dst, pkRec, pkInlineLen);
      if (pkVar) {
        writeValueAdvance(dst, pkSuffixLen);
        writeBytesAdvance(dst, pkSuffix, pkSuffixLen);
      }
      writeBytesAdvance(dst, skRec, skInlineLen);
      if (skVar) {
        writeValueAdvance(dst, skSuffixLen);
        writeBytesAdvance(dst, skSuffix, skSuffixLen);
      }
      if (withValue) {
        writeValueAdvance(dst, ref.payloadLen);
        writeBytesAdvance(dst, payBytes, ref.payloadLen);
      }
      ++recordCount;
      ++totalRows;
    };

    auto heapLess = [this](const EntryRef& lhs, const EntryRef& rhs) {
      return compareMaterializedEntries(lhs, rhs) < 0;
    };

    for (uint32_t g = emitGroupIdx_; g < numGroups_; ++g) {
      if (limit_ == 1) {
        appendEntry(g, singleEntries_[g], 1);
      } else {
        auto& heap = groupHeaps_[g];
        const uint32_t startIdx = (g == emitGroupIdx_) ? emitEntryIdx_ : 0;
        if (startIdx == 0 && heap.size() > 1) {
          std::sort_heap(heap.begin(), heap.end(), heapLess);
        }
        for (uint32_t i = startIdx; i < heap.size(); ++i) {
          appendEntry(g, heap[i], static_cast<int32_t>(i + 1));
        }
      }
    }

    flushBlock();
    std::vector<char>().swap(sharedCompBuf_);
    finished = true;
    if (fileCreated) {
      file->close();
      file.reset();
      ++pendingSpillStats_.spilledPartitions;
      spilledOutputFiles_.push_back(
          SpillFileMeta{path, totalRows, spillConfig_->compressionKind});
    }
    clearInMemoryState(true);
  }
  flushSpillStats();
}

bool RadixDenseTopNRowNumber::hasSpilledOutput() const {
  return outputReader_ != nullptr || !spilledOutputFiles_.empty();
}

void RadixDenseTopNRowNumber::writeIntColumnOutput(
    VectorPtr& outChild,
    KeyMode mode,
    const std::vector<int64_t>& vals,
    const std::vector<uint8_t>& nulls,
    vector_size_t count) {
  if (mode == KeyMode::kBigInt) {
    auto* flat = outChild->as<FlatVector<int64_t>>();
    auto* raw = flat->mutableRawValues();
    for (vector_size_t i = 0; i < count; ++i) {
      if (nulls[i]) {
        flat->setNull(i, true);
      } else {
        raw[i] = vals[i];
      }
    }
  } else {
    auto* flat = outChild->as<FlatVector<int32_t>>();
    auto* raw = flat->mutableRawValues();
    for (vector_size_t i = 0; i < count; ++i) {
      if (nulls[i]) {
        flat->setNull(i, true);
      } else {
        raw[i] = static_cast<int32_t>(vals[i]);
      }
    }
  }
}

void RadixDenseTopNRowNumber::writeStringColumnOutput(
    VectorPtr& outChild,
    const std::vector<StringView>& vals,
    const std::vector<uint8_t>& nulls,
    vector_size_t count) {
  auto* flat = outChild->as<FlatVector<StringView>>();
  auto* rawValues = flat->mutableRawValues();
  size_t remainingBytes = 0;
  for (vector_size_t i = 0; i < count; ++i) {
    if (!nulls[i] && vals[i].size() > StringView::kInlineSize) {
      remainingBytes += vals[i].size();
    }
  }
  constexpr size_t kMaxStringChunk =
      (256 * 1024) - static_cast<size_t>(AlignedBuffer::kPaddedSize);
  char* heap = nullptr;
  size_t heapRemaining = 0;
  for (vector_size_t i = 0; i < count; ++i) {
    if (nulls[i]) {
      flat->setNull(i, true);
      continue;
    }
    const auto len = vals[i].size();
    if (len <= StringView::kInlineSize) {
      rawValues[i] = len == 0 ? StringView() : StringView(vals[i].data(), len);
    } else {
      if (heapRemaining < len) {
        const size_t alloc = len > kMaxStringChunk
            ? len
            : std::min(remainingBytes, kMaxStringChunk);
        heap = flat->getRawStringBufferWithSpace(alloc, /*exactSize=*/true);
        heapRemaining = alloc;
      }
      std::memcpy(heap, vals[i].data(), len);
      rawValues[i] = StringView(heap, len);
      heap += len;
      heapRemaining -= len;
      remainingBytes -= len;
    }
  }
}

RowVectorPtr RadixDenseTopNRowNumber::getOutputFromSpilledOutput() {
  const uint32_t pkInlineLen = spillPkInlineLen();
  const bool pkVar = spillPkVar();
  const uint32_t skInlineLen = spillSkInlineLen();
  const bool skVar = spillSkVar();
  const bool withValue = hasValue();

  struct alignas(8) KeyRecBuf {
    char data[32];
  };
  std::vector<KeyRecBuf> tmpPkRecs;
  std::vector<KeyRecBuf> tmpSkRecs;
  if (useRadixPk() && pkVar) {
    tmpPkRecs.resize(outputBatchSize_);
  }
  if (useRadixSk() && skVar) {
    tmpSkRecs.resize(outputBatchSize_);
  }
  std::vector<std::vector<char>> heldBlocks;

  emitPkPtrs_.clear();
  emitSkPtrs_.clear();
  emitIntPkVals_.clear();
  emitIntPkNulls_.clear();
  emitStrPkVals_.clear();
  emitStrPkNulls_.clear();
  emitIntSkVals_.clear();
  emitIntSkNulls_.clear();
  emitStrSkVals_.clear();
  emitStrSkNulls_.clear();
  emitValueViews_.clear();
  if (useIntPk()) {
    emitIntPkVals_.reserve(outputBatchSize_);
    emitIntPkNulls_.reserve(outputBatchSize_);
  } else if (useStrPk()) {
    emitStrPkVals_.reserve(outputBatchSize_);
    emitStrPkNulls_.reserve(outputBatchSize_);
  } else {
    emitPkPtrs_.reserve(outputBatchSize_);
  }
  if (useIntSk()) {
    emitIntSkVals_.reserve(outputBatchSize_);
    emitIntSkNulls_.reserve(outputBatchSize_);
  } else if (useStrSk()) {
    emitStrSkVals_.reserve(outputBatchSize_);
    emitStrSkNulls_.reserve(outputBatchSize_);
  } else {
    emitSkPtrs_.reserve(outputBatchSize_);
  }
  if (withValue) {
    emitValueViews_.reserve(outputBatchSize_);
  }
  std::vector<int32_t> rowRanks;
  if (generateRowNumber_) {
    rowRanks.reserve(outputBatchSize_);
  }

  vector_size_t batchCount = 0;
  while (batchCount < outputBatchSize_) {
    if (outputReader_ == nullptr) {
      if (spilledOutputFiles_.empty()) {
        break;
      }
      auto reader = std::make_unique<SpilledOutputReader>();
      reader->meta = std::move(spilledOutputFiles_.front());
      spilledOutputFiles_.erase(spilledOutputFiles_.begin());
      auto fs = filesystems::getFileSystem(reader->meta.path, nullptr);
      reader->file = fs->openFileForRead(reader->meta.path);
      reader->fileSize = reader->file->size();
      outputReader_ = std::move(reader);
    }

    if (outputReader_->blockRemaining == 0) {
      if (outputReader_->fileOffset >= outputReader_->fileSize) {
        if (batchCount > 0 && !outputReader_->rawBuf.empty()) {
          heldBlocks.push_back(std::move(outputReader_->rawBuf));
        }
        outputReader_.reset();
        continue;
      }
      if (batchCount > 0 && !outputReader_->rawBuf.empty()) {
        heldBlocks.push_back(std::move(outputReader_->rawBuf));
      }
      MicrosecondTimer readTimer(&pendingSpillReadStats_.spillReadTimeUs);
      SpillBlockHeader header;
      {
        MicrosecondTimer ioTimer(&pendingSpillReadStats_.spillReadIOTimeUs);
        outputReader_->file->pread(
            outputReader_->fileOffset, sizeof(header), &header);
      }
      outputReader_->fileOffset += sizeof(header);
      if (outputReader_->rawBuf.size() < header.rawSize) {
        outputReader_->rawBuf.resize(header.rawSize);
      }
      if (header.flags & kSpillFlagCompressed) {
        if (outputReader_->compBuf.size() < header.storedSize) {
          outputReader_->compBuf.resize(header.storedSize);
        }
        {
          MicrosecondTimer ioTimer(&pendingSpillReadStats_.spillReadIOTimeUs);
          outputReader_->file->pread(
              outputReader_->fileOffset,
              header.storedSize,
              outputReader_->compBuf.data());
        }
        {
          MicrosecondTimer decompTimer(
              &pendingSpillReadStats_.spillDecompressTimeUs);
          ensureSpillCodecState().decompress(
              outputReader_->meta.compressionKind,
              outputReader_->compBuf.data(),
              static_cast<int32_t>(header.storedSize),
              outputReader_->rawBuf.data(),
              static_cast<int32_t>(header.rawSize));
        }
      } else {
        MicrosecondTimer ioTimer(&pendingSpillReadStats_.spillReadIOTimeUs);
        outputReader_->file->pread(
            outputReader_->fileOffset,
            header.rawSize,
            outputReader_->rawBuf.data());
      }
      outputReader_->fileOffset += header.storedSize;
      outputReader_->blockCur = outputReader_->rawBuf.data();
      outputReader_->blockEnd = outputReader_->blockCur + header.rawSize;
      outputReader_->blockRemaining = header.recordCount;
    }

    const auto take = static_cast<vector_size_t>(std::min<uint64_t>(
        outputBatchSize_ - batchCount, outputReader_->blockRemaining));
    if (take == 0) {
      if (batchCount > 0 && !outputReader_->rawBuf.empty()) {
        heldBlocks.push_back(std::move(outputReader_->rawBuf));
      }
      outputReader_.reset();
      continue;
    }

    for (vector_size_t i = 0; i < take; ++i) {
      const auto rowIdx = static_cast<size_t>(batchCount);
      const int32_t rank =
          readValue<int32_t>(outputReader_->blockCur, outputReader_->blockEnd);
      const char* pkInline = readBytes(
          outputReader_->blockCur, outputReader_->blockEnd, pkInlineLen);
      if (useIntPk()) {
        int64_t pkVal = 0;
        bool pkNull = false;
        unpackIntKey(pkInline, pkVal, pkNull);
        emitIntPkVals_.push_back(pkVal);
        emitIntPkNulls_.push_back(pkNull ? 1 : 0);
      } else if (useStrPk()) {
        const bool pkNull = (pkInline[0] != 0);
        const uint32_t pkSuffixLen = readValue<uint32_t>(
            outputReader_->blockCur, outputReader_->blockEnd);
        const char* pkSuffix = readBytes(
            outputReader_->blockCur, outputReader_->blockEnd, pkSuffixLen);
        emitStrPkNulls_.push_back(pkNull ? 1 : 0);
        emitStrPkVals_.push_back(
            (pkNull || pkSuffixLen == 0) ? StringView()
                                         : StringView(pkSuffix, pkSuffixLen));
      } else if (pkVar) {
        const uint32_t pkSuffixLen = readValue<uint32_t>(
            outputReader_->blockCur, outputReader_->blockEnd);
        const char* pkSuffix = readBytes(
            outputReader_->blockCur, outputReader_->blockEnd, pkSuffixLen);
        char* dst = tmpPkRecs[rowIdx].data;
        std::memcpy(dst, pkInline, pkInlineLen);
        std::memset(dst + pkInlineLen, 0, pkLayout_.width() - pkInlineLen);
        radixsort::storeUnaligned<uint64_t>(
            dst + *pkLayout_.sizeOffset(),
            pkLayout_.heapKeyOffset() + pkSuffixLen);
        radixsort::storeCompactPointer(dst + *pkLayout_.dataOffset(), pkSuffix);
        emitPkPtrs_.push_back(dst);
      } else {
        emitPkPtrs_.push_back(pkInline);
      }

      const char* skInline = readBytes(
          outputReader_->blockCur, outputReader_->blockEnd, skInlineLen);
      if (useIntSk()) {
        int64_t skVal = 0;
        bool skNull = false;
        unpackIntKey(skInline, skVal, skNull);
        emitIntSkVals_.push_back(skVal);
        emitIntSkNulls_.push_back(skNull ? 1 : 0);
      } else if (useStrSk()) {
        const bool skNull = (skInline[0] != 0);
        const uint32_t skSuffixLen = readValue<uint32_t>(
            outputReader_->blockCur, outputReader_->blockEnd);
        const char* skSuffix = readBytes(
            outputReader_->blockCur, outputReader_->blockEnd, skSuffixLen);
        emitStrSkNulls_.push_back(skNull ? 1 : 0);
        emitStrSkVals_.push_back(
            (skNull || skSuffixLen == 0) ? StringView()
                                         : StringView(skSuffix, skSuffixLen));
      } else if (skVar) {
        const uint32_t skSuffixLen = readValue<uint32_t>(
            outputReader_->blockCur, outputReader_->blockEnd);
        const char* skSuffix = readBytes(
            outputReader_->blockCur, outputReader_->blockEnd, skSuffixLen);
        char* dst = tmpSkRecs[rowIdx].data;
        std::memcpy(dst, skInline, skInlineLen);
        std::memset(dst + skInlineLen, 0, skLayout_.width() - skInlineLen);
        radixsort::storeUnaligned<uint64_t>(
            dst + *skLayout_.sizeOffset(),
            skLayout_.heapKeyOffset() + skSuffixLen);
        radixsort::storeCompactPointer(dst + *skLayout_.dataOffset(), skSuffix);
        emitSkPtrs_.push_back(dst);
      } else {
        emitSkPtrs_.push_back(skInline);
      }

      if (withValue) {
        const uint32_t payloadLen = readValue<uint32_t>(
            outputReader_->blockCur, outputReader_->blockEnd);
        const char* payBytes = readBytes(
            outputReader_->blockCur, outputReader_->blockEnd, payloadLen);
        if (payloadLen > 0) {
          emitValueViews_.emplace_back(payBytes, payloadLen);
        } else {
          emitValueViews_.emplace_back();
        }
      }
      if (generateRowNumber_) {
        rowRanks.push_back(rank);
      }
      ++batchCount;
    }
    outputReader_->blockRemaining -= take;
  }

  if (batchCount == 0) {
    return nullptr;
  }

  const auto& outputType = owner_->outputType_;
  std::vector<VectorPtr> outChildren(outputType->size());
  for (auto ch : pkOutputChannels_) {
    outChildren[ch] =
        BaseVector::create(outputType->childAt(ch), batchCount, pool_);
  }
  for (auto ch : skOutputChannels_) {
    outChildren[ch] =
        BaseVector::create(outputType->childAt(ch), batchCount, pool_);
  }
  if (generateRowNumber_) {
    outChildren.back() = BaseVector::create(
        outputType->childAt(outputType->size() - 1), batchCount, pool_);
  }
  auto output = std::make_shared<RowVector>(
      pool_, outputType, nullptr, batchCount, std::move(outChildren));

  if (useIntPk()) {
    writeIntColumnOutput(
        output->childAt(pkOutputChannels_[0]),
        pkMode_,
        emitIntPkVals_,
        emitIntPkNulls_,
        batchCount);
  } else if (useStrPk()) {
    writeStringColumnOutput(
        output->childAt(pkOutputChannels_[0]),
        emitStrPkVals_,
        emitStrPkNulls_,
        batchCount);
  } else {
    decodeKeyBatch(
        *pkCodec_,
        pkLayout_,
        pkOutputChannels_,
        pkDecodedMask_,
        pkMayHaveNulls_,
        emitPkPtrs_,
        *output,
        pkViewsBuf_,
        pkInlineBuf_,
        pkCursorBuf_);
  }

  if (useIntSk()) {
    writeIntColumnOutput(
        output->childAt(skOutputChannels_[0]),
        skMode_,
        emitIntSkVals_,
        emitIntSkNulls_,
        batchCount);
  } else if (useStrSk()) {
    writeStringColumnOutput(
        output->childAt(skOutputChannels_[0]),
        emitStrSkVals_,
        emitStrSkNulls_,
        batchCount);
  } else {
    decodeKeyBatch(
        *skCodec_,
        skLayout_,
        skOutputChannels_,
        skDecodedMask_,
        skMayHaveNulls_,
        emitSkPtrs_,
        *output,
        skViewsBuf_,
        skInlineBuf_,
        skCursorBuf_);
  }

  if (withValue) {
    auto decodedValue =
        row::DenseRow::deserialize(emitValueViews_, valueRowType_, pool_);
    for (size_t i = 0; i < valueOutputChannels_.size(); ++i) {
      output->childAt(valueOutputChannels_[i]) = decodedValue->childAt(i);
    }
  }

  if (generateRowNumber_) {
    using RowNumber = std::
        conditional_t<::bytedance::bolt::kSparkCompatible, int32_t, int64_t>;
    auto* rn = output->children().back()->as<FlatVector<RowNumber>>();
    rn->resize(batchCount);
    for (vector_size_t i = 0; i < batchCount; ++i) {
      rn->set(i, rowRanks[i]);
    }
  }

  if (outputReader_ != nullptr && outputReader_->blockRemaining == 0 &&
      outputReader_->fileOffset >= outputReader_->fileSize) {
    outputReader_.reset();
    if (spilledOutputFiles_.empty()) {
      flushSpillReadStats();
    }
  }

  return output;
}

void RadixDenseTopNRowNumber::reclaim(
    uint64_t /*targetBytes*/,
    memory::MemoryReclaimer::Stats& /*stats*/) {
  if (abandonedPartial_ || !spillEnabled()) {
    return;
  }
  if (!noMoreInput_) {
    if (totalLiveRows_ > 0) {
      spillCurrentState();
    }
    return;
  }
  if (!hasSpilled_ && totalLiveRows_ > 0 && emitGroupIdx_ < numGroups_) {
    spillRemainingOutput();
  }
}

void RadixDenseTopNRowNumber::noMoreInput() {
  noMoreInput_ = true;
  updateEstimatedOutputRowSize();
  outputBatchSize_ = std::max<vector_size_t>(
      1, owner_->outputBatchRows(estimatedOutputRowSize_));

  if (hasSpilled_) {
    if (totalLiveRows_ > 0) {
      spillCurrentState();
    }
    flushSpillStats();
    initSpillMerge();
  }
}

void RadixDenseTopNRowNumber::preMergeRuns() {
  if (useRadixPk() && pkCodec_->hasSpecialValues()) {
    pkCodec_->prepareSpecialComparators();
  }
  if (useRadixSk() && (skHasFloat_ || skCodec_->hasSpecialValues())) {
    skCodec_->prepareSpecialComparators();
  }
  const uint32_t pkInlineLen = spillPkInlineLen();
  const bool pkVar = spillPkVar();
  const uint32_t skInlineLen = spillSkInlineLen();
  const bool skVar = spillSkVar();
  const bool withValue = hasValue();
  const std::string& spillDir = spillConfig_->getSpillDirPathCb();
  auto& codecState = ensureSpillCodecState();

  while (spilledRuns_.size() > kMaxMergeFanIn) {
    std::sort(
        spilledRuns_.begin(),
        spilledRuns_.end(),
        [](const SpillFileMeta& a, const SpillFileMeta& b) {
          return a.rowCount < b.rowCount;
        });

    std::vector<std::unique_ptr<SpillRunReader>> readers;
    readers.reserve(kMaxMergeFanIn);
    for (size_t i = 0; i < kMaxMergeFanIn; ++i) {
      auto reader = std::make_unique<SpillRunReader>();
      reader->meta = std::move(spilledRuns_[i]);
      auto fs = filesystems::getFileSystem(reader->meta.path, nullptr);
      reader->file = fs->openFileForRead(reader->meta.path);
      reader->fileSize = reader->file->size();
      if (reader->advance(
              pkMode_,
              skMode_,
              pkInlineLen,
              pkVar,
              pkLayout_,
              skInlineLen,
              skVar,
              skLayout_,
              withValue,
              sharedCompBuf_,
              codecState,
              pendingSpillReadStats_,
              nullptr)) {
        readers.push_back(std::move(reader));
      }
    }
    spilledRuns_.erase(
        spilledRuns_.begin(),
        spilledRuns_.begin() + static_cast<std::ptrdiff_t>(kMaxMergeFanIn));

    if (readers.empty()) {
      continue;
    }

    auto heapWorse = [&](uint32_t lhs, uint32_t rhs) {
      const int32_t pkCmp = compareReaderPk(*readers[lhs], *readers[rhs]);
      if (pkCmp != 0) {
        return pkCmp > 0;
      }
      return compareReaderSk(*readers[lhs], *readers[rhs]) > 0;
    };

    std::vector<uint32_t> heap;
    heap.reserve(readers.size());
    for (uint32_t i = 0; i < readers.size(); ++i) {
      heap.push_back(i);
    }
    std::make_heap(heap.begin(), heap.end(), heapWorse);

    ++pendingSpillStats_.spillRuns;
    auto path = fmt::format(
        "{}/{}-RUN-{}.bin",
        spillDir,
        spillConfig_->fileNamePrefix,
        nextFileSeq_++);
    SpillRunWriter writer(
        std::move(path),
        *spillConfig_,
        pendingSpillStats_,
        sharedCompBuf_,
        codecState);

    bool hasCurPk = false;
    bool curPkIsNull = false;
    int64_t curIntPk = 0;
    std::string curStrPk;
    std::array<char, 32> curRadixPkInline{};
    std::string curRadixPkSuffix;
    int32_t curRank = 0;

    while (!heap.empty()) {
      std::pop_heap(heap.begin(), heap.end(), heapWorse);
      const uint32_t idx = heap.back();
      heap.pop_back();
      auto& reader = *readers[idx];

      const bool samePk = hasCurPk &&
          readerEqualsCurPk(reader,
                            curPkIsNull,
                            curIntPk,
                            curStrPk,
                            curRadixPkInline,
                            curRadixPkSuffix);
      if (!samePk) {
        hasCurPk = true;
        setCurPkFromReader(
            reader,
            curPkIsNull,
            curIntPk,
            curStrPk,
            curRadixPkInline,
            curRadixPkSuffix);
        curRank = 0;
      }

      if (curRank < limit_) {
        writer.appendRecord(
            reader.pkInline,
            pkInlineLen,
            pkVar,
            reader.pkSuffixLen,
            reader.pkSuffix,
            reader.skInline,
            skInlineLen,
            skVar,
            reader.skSuffixLen,
            reader.skSuffix,
            withValue,
            reader.payloadLen,
            reader.payloadPtr);
        ++curRank;
      }

      if (reader.advance(
              pkMode_,
              skMode_,
              pkInlineLen,
              pkVar,
              pkLayout_,
              skInlineLen,
              skVar,
              skLayout_,
              withValue,
              sharedCompBuf_,
              codecState,
              pendingSpillReadStats_,
              nullptr)) {
        heap.push_back(idx);
        std::push_heap(heap.begin(), heap.end(), heapWorse);
      }
    }

    if (auto meta = writer.finish()) {
      spilledRuns_.push_back(std::move(*meta));
    }
    readers.clear();
    std::vector<char>().swap(sharedCompBuf_);
    flushSpillStats();
    flushSpillReadStats();
  }
}

void RadixDenseTopNRowNumber::initSpillMerge() {
  mergeReaders_.clear();
  mergeHeap_.clear();
  mergeHasCurPk_ = false;
  mergeCurPkIsNull_ = false;
  mergeCurIntPk_ = 0;
  mergeCurStrPk_.clear();
  mergeCurRadixPkSuffix_.clear();
  mergeCurRank_ = 0;

  if (spilledRuns_.empty()) {
    return;
  }

  preMergeRuns();

  if (useRadixPk() && pkCodec_->hasSpecialValues()) {
    pkCodec_->prepareSpecialComparators();
  }
  if (useRadixSk() && (skHasFloat_ || skCodec_->hasSpecialValues())) {
    skCodec_->prepareSpecialComparators();
  }

  const uint32_t pkInlineLen = spillPkInlineLen();
  const bool pkVar = spillPkVar();
  const uint32_t skInlineLen = spillSkInlineLen();
  const bool skVar = spillSkVar();
  const bool withValue = hasValue();
  auto& codecState = ensureSpillCodecState();

  mergeReaders_.reserve(spilledRuns_.size());
  for (auto& meta : spilledRuns_) {
    auto reader = std::make_unique<SpillRunReader>();
    reader->meta = std::move(meta);
    auto fs = filesystems::getFileSystem(reader->meta.path, nullptr);
    reader->file = fs->openFileForRead(reader->meta.path);
    reader->fileSize = reader->file->size();
    if (reader->advance(
            pkMode_,
            skMode_,
            pkInlineLen,
            pkVar,
            pkLayout_,
            skInlineLen,
            skVar,
            skLayout_,
            withValue,
            sharedCompBuf_,
            codecState,
            pendingSpillReadStats_,
            nullptr)) {
      mergeReaders_.push_back(std::move(reader));
    }
  }
  spilledRuns_.clear();

  if (mergeReaders_.empty()) {
    std::vector<char>().swap(sharedCompBuf_);
    flushSpillReadStats();
    return;
  }

  auto heapWorse = [this](uint32_t lhs, uint32_t rhs) {
    const int32_t pkCmp =
        compareReaderPk(*mergeReaders_[lhs], *mergeReaders_[rhs]);
    if (pkCmp != 0) {
      return pkCmp > 0;
    }
    return compareReaderSk(*mergeReaders_[lhs], *mergeReaders_[rhs]) > 0;
  };
  mergeHeap_.reserve(mergeReaders_.size());
  for (uint32_t i = 0; i < mergeReaders_.size(); ++i) {
    mergeHeap_.push_back(i);
  }
  std::make_heap(mergeHeap_.begin(), mergeHeap_.end(), heapWorse);
}

RowVectorPtr RadixDenseTopNRowNumber::getOutputFromSpilledRuns() {
  if (mergeHeap_.empty()) {
    mergeReaders_.clear();
    std::vector<char>().swap(sharedCompBuf_);
    flushSpillReadStats();
    return nullptr;
  }

  const uint32_t pkInlineLen = spillPkInlineLen();
  const bool pkVar = spillPkVar();
  const uint32_t skInlineLen = spillSkInlineLen();
  const bool skVar = spillSkVar();
  const bool withValue = hasValue();
  auto& codecState = ensureSpillCodecState();

  struct alignas(8) KeyRecBuf {
    char data[32];
  };
  std::vector<KeyRecBuf> tmpPkRecs;
  std::vector<KeyRecBuf> tmpSkRecs;
  if (useRadixPk() && pkVar) {
    tmpPkRecs.resize(outputBatchSize_);
  }
  if (useRadixSk() && skVar) {
    tmpSkRecs.resize(outputBatchSize_);
  }
  std::vector<std::vector<char>> heldBlocks;
  std::vector<uint8_t> emittedFromReader(mergeReaders_.size(), 0);

  emitPkPtrs_.clear();
  emitSkPtrs_.clear();
  emitIntPkVals_.clear();
  emitIntPkNulls_.clear();
  emitStrPkVals_.clear();
  emitStrPkNulls_.clear();
  emitIntSkVals_.clear();
  emitIntSkNulls_.clear();
  emitStrSkVals_.clear();
  emitStrSkNulls_.clear();
  emitValueViews_.clear();
  if (useIntPk()) {
    emitIntPkVals_.reserve(outputBatchSize_);
    emitIntPkNulls_.reserve(outputBatchSize_);
  } else if (useStrPk()) {
    emitStrPkVals_.reserve(outputBatchSize_);
    emitStrPkNulls_.reserve(outputBatchSize_);
  } else {
    emitPkPtrs_.reserve(outputBatchSize_);
  }
  if (useIntSk()) {
    emitIntSkVals_.reserve(outputBatchSize_);
    emitIntSkNulls_.reserve(outputBatchSize_);
  } else if (useStrSk()) {
    emitStrSkVals_.reserve(outputBatchSize_);
    emitStrSkNulls_.reserve(outputBatchSize_);
  } else {
    emitSkPtrs_.reserve(outputBatchSize_);
  }
  if (withValue) {
    emitValueViews_.reserve(outputBatchSize_);
  }
  std::vector<int32_t> rowRanks;
  if (generateRowNumber_) {
    rowRanks.reserve(outputBatchSize_);
  }

  auto heapWorse = [this](uint32_t lhs, uint32_t rhs) {
    const int32_t pkCmp =
        compareReaderPk(*mergeReaders_[lhs], *mergeReaders_[rhs]);
    if (pkCmp != 0) {
      return pkCmp > 0;
    }
    return compareReaderSk(*mergeReaders_[lhs], *mergeReaders_[rhs]) > 0;
  };

  vector_size_t batchCount = 0;
  while (batchCount < outputBatchSize_ && !mergeHeap_.empty()) {
    std::pop_heap(mergeHeap_.begin(), mergeHeap_.end(), heapWorse);
    const uint32_t idx = mergeHeap_.back();
    mergeHeap_.pop_back();
    auto& reader = *mergeReaders_[idx];

    const bool samePk = mergeHasCurPk_ &&
        readerEqualsCurPk(reader,
                          mergeCurPkIsNull_,
                          mergeCurIntPk_,
                          mergeCurStrPk_,
                          mergeCurRadixPkInline_,
                          mergeCurRadixPkSuffix_);
    if (!samePk) {
      mergeHasCurPk_ = true;
      setCurPkFromReader(
          reader,
          mergeCurPkIsNull_,
          mergeCurIntPk_,
          mergeCurStrPk_,
          mergeCurRadixPkInline_,
          mergeCurRadixPkSuffix_);
      mergeCurRank_ = 0;
    }

    if (mergeCurRank_ < limit_) {
      const auto rowIdx = static_cast<size_t>(batchCount);
      if (useIntPk()) {
        emitIntPkVals_.push_back(reader.pkIntVal);
        emitIntPkNulls_.push_back(reader.pkIsNull ? 1 : 0);
      } else if (useStrPk()) {
        emitStrPkNulls_.push_back(reader.pkIsNull ? 1 : 0);
        emitStrPkVals_.push_back(reader.pkStr);
      } else if (pkVar) {
        std::memcpy(tmpPkRecs[rowIdx].data, reader.pkRec, pkLayout_.width());
        emitPkPtrs_.push_back(tmpPkRecs[rowIdx].data);
      } else {
        emitPkPtrs_.push_back(reader.pkInline);
      }

      if (useIntSk()) {
        emitIntSkVals_.push_back(reader.skIntVal);
        emitIntSkNulls_.push_back(reader.skIsNull ? 1 : 0);
      } else if (useStrSk()) {
        emitStrSkNulls_.push_back(reader.skIsNull ? 1 : 0);
        emitStrSkVals_.push_back(reader.skStr);
      } else if (skVar) {
        std::memcpy(tmpSkRecs[rowIdx].data, reader.skRec, skLayout_.width());
        emitSkPtrs_.push_back(tmpSkRecs[rowIdx].data);
      } else {
        emitSkPtrs_.push_back(reader.skInline);
      }

      if (withValue) {
        if (reader.payloadLen > 0) {
          emitValueViews_.emplace_back(reader.payloadPtr, reader.payloadLen);
        } else {
          emitValueViews_.emplace_back();
        }
      }
      if (generateRowNumber_) {
        rowRanks.push_back(mergeCurRank_ + 1);
      }
      emittedFromReader[idx] = 1;
      ++mergeCurRank_;
      ++batchCount;
    }

    const size_t prevHeld = heldBlocks.size();
    std::vector<std::vector<char>>* holdPtr =
        emittedFromReader[idx] ? &heldBlocks : nullptr;
    if (reader.advance(
            pkMode_,
            skMode_,
            pkInlineLen,
            pkVar,
            pkLayout_,
            skInlineLen,
            skVar,
            skLayout_,
            withValue,
            sharedCompBuf_,
            codecState,
            pendingSpillReadStats_,
            holdPtr)) {
      if (heldBlocks.size() > prevHeld) {
        emittedFromReader[idx] = 0;
      }
      mergeHeap_.push_back(idx);
      std::push_heap(mergeHeap_.begin(), mergeHeap_.end(), heapWorse);
    }
  }

  if (batchCount == 0) {
    mergeReaders_.clear();
    std::vector<char>().swap(sharedCompBuf_);
    flushSpillReadStats();
    return nullptr;
  }

  const auto& outputType = owner_->outputType_;
  std::vector<VectorPtr> outChildren(outputType->size());
  for (auto ch : pkOutputChannels_) {
    outChildren[ch] =
        BaseVector::create(outputType->childAt(ch), batchCount, pool_);
  }
  for (auto ch : skOutputChannels_) {
    outChildren[ch] =
        BaseVector::create(outputType->childAt(ch), batchCount, pool_);
  }
  if (generateRowNumber_) {
    outChildren.back() = BaseVector::create(
        outputType->childAt(outputType->size() - 1), batchCount, pool_);
  }
  auto output = std::make_shared<RowVector>(
      pool_, outputType, nullptr, batchCount, std::move(outChildren));

  if (useIntPk()) {
    writeIntColumnOutput(
        output->childAt(pkOutputChannels_[0]),
        pkMode_,
        emitIntPkVals_,
        emitIntPkNulls_,
        batchCount);
  } else if (useStrPk()) {
    writeStringColumnOutput(
        output->childAt(pkOutputChannels_[0]),
        emitStrPkVals_,
        emitStrPkNulls_,
        batchCount);
  } else {
    decodeKeyBatch(
        *pkCodec_,
        pkLayout_,
        pkOutputChannels_,
        pkDecodedMask_,
        pkMayHaveNulls_,
        emitPkPtrs_,
        *output,
        pkViewsBuf_,
        pkInlineBuf_,
        pkCursorBuf_);
  }

  if (useIntSk()) {
    writeIntColumnOutput(
        output->childAt(skOutputChannels_[0]),
        skMode_,
        emitIntSkVals_,
        emitIntSkNulls_,
        batchCount);
  } else if (useStrSk()) {
    writeStringColumnOutput(
        output->childAt(skOutputChannels_[0]),
        emitStrSkVals_,
        emitStrSkNulls_,
        batchCount);
  } else {
    decodeKeyBatch(
        *skCodec_,
        skLayout_,
        skOutputChannels_,
        skDecodedMask_,
        skMayHaveNulls_,
        emitSkPtrs_,
        *output,
        skViewsBuf_,
        skInlineBuf_,
        skCursorBuf_);
  }

  if (withValue) {
    auto decodedValue =
        row::DenseRow::deserialize(emitValueViews_, valueRowType_, pool_);
    for (size_t i = 0; i < valueOutputChannels_.size(); ++i) {
      output->childAt(valueOutputChannels_[i]) = decodedValue->childAt(i);
    }
  }

  if (generateRowNumber_) {
    using RowNumber = std::
        conditional_t<::bytedance::bolt::kSparkCompatible, int32_t, int64_t>;
    auto* rn = output->children().back()->as<FlatVector<RowNumber>>();
    rn->resize(batchCount);
    for (vector_size_t i = 0; i < batchCount; ++i) {
      rn->set(i, rowRanks[i]);
    }
  }

  if (mergeHeap_.empty()) {
    mergeReaders_.clear();
    std::vector<char>().swap(sharedCompBuf_);
    flushSpillReadStats();
  }

  return output;
}

RowVectorPtr RadixDenseTopNRowNumber::getOutput() {
  if (finished_) {
    return nullptr;
  }

  if (abandonedPartial_) {
    if (input_ != nullptr) {
      return std::move(input_);
    }
    if (totalLiveRows_ > 0) {
      return getOutputFromMemory();
    }
    if (noMoreInput_) {
      finished_ = true;
    }
    return nullptr;
  }

  if (!noMoreInput_) {
    return nullptr;
  }

  if (hasSpilledOutput()) {
    if (auto out = getOutputFromSpilledOutput()) {
      return out;
    }
  }

  if (hasSpilled_) {
    auto out = getOutputFromSpilledRuns();
    if (out == nullptr) {
      clearInMemoryState(true);
      finished_ = true;
    }
    return out;
  }

  auto out = getOutputFromMemory();
  if (out == nullptr) {
    finished_ = true;
  }
  return out;
}

void RadixDenseTopNRowNumber::decodeKeyBatch(
    const radixsort::RadixSortKeyCodec& codec,
    const radixsort::RadixSortKeyLayout& layout,
    const std::vector<column_index_t>& outputChannels,
    const std::vector<uint8_t>& decodedMask,
    const std::vector<uint8_t>& mayHaveNulls,
    std::span<const char* const> keyPtrs,
    RowVector& output,
    BufferPtr& viewsBuf,
    BufferPtr& inlineBuf,
    BufferPtr& cursorBuf) {
  const auto count = static_cast<vector_size_t>(keyPtrs.size());
  if (count == 0) {
    return;
  }
  if (auto wordBytes = codec.singleFixedWordBytes(layout.kind())) {
    codec.decodeSingleFixedAt(
        keyPtrs,
        mayHaveNulls[0] != 0,
        0,
        *wordBytes,
        output.childAt(outputChannels[0]));
    codec.finishDecode(decodedMask, output, outputChannels);
    return;
  }

  const auto numCols = static_cast<uint32_t>(outputChannels.size());
  if (layout.isVariable()) {
    const auto firstSuffixCol =
        codec.fixedPrefixColumnCount(layout.heapKeyOffset());
    if (firstSuffixCol < numCols) {
      ensureBufferSize<radixsort::EncodedKeyView>(viewsBuf, count, pool_);
      auto* rawViews = viewsBuf->asMutable<radixsort::EncodedKeyView>();
      for (vector_size_t i = 0; i < count; ++i) {
        const auto totalSize = radixsort::loadUnaligned<uint64_t>(
            keyPtrs[i] + *layout.sizeOffset());
        const auto* data =
            radixsort::loadCompactPointer(keyPtrs[i] + *layout.dataOffset());
        rawViews[i] = {
            std::string_view(data, totalSize - layout.heapKeyOffset())};
      }
      const uint64_t scratchWords = codec.decodeScratchWordsPerRowWithMask(
          decodedMask, mayHaveNulls, firstSuffixCol, numCols);
      ensureBufferSize<uint64_t>(
          cursorBuf,
          std::max<size_t>(1, static_cast<size_t>(count) * scratchWords),
          pool_);
      codec.decodeSuffixAtWithPreparedScratch(
          std::span<const radixsort::EncodedKeyView>(rawViews, count),
          decodedMask,
          mayHaveNulls,
          0,
          pool_,
          cursorBuf,
          output,
          outputChannels,
          scratchWords,
          firstSuffixCol,
          numCols);
    }
    if (firstSuffixCol > 0) {
      codec.decodePrefixAt(
          keyPtrs,
          decodedMask,
          mayHaveNulls,
          0,
          output,
          outputChannels,
          firstSuffixCol);
    }
    codec.finishDecode(decodedMask, output, outputChannels);
    return;
  }

  ensureBufferSize<radixsort::EncodedKeyView>(viewsBuf, count, pool_);
  ensureBufferSize<radixsort::RadixSortInlineKeyBuffer>(
      inlineBuf, count, pool_);
  auto* rawViews = viewsBuf->asMutable<radixsort::EncodedKeyView>();
  auto* rawInline = inlineBuf->asMutable<radixsort::RadixSortInlineKeyBuffer>();
  for (vector_size_t i = 0; i < count; ++i) {
    radixsort::RadixSortKey(layout, keyPtrs[i])
        .deconstruct(rawInline[i], rawViews[i]);
  }
  const uint64_t scratchWords = codec.decodeScratchWordsPerRowWithMask(
      decodedMask, mayHaveNulls, 0, numCols);
  ensureBufferSize<uint64_t>(
      cursorBuf,
      std::max<size_t>(1, static_cast<size_t>(count) * scratchWords),
      pool_);
  codec.decodeSuffixAtWithPreparedScratch(
      std::span<const radixsort::EncodedKeyView>(rawViews, count),
      decodedMask,
      mayHaveNulls,
      0,
      pool_,
      cursorBuf,
      output,
      outputChannels,
      scratchWords,
      0,
      numCols);
  codec.finishDecode(decodedMask, output, outputChannels);
}

RowVectorPtr RadixDenseTopNRowNumber::getOutputFromMemory() {
  if (emitGroupIdx_ >= numGroups_) {
    clearInMemoryState(true);
    return nullptr;
  }

  BOLT_CHECK_GT(outputBatchSize_, 0);
  if (spillEnabled()) {
    const uint64_t estOutBytes = static_cast<uint64_t>(outputBatchSize_) *
            static_cast<uint64_t>(estimatedOutputRowSize_.value_or(64)) * 2 +
        (4u << 20);
    if (pool_->availableReservation() < estOutBytes) {
      Operator::ReclaimableSectionGuard guard(owner_);
      pool_->maybeReserve(static_cast<int64_t>(estOutBytes));
    }
    if (hasSpilledOutput()) {
      return getOutputFromSpilledOutput();
    }
    if (emitGroupIdx_ >= numGroups_) {
      clearInMemoryState(true);
      return nullptr;
    }
  }
  emitPkPtrs_.clear();
  emitSkPtrs_.clear();
  emitIntPkVals_.clear();
  emitIntPkNulls_.clear();
  emitStrPkVals_.clear();
  emitStrPkNulls_.clear();
  emitIntSkVals_.clear();
  emitIntSkNulls_.clear();
  emitStrSkVals_.clear();
  emitStrSkNulls_.clear();
  emitValueViews_.clear();
  if (useIntPk()) {
    emitIntPkVals_.reserve(outputBatchSize_);
    emitIntPkNulls_.reserve(outputBatchSize_);
  } else if (useStrPk()) {
    emitStrPkVals_.reserve(outputBatchSize_);
    emitStrPkNulls_.reserve(outputBatchSize_);
  } else {
    emitPkPtrs_.reserve(outputBatchSize_);
  }
  if (useIntSk()) {
    emitIntSkVals_.reserve(outputBatchSize_);
    emitIntSkNulls_.reserve(outputBatchSize_);
  } else if (useStrSk()) {
    emitStrSkVals_.reserve(outputBatchSize_);
    emitStrSkNulls_.reserve(outputBatchSize_);
  } else {
    emitSkPtrs_.reserve(outputBatchSize_);
  }
  const bool withValue = hasValue();
  if (withValue) {
    emitValueViews_.reserve(outputBatchSize_);
  }

  std::vector<int32_t> rowRanks;
  if (generateRowNumber_) {
    rowRanks.reserve(outputBatchSize_);
  }

  vector_size_t count = 0;
  auto emitOne = [&](uint32_t groupId, const EntryRef& ref, int32_t rank) {
    if (useIntPk()) {
      const bool isNull = (groupId == nullGroupId_);
      emitIntPkVals_.push_back(isNull ? 0 : permIntPk_[groupId]);
      emitIntPkNulls_.push_back(isNull ? 1 : 0);
    } else if (useStrPk()) {
      const bool isNull = (groupId == nullGroupId_);
      emitStrPkVals_.push_back(isNull ? StringView() : permStrPk_[groupId]);
      emitStrPkNulls_.push_back(isNull ? 1 : 0);
    } else {
      emitPkPtrs_.push_back(permPkRecords_.constAt(groupId));
    }
    if (useIntSk()) {
      emitIntSkVals_.push_back(ref.intSkVal());
      emitIntSkNulls_.push_back(ref.skIsNull() ? 1 : 0);
    } else if (useStrSk()) {
      emitStrSkVals_.push_back(loadStoredStrSk(ref));
      emitStrSkNulls_.push_back(ref.skIsNull() ? 1 : 0);
    } else {
      emitSkPtrs_.push_back(permSkRecords_.constAt(ref.skSlot()));
    }
    if (withValue) {
      if (ref.payloadLen > 0 && ref.payloadChunk != kEmptyPayloadChunk) {
        emitValueViews_.emplace_back(
            payloadArena_.constAt(ref.payloadChunk, ref.payloadOffset),
            ref.payloadLen);
      } else {
        emitValueViews_.emplace_back();
      }
    }
    if (generateRowNumber_) {
      rowRanks.push_back(rank);
    }
    ++count;
  };

  while (emitGroupIdx_ < numGroups_ && count < outputBatchSize_) {
    if (limit_ == 1) {
      const auto& ref = singleEntries_[emitGroupIdx_];
      if (!ref.isEmpty()) {
        emitOne(emitGroupIdx_, ref, 1);
      }
      ++emitGroupIdx_;
      emitEntryIdx_ = 0;
    } else {
      auto& heap = groupHeaps_[emitGroupIdx_];
      if (emitEntryIdx_ == 0 && heap.size() > 1) {
        auto heapLess = [this](const EntryRef& lhs, const EntryRef& rhs) {
          return compareMaterializedEntries(lhs, rhs) < 0;
        };
        std::sort_heap(heap.begin(), heap.end(), heapLess);
      }
      while (emitEntryIdx_ < heap.size() && count < outputBatchSize_) {
        emitOne(
            emitGroupIdx_,
            heap[emitEntryIdx_],
            static_cast<int32_t>(emitEntryIdx_ + 1));
        ++emitEntryIdx_;
      }
      if (emitEntryIdx_ >= heap.size()) {
        ++emitGroupIdx_;
        emitEntryIdx_ = 0;
      }
    }
  }

  if (count == 0) {
    clearInMemoryState(true);
    return nullptr;
  }

  const auto& outputType = owner_->outputType_;
  std::vector<VectorPtr> outChildren(outputType->size());
  for (auto ch : pkOutputChannels_) {
    outChildren[ch] = BaseVector::create(outputType->childAt(ch), count, pool_);
  }
  for (auto ch : skOutputChannels_) {
    outChildren[ch] = BaseVector::create(outputType->childAt(ch), count, pool_);
  }
  if (generateRowNumber_) {
    outChildren.back() = BaseVector::create(
        outputType->childAt(outputType->size() - 1), count, pool_);
  }
  auto output = std::make_shared<RowVector>(
      pool_, outputType, nullptr, count, std::move(outChildren));

  if (useIntPk()) {
    writeIntColumnOutput(
        output->childAt(pkOutputChannels_[0]),
        pkMode_,
        emitIntPkVals_,
        emitIntPkNulls_,
        count);
  } else if (useStrPk()) {
    writeStringColumnOutput(
        output->childAt(pkOutputChannels_[0]),
        emitStrPkVals_,
        emitStrPkNulls_,
        count);
  } else {
    decodeKeyBatch(
        *pkCodec_,
        pkLayout_,
        pkOutputChannels_,
        pkDecodedMask_,
        pkMayHaveNulls_,
        emitPkPtrs_,
        *output,
        pkViewsBuf_,
        pkInlineBuf_,
        pkCursorBuf_);
  }

  if (useIntSk()) {
    writeIntColumnOutput(
        output->childAt(skOutputChannels_[0]),
        skMode_,
        emitIntSkVals_,
        emitIntSkNulls_,
        count);
  } else if (useStrSk()) {
    writeStringColumnOutput(
        output->childAt(skOutputChannels_[0]),
        emitStrSkVals_,
        emitStrSkNulls_,
        count);
  } else {
    decodeKeyBatch(
        *skCodec_,
        skLayout_,
        skOutputChannels_,
        skDecodedMask_,
        skMayHaveNulls_,
        emitSkPtrs_,
        *output,
        skViewsBuf_,
        skInlineBuf_,
        skCursorBuf_);
  }

  if (withValue) {
    auto decodedValue =
        row::DenseRow::deserialize(emitValueViews_, valueRowType_, pool_);
    for (size_t i = 0; i < valueOutputChannels_.size(); ++i) {
      output->childAt(valueOutputChannels_[i]) = decodedValue->childAt(i);
    }
  }

  if (generateRowNumber_) {
    using RowNumber = std::
        conditional_t<::bytedance::bolt::kSparkCompatible, int32_t, int64_t>;
    auto* rn = output->children().back()->as<FlatVector<RowNumber>>();
    rn->resize(count);
    for (vector_size_t i = 0; i < count; ++i) {
      rn->set(i, rowRanks[i]);
    }
  }

  if (emitGroupIdx_ >= numGroups_) {
    clearInMemoryState(!hasSpilled_);
  }

  return output;
}

void RadixDenseTopNRowNumber::clearInMemoryState(bool releasePool) {
  decltype(bucketsVec_)(memory::StlAllocator<Bucket>(pool_)).swap(bucketsVec_);
  buckets_ = nullptr;
  bucketCapacity_ = 0;
  bucketMask_ = 0;
  numGroups_ = 0;
  nullGroupId_ = kInvalidSlot;
  totalLiveRows_ = 0;
  totalLivePayloadBytes_ = 0;
  deadPayloadBytes_ = 0;
  deadSkBytes_ = 0;
  permPkRecords_.clear();
  permPkArena_.clear();
  decltype(permPkHashes_)(memory::StlAllocator<uint64_t>(pool_))
      .swap(permPkHashes_);
  decltype(permIntPk_)(memory::StlAllocator<int64_t>(pool_)).swap(permIntPk_);
  decltype(permStrPk_)(memory::StlAllocator<StringView>(pool_))
      .swap(permStrPk_);
  permSkRecords_.clear();
  permSkArena_.clear();
  payloadArena_.clear();
  decltype(singleEntries_)(memory::StlAllocator<EntryRef>(pool_))
      .swap(singleEntries_);
  decltype(groupHeaps_)(memory::StlAllocator<GroupHeap>(pool_))
      .swap(groupHeaps_);
  dirtyGroups_.clear();
  groupDirtyIdx_.clear();
  pendingOldSlots_.clear();
  pendingEntries_.clear();
  batchIntSk64_ = nullptr;
  batchIntSk32_ = nullptr;
  batchStrSk_ = nullptr;
  if (batchPkStorage_) {
    batchPkStorage_->clear();
  }
  if (batchSkStorage_) {
    batchSkStorage_->clear();
  }
  emitGroupIdx_ = 0;
  emitEntryIdx_ = 0;
  if (releasePool) {
    pkSizeScratch_.reset();
    skSizeScratch_.reset();
    pendingIndicesBuf_.reset();
    pkViewsBuf_.reset();
    pkInlineBuf_.reset();
    pkCursorBuf_.reset();
    skViewsBuf_.reset();
    skInlineBuf_.reset();
    skCursorBuf_.reset();
    emitIntPkVals_.clear();
    emitIntPkNulls_.clear();
    emitStrPkVals_.clear();
    emitStrPkNulls_.clear();
    emitIntSkVals_.clear();
    emitIntSkNulls_.clear();
    emitStrSkVals_.clear();
    emitStrSkNulls_.clear();
    emitValueViews_.clear();
    pool_->release();
  }
}

void RadixDenseTopNRowNumber::cleanupAllSpillFiles() noexcept {
  outputReader_.reset();
  for (const auto& f : spilledOutputFiles_) {
    removeSpillFileNoThrow(f.path);
  }
  spilledOutputFiles_.clear();
  mergeReaders_.clear();
  mergeHeap_.clear();
  for (const auto& f : spilledRuns_) {
    removeSpillFileNoThrow(f.path);
  }
  spilledRuns_.clear();
}

void RadixDenseTopNRowNumber::close() {
  flushSpillReadStats();
  std::vector<char>().swap(sharedCompBuf_);
  cleanupAllSpillFiles();
  clearInMemoryState(true);
  input_.reset();
  decodedPk_.reset();
  decodedSk_.reset();
  pkSizeScratch_.reset();
  skSizeScratch_.reset();
  pendingIndicesBuf_.reset();
  pkViewsBuf_.reset();
  pkInlineBuf_.reset();
  pkCursorBuf_.reset();
  skViewsBuf_.reset();
  skInlineBuf_.reset();
  skCursorBuf_.reset();
}

} // namespace bytedance::bolt::exec
