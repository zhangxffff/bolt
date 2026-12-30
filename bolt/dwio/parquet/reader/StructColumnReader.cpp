/*
 * Copyright (c) Facebook, Inc. and its affiliates.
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
 *
 * --------------------------------------------------------------------------
 * Copyright (c) ByteDance Ltd. and/or its affiliates.
 * SPDX-License-Identifier: Apache-2.0
 *
 * This file has been modified by ByteDance Ltd. and/or its affiliates on
 * 2025-11-11.
 *
 * Original file was released under the Apache License 2.0,
 * with the full license text available at:
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * This modified file is released under the same license.
 * --------------------------------------------------------------------------
 */

#include "bolt/dwio/parquet/reader/StructColumnReader.h"

#include <algorithm>
#include <limits>
#include "bolt/dwio/common/BufferedInput.h"
#include "bolt/dwio/parquet/reader/ParquetColumnReader.h"
#include "bolt/dwio/parquet/reader/RepeatedColumnReader.h"
namespace bytedance::bolt::common {
class ScanSpec;
}
namespace bytedance::bolt::parquet {

StructColumnReader::StructColumnReader(
    const dwio::common::ColumnReaderOptions& columnReaderOptions,
    const std::shared_ptr<const dwio::common::TypeWithId>& requestedType,
    const std::shared_ptr<const dwio::common::TypeWithId>& fileType,
    ParquetParams& params,
    common::ScanSpec& scanSpec,
    memory::MemoryPool& pool)
    : SelectiveStructColumnReader(
          columnReaderOptions,
          requestedType,
          fileType,
          params,
          scanSpec),
      twoPhaseIoEnabled_(params.parquetTwoPhaseIoEnabled()),
      remainingFilterColumns_(params.remainingFilterColumns()),
      twoPhaseIoState_(params.twoPhaseIoState()) {
  if (twoPhaseIoEnabled_ && !twoPhaseIoState_ && isRootStruct()) {
    twoPhaseIoState_ =
        std::make_shared<dwio::common::TwoPhaseIoAdaptiveState>();
  }
  if (fileType->isDCMap() || fileType->type()->isVariant()) {
    // scanSpec for DCMap is a map, but we read it as a Struct.
    // scanSpec for Variant is a primitive, but we read it as a Struct.
    // manually add Struct type to scanSpec.
    // remove children from previous fileType or original Map type
    // which may not be applicable to current fileType
    scanSpec_->removeAllChildFields();
    scanSpec_->addAllChildFields(*(fileType->type()));
  }
  const bool useColumnNames =
      columnReaderOptions.useColumnNamesForColumnMapping_;
  const auto& childSpecs = scanSpec_->stableChildren();
  std::vector<column_index_t> missingFields;
  for (int i = childSpecs.size() - 1; i >= 0; --i) {
    auto childSpec = childSpecs[i];
    if (childSpec->isConstant() &&
        (!useColumnNames && isChildMissing(*childSpec))) {
      childSpec->setSubscript(kConstantChildSpecSubscript);
      continue;
    }
    if (!childSpec->readFromFile()) {
      continue;
    }
    if (useColumnNames && isChildMissing(*childSpec)) {
      if (!fileType_->isDCMap()) {
        missingFields.emplace_back(i);
      } else {
        scanSpec_->removeChild(childSpec);
      }
      continue;
    }
    const auto& fieldName = childSpec->fieldName();
    if (!fileType_->containsChild(fieldName)) {
      missingFields.emplace_back(i);
      continue;
    }
    auto childFileType = fileType_->childByName(fieldName);
    auto childRequestedType = childFileType->isDCMap()
        ? fileType_->childByName(fieldName)
        : requestedType_->childByName(fieldName);
    addChild(ParquetColumnReader::build(
        columnReaderOptions,
        childRequestedType,
        childFileType,
        params,
        *childSpec,
        pool));
    childSpecs[i]->setSubscript(children_.size() - 1);
  }

  if (missingFields.size() > 0) {
    // Set the struct as null if all the children fields in the output type are
    // missing and the number of child fields is more than one.
    if (childSpecs.size() > 1 && missingFields.size() == childSpecs.size()) {
      scanSpec_->setConstantValue(
          BaseVector::createNullConstant(requestedType_->type(), 1, &pool));
    } else {
      // Set null constant for the missing child field of output type.
      for (int channel : missingFields) {
        childSpecs[channel]->setConstantValue(BaseVector::createNullConstant(
            requestedType_->childByName(childSpecs[channel]->fieldName())
                ->type(),
            1,
            &pool));
      }
    }
  }

  auto type = reinterpret_cast<const ParquetTypeWithId*>(fileType_.get());
  if (type->parent()) {
    levelMode_ = reinterpret_cast<const ParquetTypeWithId*>(fileType_.get())
                     ->makeLevelInfo(levelInfo_);
    childForRepDefs_ = findBestLeaf();
    // Set mode to struct over lists if the child for repdefs has a list between
    // this and the child.
    auto child = childForRepDefs_;
    for (;;) {
      if (child == nullptr) {
        levelMode_ = LevelMode::kNulls;
        break;
      }
      if (child->fileType().type()->kind() == TypeKind::ARRAY ||
          child->fileType().type()->kind() == TypeKind::MAP) {
        levelMode_ = LevelMode::kStructOverLists;
        break;
      }
      if (child->fileType().type()->kind() == TypeKind::ROW) {
        child = reinterpret_cast<StructColumnReader*>(child)->childForRepDefs();
        continue;
      }
      levelMode_ = LevelMode::kNulls;
      break;
    }
  }
}

dwio::common::SelectiveColumnReader* FOLLY_NONNULL
StructColumnReader::findBestLeaf() {
  SelectiveColumnReader* best = nullptr;
  for (auto i = 0; i < children_.size(); ++i) {
    auto child = children_[i];
    auto kind = child->fileType().type()->kind();
    // Complex type child repdefs must be read in any case.
    if (kind == TypeKind::ROW || kind == TypeKind::ARRAY) {
      return child;
    }
    if (!best) {
      best = child;
    } else if (best->scanSpec()->filter() && !child->scanSpec()->filter()) {
      continue;
    } else if (!best->scanSpec()->filter() && child->scanSpec()->filter()) {
      best = child;
      continue;
    } else if (kind < best->fileType().type()->kind()) {
      best = child;
    }
  }
  assert(best);
  return best;
}

namespace {
void releaseRowGroupReaderRecursive(
    dwio::common::SelectiveColumnReader* reader) {
  reader->scanState().clear();
  reader->formatData().as<ParquetData>().releaseRowGroupReader();
  for (auto* child : reader->children()) {
    if (child != nullptr) {
      releaseRowGroupReaderRecursive(child);
    }
  }
}
} // namespace

void StructColumnReader::releaseRowGroupReader() {
  releaseRowGroupReaderRecursive(this);
  activeExtraFilterInput_.reset();
  activePayloadInput_.reset();
  activeExtraFilterChildren_.clear();
  activePayloadChildren_.clear();
  activeExtraFilterLoaded_ = false;
  activePayloadLoaded_ = false;
}

void StructColumnReader::read(
    int64_t offset,
    const RowSet& rows,
    const uint64_t* /*incomingNulls*/) {
  ensureRepDefs(*this, offset + rows.back() + 1 - readOffset_);
  SelectiveStructColumnReader::read(offset, rows, nullptr);
}

void StructColumnReader::enqueueChildSubtree(
    dwio::common::SelectiveColumnReader* child,
    uint32_t index,
    dwio::common::BufferedInput& input) {
  if (auto structChild = dynamic_cast<StructColumnReader*>(child)) {
    structChild->enqueueRowGroup(index, input);
  } else if (auto listChild = dynamic_cast<ListColumnReader*>(child)) {
    listChild->enqueueRowGroup(index, input);
  } else if (auto mapChild = dynamic_cast<MapColumnReader*>(child)) {
    mapChild->enqueueRowGroup(index, input);
  } else {
    child->formatData().as<ParquetData>().enqueueRowGroup(index, input);
  }
}

bool StructColumnReader::isRootStruct() const {
  return reinterpret_cast<const ParquetTypeWithId*>(fileType_.get())
             ->parent() == nullptr;
}

bool StructColumnReader::isPhase1Child(
    const dwio::common::SelectiveColumnReader* child) const {
  auto* spec = child->scanSpec();
  if (spec == nullptr) {
    return true;
  }
  if (spec->hasFilter() || !spec->projectOut()) {
    return true;
  }
  if (!spec->fieldName().empty() &&
      remainingFilterColumns_.count(spec->fieldName()) > 0) {
    return true;
  }
  return false;
}

RowGroupInputs StructColumnReader::loadRowGroup(
    uint32_t index,
    const std::shared_ptr<dwio::common::BufferedInput>& input) {
  if (isRowGroupBuffered(index, *input)) {
    enqueueRowGroup(index, *input);
    return {input, nullptr, nullptr, {}, {}, false, false};
  }

  if (twoPhaseIoEnabled_ && twoPhaseIoState_ && isRootStruct() &&
      !shouldReadChildrenEagerly() && !formatData_->hasNulls()) {
    constexpr uint64_t kEagerFilterMaxBytes = 1ULL << 20; // 1 MiB

    auto isComplexChild = [](const dwio::common::SelectiveColumnReader* child) {
      return dynamic_cast<const StructColumnReader*>(child) != nullptr ||
          dynamic_cast<const ListColumnReader*>(child) != nullptr ||
          dynamic_cast<const MapColumnReader*>(child) != nullptr;
    };

    std::vector<dwio::common::SelectiveColumnReader*> tier0;
    std::vector<dwio::common::SelectiveColumnReader*> tier1;
    std::vector<dwio::common::SelectiveColumnReader*> payloadChildren;
    tier0.reserve(children_.size());
    tier1.reserve(children_.size());
    payloadChildren.reserve(children_.size());

    dwio::common::SelectiveColumnReader* smallestFilterChild = nullptr;
    uint64_t smallestFilterBytes = std::numeric_limits<uint64_t>::max();
    uint64_t totalBytes = 0;
    uint64_t payloadBytes = 0;
    uint64_t tier1Bytes = 0;
    bool hasPushedPrimitiveFilter = false;

    for (auto* child : children_) {
      auto* spec = child->scanSpec();
      const uint64_t childBytes =
          child->formatData().as<ParquetData>().rowGroupCompressedBytes(index);
      totalBytes += childBytes;
      if (isPhase1Child(child)) {
        const bool isSmallPrimitivePushedFilter = spec != nullptr &&
            spec->hasFilter() && !isComplexChild(child) &&
            childBytes <= kEagerFilterMaxBytes;
        if (isSmallPrimitivePushedFilter) {
          tier0.push_back(child);
          hasPushedPrimitiveFilter = true;
        } else {
          tier1.push_back(child);
          tier1Bytes += childBytes;
          if (childBytes < smallestFilterBytes) {
            smallestFilterBytes = childBytes;
            smallestFilterChild = child;
          }
        }
      } else {
        payloadChildren.push_back(child);
        payloadBytes += childBytes;
      }
    }

    // When no pushed primitive filter exists (e.g., multi-column OR remaining
    // filter), promote all small primitive remaining-filter columns together
    // so they coalesce into one async prefetch read. Fall back to promoting
    // the single smallest filter child if tier 0 is still empty.
    if (tier0.empty()) {
      for (auto it = tier1.begin(); it != tier1.end();) {
        auto* child = *it;
        const uint64_t childBytes =
            child->formatData().as<ParquetData>().rowGroupCompressedBytes(
                index);
        if (!isComplexChild(child) && childBytes <= kEagerFilterMaxBytes) {
          tier0.push_back(child);
          tier1Bytes -= childBytes;
          it = tier1.erase(it);
        } else {
          ++it;
        }
      }
    }
    if (tier0.empty() && smallestFilterChild != nullptr) {
      tier0.push_back(smallestFilterChild);
      tier1Bytes -= smallestFilterBytes;
      tier1.erase(
          std::remove(tier1.begin(), tier1.end(), smallestFilterChild),
          tier1.end());
    }

    const uint64_t delayedBytes = payloadBytes + tier1Bytes;
    if (!tier0.empty() && !payloadChildren.empty() &&
        twoPhaseIoState_->isEligible(delayedBytes, totalBytes)) {
      std::unordered_set<const dwio::common::SelectiveColumnReader*> payloadSet;
      payloadSet.reserve(payloadChildren.size());
      for (auto* child : payloadChildren) {
        payloadSet.insert(child);
      }

      const bool useLazy = twoPhaseIoState_->shouldUseLazy(
          delayedBytes, totalBytes, hasPushedPrimitiveFilter);
      if (useLazy) {
        ++twoPhaseIoState_->lazyRowGroupsScheduled;
        auto filterInput = input->clone();
        for (auto* child : tier0) {
          enqueueChildSubtree(child, index, *filterInput);
        }
        filterInput->load(dwio::common::LogType::STRIPE);

        std::shared_ptr<dwio::common::BufferedInput> extraFilterInput;
        std::unordered_set<const dwio::common::SelectiveColumnReader*>
            extraFilterSet;
        if (!tier1.empty()) {
          extraFilterInput = input->clone();
          extraFilterSet.reserve(tier1.size());
          for (auto* child : tier1) {
            enqueueChildSubtree(child, index, *extraFilterInput);
            extraFilterSet.insert(child);
          }
        }

        auto payloadInput = input->clone();
        for (auto* child : payloadChildren) {
          enqueueChildSubtree(child, index, *payloadInput);
        }
        return {
            std::move(filterInput),
            std::move(extraFilterInput),
            std::move(payloadInput),
            std::move(extraFilterSet),
            std::move(payloadSet),
            /*eligibleForAdaptive=*/true,
            /*scheduledLazy=*/true};
      }

      // Eager probe mode: preserve full async prefetch while still tracking
      // whether any payload column is actually materialized.
      auto eagerInput = input->clone();
      enqueueRowGroup(index, *eagerInput);
      eagerInput->load(dwio::common::LogType::STRIPE);
      return {
          std::move(eagerInput),
          nullptr,
          nullptr,
          {},
          std::move(payloadSet),
          /*eligibleForAdaptive=*/true,
          /*scheduledLazy=*/false};
    }
  }

  auto newInput = input->clone();
  enqueueRowGroup(index, *newInput);
  newInput->load(dwio::common::LogType::STRIPE);
  return {std::move(newInput), nullptr, nullptr, {}, {}, false, false};
}

void StructColumnReader::setActiveRowGroupInputs(const RowGroupInputs& inputs) {
  activeExtraFilterInput_ = inputs.extraFilterInput;
  activePayloadInput_ = inputs.payloadInput;
  activeExtraFilterChildren_ = inputs.extraFilterChildren;
  activePayloadChildren_ = inputs.payloadChildren;
  activeExtraFilterLoaded_ = false;
  activePayloadLoaded_ = false;
  activePayloadTouched_ = false;
  activeRowGroupEligible_ = inputs.eligibleForAdaptive;
  activeRowGroupScheduledLazy_ = inputs.scheduledLazy;
  activeRowGroupOpen_ = true;
}

void StructColumnReader::finalizeActiveRowGroup() {
  if (!activeRowGroupOpen_) {
    return;
  }
  activeRowGroupOpen_ = false;
  if (activeRowGroupEligible_ && twoPhaseIoState_) {
    twoPhaseIoState_->recordCompletedRowGroup(
        !activePayloadTouched_, activeRowGroupScheduledLazy_);
  }
}

void StructColumnReader::advanceFieldReader(
    dwio::common::SelectiveColumnReader* reader,
    int64_t /*offset*/) {
  if (activeExtraFilterInput_ && !activeExtraFilterLoaded_ &&
      activeExtraFilterChildren_.count(reader) > 0) {
    activeExtraFilterLoaded_ = true;
    activeExtraFilterInput_->load(dwio::common::LogType::STRIPE);
    return;
  }
  if (activePayloadChildren_.count(reader) > 0) {
    activePayloadTouched_ = true;
    if (activePayloadInput_ && !activePayloadLoaded_) {
      activePayloadLoaded_ = true;
      activePayloadInput_->load(dwio::common::LogType::STRIPE);
    }
  }
}

bool StructColumnReader::isRowGroupBuffered(
    uint32_t index,
    dwio::common::BufferedInput& input) {
  auto [offset, length] =
      formatData().as<ParquetData>().getRowGroupRegion(index);
  return input.isBuffered(offset, length);
}

void StructColumnReader::enqueueRowGroup(
    uint32_t index,
    dwio::common::BufferedInput& input) {
  for (auto& child : children_) {
    enqueueChildSubtree(child, index, input);
  }
}

void StructColumnReader::seekToRowGroup(int64_t index) {
  SelectiveStructColumnReader::seekToRowGroup(index);
  BufferPtr noBuffer;
  formatData_->as<ParquetData>().setNulls(noBuffer, 0);
  readOffset_ = 0;
  rowGroupOffset_ = formatData_->as<ParquetData>().rowGroupOffset(index);
  for (auto& child : children_) {
    child->seekToRowGroup(index);
  }
}

void StructColumnReader::seekToEndOfPresetNulls() {
  auto numUnread = formatData_->as<ParquetData>().presetNullsLeft();
  for (auto i = 0; i < children_.size(); ++i) {
    auto child = children_[i];
    if (!child) {
      continue;
    }

    if (child->fileType().type()->kind() != TypeKind::ROW) {
      child->seekTo(readOffset_ + numUnread, false);
    } else if (child->fileType().type()->kind() == TypeKind::ROW) {
      reinterpret_cast<StructColumnReader*>(child)->seekToEndOfPresetNulls();
    }
  }
  readOffset_ += numUnread;
  formatData_->as<ParquetData>().skipNulls(numUnread, false);
}

void StructColumnReader::setNullsFromRepDefs(PageReader& pageReader) {
  if (levelInfo_.def_level == 0) {
    return;
  }
  auto repDefRange = pageReader.repDefRange();
  int32_t numRepDefs = pageReader.repDefOutputSize(levelMode_, levelInfo_);
  auto bits = prepareRepDefNulls(numRepDefs);
  bits.values_read = pageReader.getLengthsAndNulls(
      levelMode_,
      levelInfo_,
      repDefRange.first,
      repDefRange.second,
      numRepDefs,
      nullptr,
      reinterpret_cast<uint64_t*>(bits.valid_bits),
      0);
  setNullsFromRepDefOutput(bits);
}

arrow::ValidityBitmapInputOutput StructColumnReader::prepareRepDefNulls(
    int32_t maxItems) {
  dwio::common::ensureCapacity<uint64_t>(
      nullsInReadRange_, bits::nwords(maxItems), &memoryPool_);
  arrow::ValidityBitmapInputOutput output;
  output.values_read_upper_bound = maxItems;
  output.values_read = 0;
  output.null_count = 0;
  output.valid_bits =
      reinterpret_cast<uint8_t*>(nullsInReadRange_->asMutable<uint64_t>());
  output.valid_bits_offset = 0;
  return output;
}

void StructColumnReader::setNullsFromRepDefOutput(
    const arrow::ValidityBitmapInputOutput& bits) {
  formatData_->as<ParquetData>().setNulls(
      nullsInReadRange(), static_cast<int32_t>(bits.values_read));
}

void StructColumnReader::filterRowGroups(
    uint64_t rowGroupSize,
    const dwio::common::StatsContext& context,
    dwio::common::FormatData::FilterRowGroupsResult& result,
    dwio::common::BufferedInput& input) const {
  for (const auto& child : children_) {
    child->filterRowGroups(rowGroupSize, context, result, input);
  }
}

} // namespace bytedance::bolt::parquet
