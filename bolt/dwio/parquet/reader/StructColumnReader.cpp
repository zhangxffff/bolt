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

#include "bolt/dwio/common/BufferedInput.h"
#include "bolt/dwio/common/SelectiveColumnReaderInternal.h"
#include "bolt/dwio/parquet/reader/ParquetColumnReader.h"
#include "bolt/dwio/parquet/reader/RepeatedColumnReader.h"
#include <numeric>
namespace bytedance::bolt::common {
class ScanSpec;
}
namespace bytedance::bolt::parquet {

namespace {

bool testFilterOnConstantLocal(const bolt::common::ScanSpec& spec) {
  if (spec.isConstant() && !spec.constantValue()->isNullAt(0)) {
    return true;
  }
  return !spec.hasFilter() || spec.testNull();
}

void fillRowVectorChildrenLocal(
    memory::MemoryPool& pool,
    const RowType& rowType,
    std::vector<VectorPtr>& children) {
  for (auto i = 0; i < children.size(); ++i) {
    const auto& type = rowType.childAt(i);
    if (type->isRow()) {
      std::vector<VectorPtr> innerChildren(type->size());
      fillRowVectorChildrenLocal(pool, type->asRow(), innerChildren);
      children[i] = std::make_shared<RowVector>(
          &pool, type, nullptr, 0, std::move(innerChildren));
    }
  }
}

VectorPtr tryReuseResultLocal(const VectorPtr& result) {
  if (result.use_count() != 1) {
    return nullptr;
  }
  switch (result->encoding()) {
    case VectorEncoding::Simple::ROW:
      result->reuseNulls();
      result->clearContainingLazyAndWrapped();
      return result;
    case VectorEncoding::Simple::LAZY: {
      auto& lazy = static_cast<const LazyVector&>(*result);
      if (!lazy.isLoaded()) {
        return nullptr;
      }
      return tryReuseResultLocal(lazy.loadedVectorShared());
    }
    case VectorEncoding::Simple::DICTIONARY:
      return tryReuseResultLocal(result->valueVector());
    default:
      return nullptr;
  }
}

void setConstantFieldLocal(
    const VectorPtr& constant,
    vector_size_t size,
    VectorPtr& field) {
  if (field && field->isConstantEncoding() && field.use_count() == 1 &&
      field->size() > 0 && field->equalValueAt(constant.get(), 0, 0)) {
    field->resize(size);
  } else {
    field = BaseVector::wrapInConstant(size, 0, constant);
  }
}

void setNullFieldLocal(
    vector_size_t size,
    VectorPtr& field,
    const TypePtr& type,
    memory::MemoryPool* pool) {
  if (field && field->isConstantEncoding() && field.use_count() == 1 &&
      field->size() > 0 && field->isNullAt(0)) {
    field->resize(size);
  } else {
    field = BaseVector::createNullConstant(type, size, pool);
  }
}

} // namespace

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
      twoPhaseIoController_(params.twoPhaseIoController()) {
  if (twoPhaseIoEnabled_ && !twoPhaseIoController_ && isRootStruct()) {
    twoPhaseIoController_ =
        std::make_shared<dwio::common::TwoPhaseIoController>();
    twoPhaseIoController_->enabled = true;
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
  activeRowGroupInputs_ = nullptr;
  baseInput_.reset();
  activePhase1Children_.clear();
  activePhase2Children_.clear();
  activePhase2Set_.clear();
  activePhase2Bytes_ = 0;
  activeTwoPhase_ = false;
  activeRowGroupWasTwoPhase_ = false;
  activePhase2Loaded_ = false;
  activeRowGroupOpen_ = false;
  hasPendingDeferredBatch_ = false;
  pendingPhase1Rows_.clear();
  finalDeferredRows_.clear();
}

void StructColumnReader::read(
    int64_t offset,
    const RowSet& rows,
    const uint64_t* /*incomingNulls*/) {
  if (twoPhaseIoEnabled_) {
    auto& fileType =
        *reinterpret_cast<const ParquetTypeWithId*>(&this->fileType());
    if (fileType.parent() && !fileType.parent()->parent()) {
      seekToEndOfPresetNulls();
      if (offset > readOffset_) {
        constexpr int64_t kRepDefSkipChunkRows = 4096;
        while (readOffset_ < offset) {
          auto chunk = static_cast<int32_t>(
              std::min<int64_t>(offset - readOffset_, kRepDefSkipChunkRows));
          ensureRepDefs(*this, chunk);
          skip(chunk);
          readOffset_ += chunk;
        }
      }
      ensureRepDefs(*this, rows.back() + 1);
    }
  } else {
    ensureRepDefs(*this, offset + rows.back() + 1 - readOffset_);
  }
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
  if (child == nullptr) {
    return true;
  }
  auto* spec = child->scanSpec();
  if (spec == nullptr) {
    return true;
  }
  if (spec->hasFilter() || !spec->projectOut() || spec->isConstant() ||
      spec->isRowIndex()) {
    return true;
  }
  if ((!twoPhaseIoController_ ||
       twoPhaseIoController_->remainingFilterEnabled) &&
      spec->usedInRemainingFilter()) {
    return true;
  }
  return false;
}

RowGroupInputs StructColumnReader::loadRowGroup(
    uint32_t index,
    const std::shared_ptr<dwio::common::BufferedInput>& input) {
  if (isRowGroupBuffered(index, *input)) {
    enqueueRowGroup(index, *input);
    RowGroupInputs result;
    result.phase1Input = input;
    return result;
  }

  if (twoPhaseIoEnabled_ && twoPhaseIoController_ &&
      twoPhaseIoController_->enabled && isRootStruct() &&
      !formatData_->hasNulls()) {
    // In SubfieldFilter-only mode (remainingFilterEnabled == false), only
    // activate two-phase I/O when at least one child has a pushed filter.
    bool hasPushedFilter = false;
    if (!twoPhaseIoController_->remainingFilterEnabled) {
      for (auto* child : children_) {
        if (child && child->scanSpec() && child->scanSpec()->hasFilter()) {
          hasPushedFilter = true;
          break;
        }
      }
    }
    if (twoPhaseIoController_->remainingFilterEnabled || hasPushedFilter) {
      std::vector<dwio::common::SelectiveColumnReader*> phase1;
      std::vector<dwio::common::SelectiveColumnReader*> phase2;
      phase1.reserve(children_.size());
      phase2.reserve(children_.size());
      uint64_t phase1Bytes = 0;
      uint64_t phase2Bytes = 0;

      for (auto* child : children_) {
        const uint64_t childBytes =
            child->formatData().as<ParquetData>().rowGroupCompressedBytes(
                index);
        if (isPhase1Child(child)) {
          phase1.push_back(child);
          phase1Bytes += childBytes;
        } else {
          phase2.push_back(child);
          phase2Bytes += childBytes;
        }
      }

      if (!phase1.empty() && !phase2.empty() &&
          twoPhaseIoController_->shouldUseTwoPhase(phase1Bytes, phase2Bytes)) {
        auto phase1Input = input->clone();
        for (auto* child : phase1) {
          enqueueChildSubtree(child, index, *phase1Input);
        }
        phase1Input->load(dwio::common::LogType::STRIPE);

        RowGroupInputs result;
        result.phase1Input = std::move(phase1Input);
        result.phase1Children = std::move(phase1);
        result.phase2Children = std::move(phase2);
        result.phase1Bytes = phase1Bytes;
        result.phase2Bytes = phase2Bytes;
        result.twoPhase = true;
        result.phase2Loaded = false;
        return result;
      }
    }
  }

  auto newInput = input->clone();
  enqueueRowGroup(index, *newInput);
  newInput->load(dwio::common::LogType::STRIPE);
  RowGroupInputs result;
  result.phase1Input = std::move(newInput);
  return result;
}

void StructColumnReader::activateRowGroup(
    uint32_t index,
    RowGroupInputs* rgInputs,
    const std::shared_ptr<dwio::common::BufferedInput>& baseInput) {
  activeRowGroupIndex_ = index;
  activeRowGroupInputs_ = rgInputs;
  baseInput_ = baseInput;
  activePhase1Children_.clear();
  activePhase2Children_.clear();
  activePhase2Set_.clear();
  activePhase2Bytes_ = 0;
  activeTwoPhase_ = false;
  activeRowGroupWasTwoPhase_ = false;
  activePhase2Loaded_ = false;
  activeRowGroupOpen_ = true;
  hasPendingDeferredBatch_ = false;
  pendingPhase1Rows_.clear();
  finalDeferredRows_.clear();

  if (rgInputs != nullptr && rgInputs->twoPhase) {
    activeTwoPhase_ = true;
    activeRowGroupWasTwoPhase_ = true;
    activePhase1Children_ = rgInputs->phase1Children;
    activePhase2Children_ = rgInputs->phase2Children;
    activePhase2Bytes_ = rgInputs->phase2Bytes;
    activePhase2Loaded_ = rgInputs->phase2Loaded;
    activePhase2Set_.reserve(activePhase2Children_.size());
    for (auto* child : activePhase2Children_) {
      activePhase2Set_.insert(child);
    }
  }
}

void StructColumnReader::finalizeActiveRowGroup(
    uint64_t rowsScanned,
    uint64_t rowsSurvived) {
  if (!activeRowGroupOpen_) {
    return;
  }
  activeRowGroupOpen_ = false;
  hasPendingDeferredBatch_ = false;
  pendingPhase1Rows_.clear();
  if (activeRowGroupWasTwoPhase_ && twoPhaseIoController_) {
    twoPhaseIoController_->recordRowGroupCompleted(
        activePhase2Loaded_, activePhase2Bytes_, rowsScanned, rowsSurvived);
  }
}

void StructColumnReader::ensurePhase2Loaded() {
  if (activePhase2Loaded_ || activePhase2Children_.empty()) {
    return;
  }
  BOLT_CHECK_NOT_NULL(baseInput_);
  BOLT_CHECK_NOT_NULL(activeRowGroupInputs_);

  auto phase2Input = baseInput_->clone();
  for (auto* child : activePhase2Children_) {
    enqueueChildSubtree(child, activeRowGroupIndex_, *phase2Input);
  }
  // Single coalesced load for all deferred Phase 2 columns in this row group.
  phase2Input->load(dwio::common::LogType::STRIPE);
  activeRowGroupInputs_->phase2Input = std::move(phase2Input);
  for (auto* child : activePhase2Children_) {
    child->seekToRowGroup(activeRowGroupIndex_);
  }
  activePhase2Loaded_ = true;
  activeRowGroupInputs_->phase2Loaded = true;
}

void StructColumnReader::nextPhase1(
    uint64_t numValues,
    VectorPtr& result,
    const dwio::common::Mutation* mutation) {
  auto oldSize = rows_.size();
  rows_.resize(numValues);
  if (numValues > oldSize) {
    std::iota(&rows_[oldSize], &rows_[rows_.size()], oldSize);
  }
  mutation_ = mutation;
  hasMutation_ = mutation && mutation->deletedRows;

  const int64_t batchStartOffset = readOffset_;
  numReads_ = scanSpec_->newRead();
  prepareRead<char>(batchStartOffset, rows_, nullptr);
  RowSet activeRows = rows_;
  if (hasMutation_) {
    BOLT_DCHECK(!nullsInReadRange_, "Only top level can have mutation");
    BOLT_DCHECK_EQ(
        rows_.back(), rows_.size() - 1, "Top level should have a dense row set");
    bits::forEachUnsetBit(
        mutation_->deletedRows, 0, rows_.back() + 1, [&](auto i) {
          addOutputRow(i);
        });
    if (outputRows_.empty()) {
      readOffset_ = batchStartOffset + numValues;
      lazyVectorReadOffset_ = batchStartOffset;
      pendingPhase1Rows_.clear();
      hasPendingDeferredBatch_ = false;
      getValuesPhase1({}, &result);
      return;
    }
    activeRows = outputRows_;
  }

  auto& childSpecs = scanSpec_->children();
  for (size_t i = 0; i < childSpecs.size(); ++i) {
    auto& childSpec = childSpecs[i];
    if (isChildConstant(*childSpec)) {
      if (!testFilterOnConstantLocal(*childSpec)) {
        activeRows = {};
        break;
      }
      continue;
    }
    auto fieldIndex = childSpec->subscript();
    auto* reader = children_.at(fieldIndex);
    if (activePhase2Set_.count(reader) > 0) {
      continue;
    }
    if (childSpec->hasFilter()) {
      SelectivityTimer timer(childSpec->selectivity(), activeRows.size());
      reader->resetInitTimeClocks();
      reader->read(batchStartOffset, activeRows, nullptr);
      timer.subtract(reader->initTimeClocks());
      activeRows = reader->outputRows();
      childSpec->selectivity().addOutput(activeRows.size());
      if (activeRows.empty()) {
        break;
      }
    } else {
      reader->read(batchStartOffset, activeRows, nullptr);
    }
  }

  setOutputRows(activeRows);
  pendingBatchOffset_ = batchStartOffset;
  pendingPhase1Rows_.assign(activeRows.begin(), activeRows.end());
  hasPendingDeferredBatch_ = !activeRows.empty();
  lazyVectorReadOffset_ = batchStartOffset;
  readOffset_ = batchStartOffset + numValues;
  getValuesPhase1(activeRows, &result);
}

void StructColumnReader::getValuesPhase1(
    const RowSet& rows,
    VectorPtr* result) {
  BOLT_CHECK_NOT_NULL(
      *result, "StructColumnReader::getValuesPhase1 expects non-null result");
  auto& rowType = result->get()->type()->asRow();
  BOLT_CHECK(
      result->get()->type()->isRow(),
      "Struct reader expects a result of type ROW.");

  if (auto reused = tryReuseResultLocal(*result)) {
    *result = std::move(reused);
  } else {
    std::vector<VectorPtr> children(rowType.size());
    fillRowVectorChildrenLocal(*result->get()->pool(), rowType, children);
    *result = std::make_shared<RowVector>(
        result->get()->pool(),
        result->get()->type(),
        nullptr,
        0,
        std::move(children));
  }

  auto* resultRow = static_cast<RowVector*>(result->get());
  resultRow->unsafeResize(rows.size());
  if (!rows.size()) {
    SelectiveColumnReader::resetWhenFilterAll();
    for (auto* child : activePhase1Children_) {
      if (child != nullptr) {
        child->resetWhenFilterAll();
      }
    }
    if (activePhase2Loaded_) {
      for (auto* child : activePhase2Children_) {
        if (child != nullptr) {
          child->resetWhenFilterAll();
        }
      }
    }
    return;
  }

  resultRow->clearNulls(0, rows.size());
  for (auto& childSpec : scanSpec_->children()) {
    if (!childSpec->projectOut()) {
      continue;
    }
    auto channel = childSpec->channel();
    auto& childResult = resultRow->childAt(channel);
    if (childSpec->isRowIndex() &&
        !fileType_->containsChild(childSpec->fieldName())) {
      BaseVector::prepareForReuse(childResult, rows.size());
      auto* flatVector =
          childResult->as<FlatVector<int64_t>>()->mutableRawValues();
      int64_t rowIndexBase = childSpec->getRowIndexBase() + rowGroupOffset_ +
          lazyVectorReadOffset_;
      for (size_t i = 0; i < rows.size(); ++i) {
        flatVector[i] = rowIndexBase + rows[i];
      }
      continue;
    }
    if (childSpec->isConstant()) {
      setConstantFieldLocal(
          childSpec->constantValue(), rows.size(), childResult);
      continue;
    }
    auto index = childSpec->subscript();
    if (index == kConstantChildSpecSubscript) {
      auto& childType = rowType.childAt(channel);
      setNullFieldLocal(rows.size(), childResult, childType, resultRow->pool());
      continue;
    }
    auto* reader = children_[index];
    if (activePhase2Set_.count(reader) > 0) {
      auto& childType = rowType.childAt(channel);
      setNullFieldLocal(rows.size(), childResult, childType, resultRow->pool());
      continue;
    }
    if (!childResult && dynamic_cast<StructColumnReader*>(reader) != nullptr) {
      auto targetType = reader->fileType().isDCMap()
          ? reader->fileType().type()
          : rowType.childAt(channel);
      if (targetType->isRow()) {
        std::vector<VectorPtr> innerChildren(targetType->size());
        fillRowVectorChildrenLocal(
            *resultRow->pool(), targetType->asRow(), innerChildren);
        childResult = std::make_shared<RowVector>(
            resultRow->pool(),
            targetType,
            nullptr,
            0,
            std::move(innerChildren));
      }
    }
    reader->getValues(rows, &childResult);
  }
  resultRow->updateContainsLazyNotLoaded();
}

bool StructColumnReader::materializeDeferredColumns(
    VectorPtr& output,
    const BufferPtr& remainingIndices,
    vector_size_t rowsRemaining,
    std::vector<bool>* materializedChannels) {
  if (!hasPendingDeferredBatch_ || rowsRemaining <= 0) {
    hasPendingDeferredBatch_ = false;
    pendingPhase1Rows_.clear();
    return false;
  }
  if (activePhase2Children_.empty()) {
    hasPendingDeferredBatch_ = false;
    pendingPhase1Rows_.clear();
    return false;
  }

  ensurePhase2Loaded();

  RowSet finalRows;
  if (remainingIndices != nullptr) {
    const auto* rawIndices = remainingIndices->as<vector_size_t>();
    finalDeferredRows_.resize(rowsRemaining);
    for (vector_size_t i = 0; i < rowsRemaining; ++i) {
      finalDeferredRows_[i] = pendingPhase1Rows_[rawIndices[i]];
    }
    finalRows = finalDeferredRows_;
  } else {
    BOLT_CHECK_EQ(
        rowsRemaining, static_cast<vector_size_t>(pendingPhase1Rows_.size()));
    finalRows = pendingPhase1Rows_;
  }

  auto* resultRow = output->asUnchecked<RowVector>();
  auto& rowType = resultRow->type()->asRow();
  for (auto& childSpec : scanSpec_->children()) {
    if (!childSpec->projectOut() || isChildConstant(*childSpec)) {
      continue;
    }
    auto index = childSpec->subscript();
    if (index == kConstantChildSpecSubscript) {
      continue;
    }
    auto* reader = children_.at(index);
    if (activePhase2Set_.count(reader) == 0) {
      continue;
    }
    reader->read(pendingBatchOffset_, finalRows, nullptr);
    auto channel = childSpec->channel();
    auto& childResult = resultRow->childAt(channel);
    auto& childType = rowType.childAt(channel);
    // Always allocate a fresh vector container when replacing the null
    // placeholder so previously emitted batches are never mutated.
    if (dynamic_cast<StructColumnReader*>(reader) != nullptr) {
      auto targetRowType = reader->fileType().isDCMap()
          ? reader->fileType().type()
          : childType;
      if (targetRowType->isRow()) {
        std::vector<VectorPtr> innerChildren(targetRowType->size());
        fillRowVectorChildrenLocal(
            *resultRow->pool(), targetRowType->asRow(), innerChildren);
        childResult = std::make_shared<RowVector>(
            resultRow->pool(),
            targetRowType,
            nullptr,
            0,
            std::move(innerChildren));
      } else {
        childResult.reset();
      }
    } else {
      childResult.reset();
    }
    reader->getValues(finalRows, &childResult);
    if (materializedChannels != nullptr &&
        channel < materializedChannels->size()) {
      (*materializedChannels)[channel] = true;
    }
  }

  hasPendingDeferredBatch_ = false;
  pendingPhase1Rows_.clear();
  return true;
}

bool StructColumnReader::handleDynamicFilterAdded() {
  if (!activeTwoPhase_ || activePhase2Children_.empty()) {
    return false;
  }
  bool promoted = false;
  for (auto* child : activePhase2Children_) {
    if (isPhase1Child(child)) {
      promoted = true;
      break;
    }
  }
  if (!promoted) {
    return false;
  }
  ensurePhase2Loaded();
  activeTwoPhase_ = false;
  activePhase1Children_ = children_;
  activePhase2Children_.clear();
  activePhase2Set_.clear();
  hasPendingDeferredBatch_ = false;
  pendingPhase1Rows_.clear();
  return true;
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
  if (activeTwoPhase_) {
    for (auto* child : activePhase1Children_) {
      if (child != nullptr) {
        child->seekToRowGroup(index);
      }
    }
    return;
  }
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
