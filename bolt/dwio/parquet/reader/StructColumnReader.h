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

#pragma once

#include <unordered_set>

#include "bolt/dwio/common/Options.h"
#include "bolt/dwio/common/SelectiveStructColumnReader.h"
#include "bolt/dwio/parquet/arrow/LevelConversion.h"
namespace bytedance::bolt::dwio::common {
class BufferedInput;
}
namespace bytedance::bolt::parquet {

enum class LevelMode;
class PageReader;
class ParquetParams;

struct RowGroupInputs {
  std::shared_ptr<dwio::common::BufferedInput> phase1Input;
  std::shared_ptr<dwio::common::BufferedInput> phase2Input;
  std::vector<dwio::common::SelectiveColumnReader*> phase1Children;
  std::vector<dwio::common::SelectiveColumnReader*> phase2Children;
  uint64_t phase1Bytes{0};
  uint64_t phase2Bytes{0};
  bool twoPhase{false};
  bool phase2Loaded{false};
};

class StructColumnReader : public dwio::common::SelectiveStructColumnReader {
 public:
  StructColumnReader(
      const dwio::common::ColumnReaderOptions& columnReaderOptions,
      const std::shared_ptr<const dwio::common::TypeWithId>& requestedType,
      const std::shared_ptr<const dwio::common::TypeWithId>& fileType,
      ParquetParams& params,
      common::ScanSpec& scanSpec,
      memory::MemoryPool& pool);

  void read(int64_t offset, const RowSet& rows, const uint64_t* incomingNulls)
      override;

  void seekToRowGroup(int64_t index) override;

  void releaseRowGroupReader();

  /// Creates the streams for 'rowGroup'. When intra-scan two-phase I/O is
  /// active and the row group passes eligibility thresholds, only Phase 1
  /// columns are enqueued and loaded eagerly; Phase 2 columns are deferred
  /// until materializeDeferredColumns() is called.
  RowGroupInputs loadRowGroup(
      uint32_t index,
      const std::shared_ptr<dwio::common::BufferedInput>& input);

  void activateRowGroup(
      uint32_t index,
      RowGroupInputs* rgInputs,
      const std::shared_ptr<dwio::common::BufferedInput>& baseInput);

  void finalizeActiveRowGroup(uint64_t rowsScanned, uint64_t rowsSurvived);

  bool isActiveTwoPhase() const {
    return activeTwoPhase_;
  }

  /// Reads only Phase 1 columns for the next 'numValues' rows, filling Phase 2
  /// projected slots with zero-cost null ConstantVector placeholders.
  void nextPhase1(
      uint64_t numValues,
      VectorPtr& result,
      const dwio::common::Mutation* mutation);

  /// Issues one coalesced load for all Phase 2 columns (if not yet loaded for
  /// this row group), seeks each to the pending batch offset, and decodes only
  /// surviving rows.
  bool materializeDeferredColumns(
      VectorPtr& output,
      const BufferPtr& remainingIndices,
      vector_size_t rowsRemaining,
      std::vector<bool>* materializedChannels);

  void clearPendingDeferredBatch() {
    hasPendingDeferredBatch_ = false;
    pendingPhase1Rows_.clear();
  }

  bool hasPendingDeferredBatch() const {
    return hasPendingDeferredBatch_;
  }

  /// Checks whether a newly added dynamic filter promoted any active Phase 2
  /// column into Phase 1. If so, loads Phase 2 immediately and switches the
  /// active row group to single-phase.
  bool handleDynamicFilterAdded();

  // No-op in Parquet. All readers switch row groups at the same time, there is
  // no on-demand skipping to a new row group.
  void advanceFieldReader(
      dwio::common::SelectiveColumnReader* /*reader*/,
      int64_t /*offset*/) override {}

  void setNullsFromRepDefs(PageReader& pageReader);
  const arrow::LevelInfo& levelInfo() const {
    return levelInfo_;
  }
  arrow::ValidityBitmapInputOutput prepareRepDefNulls(int32_t maxItems);
  void setNullsFromRepDefOutput(const arrow::ValidityBitmapInputOutput& bits);

  bool shouldReadChildrenEagerly() const override {
    return fileType_->isDCMap();
  }

  dwio::common::SelectiveColumnReader* FOLLY_NULLABLE childForRepDefs() const {
    return childForRepDefs_;
  }

  /// Nested struct readers all get null flags and lengths for
  /// contained repeated readers for each range of top level rows. At
  /// the end of a read() with filters in different members, some of
  /// which are structs themselves, different inner structs may be left
  /// on different rows. Before receiving the next set of
  /// nulls/lengths, the contained complex readers need to be
  /// positioned at the end of the last set of nulls/lengths.
  void seekToEndOfPresetNulls();

  void filterRowGroups(
      uint64_t rowGroupSize,
      const dwio::common::StatsContext&,
      dwio::common::FormatData::FilterRowGroupsResult&,
      dwio::common::BufferedInput& input) const override;

 private:
  dwio::common::SelectiveColumnReader* findBestLeaf();

  void enqueueRowGroup(uint32_t index, dwio::common::BufferedInput& input);

  static void enqueueChildSubtree(
      dwio::common::SelectiveColumnReader* child,
      uint32_t index,
      dwio::common::BufferedInput& input);

  bool isRootStruct() const;

  bool isPhase1Child(const dwio::common::SelectiveColumnReader* child) const;

  void ensurePhase2Loaded();

  void getValuesPhase1(const RowSet& rows, VectorPtr* result);

  bool isRowGroupBuffered(uint32_t index, dwio::common::BufferedInput& input);

  bool twoPhaseIoEnabled_{false};
  std::shared_ptr<dwio::common::TwoPhaseIoController> twoPhaseIoController_;

  // Active row group state (root struct only).
  uint32_t activeRowGroupIndex_{0};
  RowGroupInputs* activeRowGroupInputs_{nullptr};
  std::shared_ptr<dwio::common::BufferedInput> baseInput_;
  std::vector<dwio::common::SelectiveColumnReader*> activePhase1Children_;
  std::vector<dwio::common::SelectiveColumnReader*> activePhase2Children_;
  std::unordered_set<const dwio::common::SelectiveColumnReader*>
      activePhase2Set_;
  uint64_t activePhase2Bytes_{0};
  bool activeTwoPhase_{false};
  bool activeRowGroupWasTwoPhase_{false};
  bool activePhase2Loaded_{false};
  bool activeRowGroupOpen_{false};

  // Pending batch metadata between nextPhase1() and
  // materializeDeferredColumns() / recordDeferredBatchResult().
  int64_t pendingBatchOffset_{0};
  std::vector<vector_size_t> pendingPhase1Rows_;
  std::vector<vector_size_t> finalDeferredRows_;
  bool hasPendingDeferredBatch_{false};

  // Leaf column reader used for getting nullability information for
  // 'this'. This is nullptr for the root of a table.
  dwio::common::SelectiveColumnReader* FOLLY_NULLABLE childForRepDefs_{nullptr};

  // Mode for getting nulls from repdefs. kStructOverLists if 'this'
  // only has list children.
  LevelMode levelMode_;

  // The level information for extracting nulls for 'this' from the
  // repdefs in a leaf PageReader.
  arrow::LevelInfo levelInfo_;
};

} // namespace bytedance::bolt::parquet
