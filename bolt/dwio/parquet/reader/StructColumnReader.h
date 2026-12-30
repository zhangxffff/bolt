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
  std::shared_ptr<dwio::common::BufferedInput> filterInput;
  std::shared_ptr<dwio::common::BufferedInput> extraFilterInput;
  std::shared_ptr<dwio::common::BufferedInput> payloadInput;
  std::unordered_set<const dwio::common::SelectiveColumnReader*>
      extraFilterChildren;
  std::unordered_set<const dwio::common::SelectiveColumnReader*>
      payloadChildren;
  bool eligibleForAdaptive{false};
  bool scheduledLazy{false};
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

  /// Creates the streams for 'rowGroup'. When adaptive two-phase I/O is
  /// enabled on the root struct and the row group passes eligibility
  /// thresholds, 'filterInput' loads only small tier-0 filter columns eagerly
  /// while 'extraFilterInput' (tier 1) and 'payloadInput' (tier 2) are loaded
  /// on demand via advanceFieldReader(). In eager mode, payload membership is
  /// still tracked so skipped-payload row groups trigger the switch to lazy.
  RowGroupInputs loadRowGroup(
      uint32_t index,
      const std::shared_ptr<dwio::common::BufferedInput>& input);

  void setActiveRowGroupInputs(const RowGroupInputs& inputs);

  void finalizeActiveRowGroup();

  void advanceFieldReader(
      dwio::common::SelectiveColumnReader* reader,
      int64_t offset) override;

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

  bool isRowGroupBuffered(uint32_t index, dwio::common::BufferedInput& input);

  bool twoPhaseIoEnabled_{false};
  std::unordered_set<std::string> remainingFilterColumns_;
  std::shared_ptr<dwio::common::TwoPhaseIoAdaptiveState> twoPhaseIoState_;
  std::shared_ptr<dwio::common::BufferedInput> activeExtraFilterInput_;
  std::shared_ptr<dwio::common::BufferedInput> activePayloadInput_;
  std::unordered_set<const dwio::common::SelectiveColumnReader*>
      activeExtraFilterChildren_;
  std::unordered_set<const dwio::common::SelectiveColumnReader*>
      activePayloadChildren_;
  bool activeExtraFilterLoaded_{false};
  bool activePayloadLoaded_{false};
  bool activePayloadTouched_{false};
  bool activeRowGroupEligible_{false};
  bool activeRowGroupScheduledLazy_{false};
  bool activeRowGroupOpen_{false};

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
