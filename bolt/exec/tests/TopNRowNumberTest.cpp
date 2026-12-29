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

#include <array>
#include <filesystem>

#include "bolt/common/base/tests/GTestUtils.h"
#include "bolt/common/file/FileSystems.h"
#include "bolt/common/memory/MemoryArbitrator.h"
#include "bolt/exec/PlanNodeStats.h"
#include "bolt/exec/tests/utils/AssertQueryBuilder.h"
#include "bolt/exec/tests/utils/OperatorTestBase.h"
#include "bolt/exec/tests/utils/PlanBuilder.h"
#include "bolt/exec/tests/utils/TempDirectoryPath.h"
using namespace bytedance::bolt::exec::test;
namespace bytedance::bolt::exec {

namespace {

class TopNRowNumberTest : public OperatorTestBase {
 protected:
  TopNRowNumberTest() {
    filesystems::registerLocalFileSystem();
  }
};

TEST_F(TopNRowNumberTest, basic) {
  auto data = makeRowVector({
      // Partitioning key.
      makeFlatVector<int64_t>({1, 1, 2, 2, 1, 2, 1}),
      // Sorting key.
      makeFlatVector<int64_t>({77, 66, 55, 44, 33, 22, 11}),
      // Data.
      makeFlatVector<int64_t>({10, 20, 30, 40, 50, 60, 70}),
  });

  createDuckDbTable({data});

  auto testLimit = [&](auto limit) {
    // Emit row numbers.
    auto plan = PlanBuilder()
                    .values({data})
                    .topNRowNumber({"c0"}, {"c1"}, limit, true)
                    .planNode();
    assertQuery(
        plan,
        fmt::format(
            "SELECT * FROM (SELECT *, row_number() over (partition by c0 order by c1) as rn FROM tmp) "
            " WHERE rn <= {}",
            limit));

    // Do not emit row numbers.
    plan = PlanBuilder()
               .values({data})
               .topNRowNumber({"c0"}, {"c1"}, limit, false)
               .planNode();

    assertQuery(
        plan,
        fmt::format(
            "SELECT c0, c1, c2 FROM (SELECT *, row_number() over (partition by c0 order by c1) as rn FROM tmp) "
            " WHERE rn <= {}",
            limit));

    // No partitioning keys.
    plan = PlanBuilder()
               .values({data})
               .topNRowNumber({}, {"c1"}, limit, true)
               .planNode();
    assertQuery(
        plan,
        fmt::format(
            "SELECT * FROM (SELECT *, row_number() over (order by c1) as rn FROM tmp) "
            " WHERE rn <= {}",
            limit));
  };

  testLimit(1);
  testLimit(2);
  testLimit(3);
  testLimit(5);
}

TEST_F(TopNRowNumberTest, largeOutput) {
  // Make 10 vectors. Use different types for partitioning key, sorting key and
  // data. Use order of columns different from partitioning keys, followed by
  // sorting keys, followed by data.
  const vector_size_t size = 10'000;
  auto data = split(
      makeRowVector(
          {"d", "p", "s"},
          {
              // Data.
              makeFlatVector<float>(size, [](auto row) { return row; }),
              // Partitioning key.
              makeFlatVector<int16_t>(size, [](auto row) { return row % 7; }),
              // Sorting key.
              makeFlatVector<int32_t>(
                  size, [](auto row) { return (size - row) * 10; }),
          }),
      10);

  createDuckDbTable(data);

  auto spillDirectory = exec::test::TempDirectoryPath::create();

  auto testLimit = [&](auto limit) {
    SCOPED_TRACE(fmt::format("Limit: {}", limit));
    core::PlanNodeId topNRowNumberId;
    auto plan = PlanBuilder()
                    .values(data)
                    .topNRowNumber({"p"}, {"s"}, limit, true)
                    .capturePlanNodeId(topNRowNumberId)
                    .planNode();

    auto sql = fmt::format(
        "SELECT * FROM (SELECT *, row_number() over (partition by p order by s) as rn FROM tmp) "
        " WHERE rn <= {}",
        limit);
    AssertQueryBuilder(plan, duckDbQueryRunner_)
        .config(core::QueryConfig::kPreferredOutputBatchBytes, "1024")
        .assertResults(sql);

    // Spilling.
    {
      TestScopedSpillInjection scopedSpillInjection(100);
      auto task =
          AssertQueryBuilder(plan, duckDbQueryRunner_)
              .config(core::QueryConfig::kPreferredOutputBatchBytes, "1024")
              .config(core::QueryConfig::kSpillEnabled, "true")
              .config(core::QueryConfig::kTopNRowNumberSpillEnabled, "true")
              .spillDirectory(spillDirectory->path)
              .assertResults(sql);

      auto taskStats = exec::toPlanStats(task->taskStats());
      const auto& stats = taskStats.at(topNRowNumberId);

      ASSERT_GT(stats.spilledBytes, 0);
      ASSERT_GT(stats.spilledRows, 0);
      ASSERT_GT(stats.spilledFiles, 0);
      ASSERT_GT(stats.spilledPartitions, 0);
    }

    // No partitioning keys.
    plan = PlanBuilder()
               .values(data)
               .topNRowNumber({}, {"s"}, limit, true)
               .planNode();

    AssertQueryBuilder(plan, duckDbQueryRunner_)
        .config(core::QueryConfig::kPreferredOutputBatchBytes, "1024")
        .assertResults(fmt::format(
            "SELECT * FROM (SELECT *, row_number() over (order by s) as rn FROM tmp) "
            " WHERE rn <= {}",
            limit));
  };

  testLimit(1);
  testLimit(5);
  testLimit(100);
  testLimit(1000);
  testLimit(2000);
}

TEST_F(TopNRowNumberTest, preservesOrderAcrossOutputBatches) {
  const vector_size_t size = 50;
  auto data = makeRowVector({
      makeFlatVector<int64_t>(size, [](auto /*row*/) { return 1; }),
      makeFlatVector<int64_t>(size, [](auto row) { return row; }),
  });

  createDuckDbTable({data});

  auto plan = PlanBuilder()
                  .values({data})
                  .topNRowNumber({"c0"}, {"c1"}, size, true)
                  .planNode();

  auto sql = fmt::format(
      "SELECT * FROM ("
      "SELECT *, row_number() over (partition by c0 order by c1) AS row_number FROM tmp) "
      "WHERE row_number <= {} ORDER BY c0, c1",
      size);

  AssertQueryBuilder(plan, duckDbQueryRunner_)
      .config(core::QueryConfig::kPreferredOutputBatchBytes, "128")
      .assertResults(sql, std::vector<uint32_t>{0, 1});
}

TEST_F(TopNRowNumberTest, doesNotSpillBeforeOutputWithoutMemoryPressure) {
  const vector_size_t size = 1'000;
  auto data = split(
      makeRowVector({
          makeFlatVector<int64_t>(size, [](auto row) { return row % 100; }),
          makeFlatVector<int64_t>(size, [](auto row) { return size - row; }),
          makeFlatVector<int64_t>(size, [](auto row) { return row; }),
      }),
      10);

  createDuckDbTable(data);

  core::PlanNodeId topNRowNumberId;
  auto plan = PlanBuilder()
                  .values(data)
                  .topNRowNumber({"c0"}, {"c1"}, 10, true)
                  .capturePlanNodeId(topNRowNumberId)
                  .planNode();

  auto spillDirectory = exec::test::TempDirectoryPath::create();
  auto task = AssertQueryBuilder(plan, duckDbQueryRunner_)
                  .config(core::QueryConfig::kSpillEnabled, "true")
                  .config(core::QueryConfig::kTopNRowNumberSpillEnabled, "true")
                  .config(core::QueryConfig::kPreferredOutputBatchBytes, "128")
                  .spillDirectory(spillDirectory->path)
                  .assertResults(
                      "SELECT * FROM (SELECT *, row_number() over "
                      "(partition by c0 order by c1) as rn FROM tmp) "
                      "WHERE rn <= 10");

  auto taskStats = exec::toPlanStats(task->taskStats());
  const auto& stats = taskStats.at(topNRowNumberId);
  ASSERT_EQ(stats.spilledBytes, 0);
  ASSERT_EQ(stats.spilledRows, 0);
  ASSERT_EQ(stats.spilledFiles, 0);
  ASSERT_EQ(stats.spilledPartitions, 0);
}

TEST_F(TopNRowNumberTest, manyPartitions) {
  const vector_size_t size = 10'000;
  auto data = split(
      makeRowVector(
          {"d", "s", "p"},
          {
              // Data.
              makeFlatVector<int64_t>(
                  size, [](auto row) { return row; }, nullEvery(11)),
              // Sorting key.
              makeFlatVector<int64_t>(
                  size,
                  [](auto row) { return (size - row) * 10; },
                  [](auto row) { return row == 123; }),
              // Partitioning key. Make sure to spread rows from the same
              // partition across multiple batches to trigger de-dup logic when
              // reading back spilled data.
              makeFlatVector<int64_t>(
                  size, [](auto row) { return row % 5'000; }, nullEvery(7)),
          }),
      10);

  createDuckDbTable(data);

  auto spillDirectory = exec::test::TempDirectoryPath::create();

  auto testLimit = [&](auto limit, size_t outputBatchBytes = 1024) {
    SCOPED_TRACE(fmt::format("Limit: {}", limit));
    core::PlanNodeId topNRowNumberId;
    auto plan = PlanBuilder()
                    .values(data)
                    .topNRowNumber({"p"}, {"s"}, limit, true)
                    .capturePlanNodeId(topNRowNumberId)
                    .planNode();

    auto sql = fmt::format(
        "SELECT * FROM (SELECT *, row_number() over (partition by p order by s) as rn FROM tmp) "
        " WHERE rn <= {}",
        limit);
    assertQuery(plan, sql);

    // Spilling.
    {
      TestScopedSpillInjection scopedSpillInjection(100);
      auto task =
          AssertQueryBuilder(plan, duckDbQueryRunner_)
              .config(
                  core::QueryConfig::kPreferredOutputBatchBytes,
                  fmt::format("{}", outputBatchBytes))
              .config(core::QueryConfig::kSpillEnabled, "true")
              .config(core::QueryConfig::kTopNRowNumberSpillEnabled, "true")
              .spillDirectory(spillDirectory->path)
              .assertResults(sql);

      auto taskStats = exec::toPlanStats(task->taskStats());
      const auto& stats = taskStats.at(topNRowNumberId);

      ASSERT_GT(stats.spilledBytes, 0);
      ASSERT_GT(stats.spilledRows, 0);
      ASSERT_GT(stats.spilledFiles, 0);
      ASSERT_GT(stats.spilledPartitions, 0);
    }
  };

  testLimit(1);
  testLimit(2);
  testLimit(100);

  testLimit(1, 1);
}

TEST_F(TopNRowNumberTest, abandonPartialEarly) {
  auto data = makeRowVector(
      {"p", "s"},
      {
          makeFlatVector<int64_t>(1'000, [](auto row) { return row % 10; }),
          makeFlatVector<int64_t>(1'000, [](auto row) { return row; }),
      });

  createDuckDbTable({data});

  core::PlanNodeId topNRowNumberId;
  auto runPlan = [&](int32_t minRows) {
    auto plan = PlanBuilder()
                    .values(split(data, 10))
                    .topNRowNumber({"p"}, {"s"}, 99, false)
                    .capturePlanNodeId(topNRowNumberId)
                    .topNRowNumber({"p"}, {"s"}, 99, true)
                    .planNode();
    auto task =
        AssertQueryBuilder(plan, duckDbQueryRunner_)
            .config(
                core::QueryConfig::kAbandonPartialTopNRowNumberMinRows,
                fmt::format("{}", minRows))
            .config(core::QueryConfig::kAbandonPartialTopNRowNumberMinPct, "80")
            .assertResults(
                "SELECT * FROM (SELECT *, row_number() over (partition by p order by s) as rn FROM tmp) "
                "WHERE rn <= 99");

    return exec::toPlanStats(task->taskStats());
  };

  // Partial operator is abandoned after 2 input batches.
  {
    auto taskStats = runPlan(100);
    const auto& stats = taskStats.at(topNRowNumberId);
    ASSERT_EQ(stats.outputRows, 1'000);
    ASSERT_EQ(stats.customStats.at("abandonedPartial").sum, 1);
  }

  // Partial operator continues for all of input.
  {
    auto taskStats = runPlan(100'000);
    const auto& stats = taskStats.at(topNRowNumberId);
    ASSERT_EQ(stats.outputRows, 990);
    ASSERT_EQ(stats.customStats.count("abandonedPartial"), 0);
  }
}

TEST_F(TopNRowNumberTest, planNodeValidation) {
  auto data = makeRowVector(
      ROW({"a", "b", "c", "d", "e"},
          {
              BIGINT(),
              BIGINT(),
              BIGINT(),
              BIGINT(),
              BIGINT(),
          }),
      10);

  auto plan = [&](const std::vector<std::string>& partitionKeys,
                  const std::vector<std::string>& sortingKeys,
                  int32_t limit = 10) {
    PlanBuilder()
        .values({data})
        .topNRowNumber(partitionKeys, sortingKeys, limit, true)
        .planNode();
  };

  BOLT_ASSERT_THROW(
      plan({"a", "a"}, {"b"}),
      "Partitioning keys must be unique. Found duplicate key: a");

  BOLT_ASSERT_THROW(
      plan({"a", "b"}, {"c", "d", "c"}),
      "Sorting keys must be unique and not overlap with partitioning keys. Found duplicate key: c");

  BOLT_ASSERT_THROW(
      plan({"a", "b"}, {"c", "b"}),
      "Sorting keys must be unique and not overlap with partitioning keys. Found duplicate key: b");

  //   BOLT_ASSERT_THROW(
  //       plan({"a", "b"}, {}), "Number of sorting keys must be greater than
  //       zero");

  BOLT_ASSERT_THROW(
      plan({"a", "b"}, {"c"}, -5), "Limit must be greater than zero");

  BOLT_ASSERT_THROW(
      plan({"a", "b"}, {"c"}, 0), "Limit must be greater than zero");
}

TEST_F(TopNRowNumberTest, maxSpillBytes) {
  const auto rowType =
      ROW({"c0", "c1", "c2"}, {INTEGER(), INTEGER(), VARCHAR()});
  const auto vectors = createVectors(rowType, 1024, 15 << 20);
  auto planNodeIdGenerator = std::make_shared<core::PlanNodeIdGenerator>();
  auto plan = PlanBuilder(planNodeIdGenerator)
                  .values(vectors)
                  .topNRowNumber({"c0"}, {"c1"}, 100, true)
                  .planNode();
  struct {
    int32_t maxSpilledBytes;
    bool expectedExceedLimit;
    std::string debugString() const {
      return fmt::format("maxSpilledBytes {}", maxSpilledBytes);
    }
  } testSettings[] = {{1 << 30, false}, {13 << 20, true}, {0, false}};

  auto spillDirectory = exec::test::TempDirectoryPath::create();
  auto queryCtx = core::QueryCtx::create(executor_.get());

  for (const auto& testData : testSettings) {
    SCOPED_TRACE(testData.debugString());
    try {
      TestScopedSpillInjection scopedSpillInjection(100);
      AssertQueryBuilder(plan)
          .spillDirectory(spillDirectory->path)
          .queryCtx(queryCtx)
          .config(core::QueryConfig::kSpillEnabled, "true")
          .config(core::QueryConfig::kTopNRowNumberSpillEnabled, "true")
          .config(
              core::QueryConfig::kMaxSpillBytes,
              std::to_string(testData.maxSpilledBytes))
          .copyResults(pool_.get());
      ASSERT_FALSE(testData.expectedExceedLimit);
    } catch (const BoltRuntimeError& e) {
      ASSERT_TRUE(testData.expectedExceedLimit);
      ASSERT_NE(
          e.message().find(
              "Query exceeded per-query local spill limit of 13.00MB"),
          std::string::npos);
      ASSERT_EQ(
          e.errorCode(), bytedance::bolt::error_code::kSpillLimitExceeded);
    }
  }
}

TEST_F(TopNRowNumberTest, withoutSortingKeys) {
  auto limit = 10;
  core::PlanNodeId topNRowNumberId;
  auto data = split(
      makeRowVector(
          {"a", "b", "c", "d", "e"},
          {
              makeFlatVector<int64_t>(limit, [](auto row) { return row; }),
              makeFlatVector<int64_t>(limit, [](auto row) { return row; }),
              makeFlatVector<int64_t>(limit, [](auto row) { return row; }),
              makeFlatVector<int64_t>(limit, [](auto row) { return row; }),
              makeFlatVector<int64_t>(limit, [](auto row) { return row; }),
          }),
      10);

  auto plan = PlanBuilder()
                  .values(data)
                  .topNRowNumber({"a", "b"}, {}, limit, true)
                  .capturePlanNodeId(topNRowNumberId)
                  .planNode();

  createDuckDbTable(data);
  auto sql = fmt::format(
      "SELECT * FROM (SELECT *, row_number() over (partition by a,b) as rn FROM tmp) "
      " WHERE rn <= {}",
      limit);
  assertQuery(plan, sql);
}

TEST_F(TopNRowNumberTest, radixDenseComplexPayloadAndSpill) {
  auto spillDirectory = exec::test::TempDirectoryPath::create();
  constexpr vector_size_t kNumRows = 600;
  std::vector<std::string> pkStrings;
  std::vector<std::string> strPayloadStrings;
  std::vector<std::string> mapValStrings;
  pkStrings.reserve(kNumRows);
  strPayloadStrings.reserve(kNumRows);
  mapValStrings.reserve(kNumRows * 3);
  for (vector_size_t r = 0; r < kNumRows; ++r) {
    pkStrings.push_back(fmt::format("key_{:03d}_payload_prefix", r % 45));
    strPayloadStrings.push_back(
        r % 3 == 0
            ? fmt::format("wide_string_value_{}_{}", r, std::string(40, 'x'))
            : fmt::format("s{}", r));
    for (int i = 0; i < 3; ++i) {
      mapValStrings.push_back(fmt::format("mv_{}_{}", r, i));
    }
  }
  std::vector<RowVectorPtr> batches;
  for (int b = 0; b < 3; ++b) {
    const vector_size_t n = kNumRows / 3;
    const vector_size_t base = b * n;
    auto pk = makeFlatVector<StringView>(
        n,
        [&pkStrings, base](auto row) { return StringView(pkStrings[base + row]); },
        [base](auto row) { return (base + row) % 29 == 0; });
    auto sk = makeFlatVector<int64_t>(
        n,
        [base](auto row) { return (base + row) * 17 % 997; },
        [base](auto row) { return (base + row) % 19 == 0; });
    auto strPayload = makeFlatVector<StringView>(
        n,
        [&strPayloadStrings, base](auto row) {
          return StringView(strPayloadStrings[base + row]);
        },
        [base](auto row) { return (base + row) % 11 == 0; });
    auto arrPayload = makeArrayVector<int32_t>(
        n,
        [base](auto row) { return (base + row) % 4; },
        [base](auto row, auto i) { return static_cast<int32_t>((base + row) + i); },
        [base](auto row) { return (base + row) % 7 == 0; });
    auto mapPayload = makeMapVector<int32_t, StringView>(
        n,
        [base](auto row) { return (base + row) % 3; },
        [](auto idx) { return static_cast<int32_t>(idx % 3); },
        [&mapValStrings, base](auto idx) {
          return StringView(mapValStrings[(base * 3 + idx) % mapValStrings.size()]);
        },
        [base](auto row) { return (base + row) % 13 == 0; });
    batches.push_back(makeRowVector(
        {"pk", "sk", "s", "a", "m"},
        {pk, sk, strPayload, arrPayload, mapPayload}));
  }

  createDuckDbTable(batches);
  for (int32_t limit : {1, 3}) {
    for (bool generateRn : {true, false}) {
      SCOPED_TRACE(fmt::format("limit={}, rn={}", limit, generateRn));
      core::PlanNodeId topNId;
      auto plan = PlanBuilder()
                      .values(batches)
                      .topNRowNumber({"pk"}, {"sk"}, limit, generateRn)
                      .capturePlanNodeId(topNId)
                      .planNode();
      auto sql = generateRn
          ? fmt::format(
                "SELECT * FROM (SELECT *, row_number() over (partition by pk order by sk) as rn FROM tmp) WHERE rn <= {}",
                limit)
          : fmt::format(
                "SELECT pk, sk, s, a, m FROM (SELECT *, row_number() over (partition by pk order by sk) as rn FROM tmp) WHERE rn <= {}",
                limit);

      // In-memory fast path.
      AssertQueryBuilder(plan, duckDbQueryRunner_)
          .config(core::QueryConfig::kTopNRowNumberRadixDenseEnabled, "true")
          .assertResults(sql);

      // Forced spill fast path.
      TestScopedSpillInjection scopedSpillInjection(100);
      auto task = AssertQueryBuilder(plan, duckDbQueryRunner_)
                      .config(
                          core::QueryConfig::kTopNRowNumberRadixDenseEnabled,
                          "true")
                      .config(core::QueryConfig::kSpillEnabled, "true")
                      .config(
                          core::QueryConfig::kTopNRowNumberSpillEnabled, "true")
                      .spillDirectory(spillDirectory->path)
                      .assertResults(sql);
      auto taskStats = exec::toPlanStats(task->taskStats());
      ASSERT_GT(taskStats.at(topNId).spilledBytes, 0);
      ASSERT_GT(taskStats.at(topNId).spilledRows, 0);
      ASSERT_GT(taskStats.at(topNId).spilledPartitions, 0);
    }
  }
}

TEST_F(TopNRowNumberTest, radixDenseFloatSkAndFloatPkFallback) {
  auto spillDirectory = exec::test::TempDirectoryPath::create();
  auto data = makeRowVector(
      {"pk_i", "pk_d", "sk_d", "val"},
      {
          makeFlatVector<int64_t>({1, 1, 1, 2, 2, 2, 1, 2}),
          makeFlatVector<double>({1.0, 1.0, 2.0, 2.0, -0.0, +0.0, 3.0, 3.0}),
          makeFlatVector<double>(
              {3.0,
               std::numeric_limits<double>::quiet_NaN(),
               1.5,
               -0.0,
               2.5,
               +0.0,
               std::numeric_limits<double>::infinity(),
               -std::numeric_limits<double>::infinity()}),
          makeFlatVector<int64_t>({10, 20, 30, 40, 50, 60, 70, 80}),
      });
  createDuckDbTable({data});

  // Float SK uses RadixDense path cleanly (comparePhysical).
  // Use secondary sort key "val" so -0.0 == +0.0 tie breaks deterministically.
  {
    auto plan = PlanBuilder()
                    .values(split(data, 2))
                    .topNRowNumber({"pk_i"}, {"sk_d", "val"}, 2, true)
                    .planNode();
    auto sql =
        "SELECT * FROM (SELECT *, row_number() over (partition by pk_i order by sk_d, val) as rn FROM tmp) WHERE rn <= 2";
    AssertQueryBuilder(plan, duckDbQueryRunner_)
        .config(core::QueryConfig::kTopNRowNumberRadixDenseEnabled, "true")
        .assertResults(sql);

    TestScopedSpillInjection scopedSpillInjection(100);
    AssertQueryBuilder(plan, duckDbQueryRunner_)
        .config(core::QueryConfig::kTopNRowNumberRadixDenseEnabled, "true")
        .config(core::QueryConfig::kSpillEnabled, "true")
        .config(core::QueryConfig::kTopNRowNumberSpillEnabled, "true")
        .spillDirectory(spillDirectory->path)
        .assertResults(sql);
  }

  // Float PK falls back to legacy path (-0.0 == +0.0).
  {
    auto plan = PlanBuilder()
                    .values(split(data, 2))
                    .topNRowNumber({"pk_d"}, {"val"}, 1, true)
                    .planNode();
    auto sql =
        "SELECT * FROM (SELECT *, row_number() over (partition by pk_d order by val) as rn FROM tmp) WHERE rn <= 1";
    AssertQueryBuilder(plan, duckDbQueryRunner_)
        .config(core::QueryConfig::kTopNRowNumberRadixDenseEnabled, "true")
        .assertResults(sql);
  }

  // Explicit opt-out matches legacy path.
  {
    auto plan = PlanBuilder()
                    .values(split(data, 2))
                    .topNRowNumber({"pk_i"}, {"val"}, 2, true)
                    .planNode();
    auto sql =
        "SELECT * FROM (SELECT *, row_number() over (partition by pk_i order by val) as rn FROM tmp) WHERE rn <= 2";
    AssertQueryBuilder(plan, duckDbQueryRunner_)
        .config(core::QueryConfig::kTopNRowNumberRadixDenseEnabled, "false")
        .assertResults(sql);
  }
}

TEST_F(TopNRowNumberTest, radixDenseLegacyParityAndNoPayload) {
  auto spillDirectory = exec::test::TempDirectoryPath::create();
  auto data = makeRowVector(
      {"pk", "sk"},
      {
          makeFlatVector<int64_t>(200, [](auto row) { return row % 20; }),
          makeFlatVector<int64_t>(200, [](auto row) { return 200 - row; }),
      });
  createDuckDbTable({data});

  auto plan = PlanBuilder()
                  .values(split(data, 4))
                  .topNRowNumber({"pk"}, {"sk"}, 1, true)
                  .planNode();
  auto sql =
      "SELECT * FROM (SELECT *, row_number() over (partition by pk order by sk) as rn FROM tmp) WHERE rn <= 1";
  AssertQueryBuilder(plan, duckDbQueryRunner_)
      .config(core::QueryConfig::kTopNRowNumberRadixDenseEnabled, "true")
      .assertResults(sql);

  TestScopedSpillInjection scopedSpillInjection(100);
  AssertQueryBuilder(plan, duckDbQueryRunner_)
      .config(core::QueryConfig::kTopNRowNumberRadixDenseEnabled, "true")
      .config(core::QueryConfig::kSpillEnabled, "true")
      .config(core::QueryConfig::kTopNRowNumberSpillEnabled, "true")
      .spillDirectory(spillDirectory->path)
      .assertResults(sql);
}

TEST_F(TopNRowNumberTest, radixDenseHighDedupAndCompaction) {
  constexpr int32_t kBatches = 12;
  constexpr vector_size_t kBatchSize = 512;
  std::vector<std::string> payloadStrings;
  payloadStrings.reserve(kBatches * kBatchSize);
  for (int32_t b = 0; b < kBatches; ++b) {
    for (vector_size_t r = 0; r < kBatchSize; ++r) {
      payloadStrings.push_back(
          fmt::format("b{}_r{}_{}", b, r, std::string(1024, 'a')));
    }
  }
  std::vector<RowVectorPtr> batches;
  for (int32_t b = 0; b < kBatches; ++b) {
    const vector_size_t base = b * kBatchSize;
    batches.push_back(makeRowVector(
        {"pk", "sk", "payload"},
        {
            makeFlatVector<int64_t>(
                kBatchSize, [](auto row) { return row % 16; }),
            makeFlatVector<int64_t>(
                kBatchSize,
                [b](auto row) { return (kBatches - b) * 10000 - row; }),
            makeFlatVector<StringView>(
                kBatchSize,
                [&payloadStrings, base](auto row) {
                  return StringView(payloadStrings[base + row]);
                }),
        }));
  }
  createDuckDbTable(batches);
  auto plan = PlanBuilder()
                  .values(batches)
                  .topNRowNumber({"pk"}, {"sk"}, 1, true)
                  .planNode();
  auto sql =
      "SELECT * FROM (SELECT *, row_number() over (partition by pk order by sk) as rn FROM tmp) WHERE rn <= 1";
  AssertQueryBuilder(plan, duckDbQueryRunner_)
      .config(core::QueryConfig::kTopNRowNumberRadixDenseEnabled, "true")
      .assertResults(sql);
}

TEST_F(TopNRowNumberTest, radixDenseRecursiveSpill) {
  auto spillDirectory = exec::test::TempDirectoryPath::create();
  constexpr int32_t kNumBatches = 16;
  constexpr vector_size_t kBatchSize = 256;
  std::vector<std::string> payloadStrings;
  payloadStrings.reserve(kNumBatches * kBatchSize);
  for (int32_t b = 0; b < kNumBatches; ++b) {
    for (vector_size_t r = 0; r < kBatchSize; ++r) {
      const auto id = b * kBatchSize + r;
      payloadStrings.push_back(
          fmt::format("rec_{:05d}_{}", id, std::string(1200, static_cast<char>('a' + (id % 26)))));
    }
  }
  std::vector<RowVectorPtr> batches;
  for (int32_t b = 0; b < kNumBatches; ++b) {
    const vector_size_t base = b * kBatchSize;
    batches.push_back(makeRowVector(
        {"pk", "sk", "payload"},
        {
            makeFlatVector<int64_t>(
                kBatchSize, [base](auto row) { return (base + row) % 1024; }),
            makeFlatVector<int64_t>(
                kBatchSize,
                [base](auto row) { return ((base + row) * 37) % 10007; }),
            makeFlatVector<StringView>(
                kBatchSize,
                [&payloadStrings, base](auto row) {
                  return StringView(payloadStrings[base + row]);
                }),
        }));
  }
  createDuckDbTable(batches);
  for (int32_t limit : {1, 3}) {
    SCOPED_TRACE(fmt::format("limit={}", limit));
    core::PlanNodeId topNId;
    auto plan = PlanBuilder()
                    .values(batches)
                    .topNRowNumber({"pk"}, {"sk"}, limit, true)
                    .capturePlanNodeId(topNId)
                    .planNode();
    auto sql = fmt::format(
        "SELECT * FROM (SELECT *, row_number() over (partition by pk order by sk) as rn FROM tmp) WHERE rn <= {}",
        limit);
    TestScopedSpillInjection scopedSpillInjection(100);
    auto task = AssertQueryBuilder(plan, duckDbQueryRunner_)
                    .config(
                        core::QueryConfig::kTopNRowNumberRadixDenseEnabled,
                        "true")
                    .config(core::QueryConfig::kSpillEnabled, "true")
                    .config(core::QueryConfig::kTopNRowNumberSpillEnabled, "true")
                    .config(core::QueryConfig::kMaxSpillLevel, "3")
                    .config(
                        core::QueryConfig::kSpillNumPartitionBits, "2")
                    .spillDirectory(spillDirectory->path)
                    .maxDrivers(1)
                    .assertResults(sql);
    auto taskStats = exec::toPlanStats(task->taskStats());
    ASSERT_GT(taskStats.at(topNId).spilledBytes, 0);
    ASSERT_GT(taskStats.at(topNId).spilledRows, 0);
    ASSERT_GT(taskStats.at(topNId).spilledPartitions, 0);
  }
}

TEST_F(TopNRowNumberTest, radixDenseReclaimDuringOutput) {
  auto spillDirectory = exec::test::TempDirectoryPath::create();
  constexpr vector_size_t kNumRows = 480;
  std::vector<std::string> pkStrings;
  std::vector<std::string> payloadStrings;
  std::vector<std::string> mapValStrings;
  pkStrings.reserve(kNumRows);
  payloadStrings.reserve(kNumRows);
  mapValStrings.reserve(kNumRows * 2);
  for (vector_size_t r = 0; r < kNumRows; ++r) {
    pkStrings.push_back(fmt::format("reclaim_pk_{:03d}_long_prefix", r % 32));
    payloadStrings.push_back(
        fmt::format("pay_{:04d}_{}", r, std::string(120, static_cast<char>('a' + (r % 26)))));
    mapValStrings.push_back(fmt::format("mv0_{}", r));
    mapValStrings.push_back(fmt::format("mv1_{}", r));
  }
  auto pk = makeFlatVector<StringView>(
      kNumRows, [&pkStrings](auto row) { return StringView(pkStrings[row]); });
  auto sk = makeFlatVector<int64_t>(
      kNumRows, [](auto row) { return (row * 43) % 997; });
  auto strCol = makeFlatVector<StringView>(
      kNumRows,
      [&payloadStrings](auto row) { return StringView(payloadStrings[row]); });
  auto arrCol = makeArrayVector<int32_t>(
      kNumRows,
      [](auto row) { return (row % 3) + 1; },
      [](auto row, auto i) { return static_cast<int32_t>(row + i); });
  auto mapCol = makeMapVector<int32_t, StringView>(
      kNumRows,
      [](auto /*row*/) { return 2; },
      [](auto idx) { return static_cast<int32_t>(idx % 2); },
      [&mapValStrings](auto idx) { return StringView(mapValStrings[idx]); });
  auto data = makeRowVector({"pk", "sk", "s", "a", "m"}, {pk, sk, strCol, arrCol, mapCol});
  createDuckDbTable({data});

  for (int32_t limit : {1, 3}) {
    SCOPED_TRACE(fmt::format("limit={}", limit));
    core::PlanNodeId topNId;
    auto plan = PlanBuilder()
                    .values(split(data, 4))
                    .topNRowNumber({"pk"}, {"sk"}, limit, true)
                    .capturePlanNodeId(topNId)
                    .planNode();
    auto sql = fmt::format(
        "SELECT * FROM (SELECT *, row_number() over (partition by pk order by sk) as rn FROM tmp) WHERE rn <= {}",
        limit);

    auto expected = AssertQueryBuilder(plan, duckDbQueryRunner_)
                        .config(
                            core::QueryConfig::kTopNRowNumberRadixDenseEnabled,
                            "false")
                        .assertResults(sql);
    auto expectedVec = AssertQueryBuilder(plan)
                           .config(
                               core::QueryConfig::kTopNRowNumberRadixDenseEnabled,
                               "false")
                           .copyResults(pool_.get());

    // Run manually with tiny output batches so reclaim() fires mid-output
    // (including mid-partition for limit=3). Declare queryCtx before results so
    // output vectors backed by the task pool are destroyed before queryCtx.
    auto queryCtx = core::QueryCtx::create(
        nullptr,
        core::QueryConfig({
            {core::QueryConfig::kTopNRowNumberRadixDenseEnabled, "true"},
            {core::QueryConfig::kSpillEnabled, "true"},
            {core::QueryConfig::kTopNRowNumberSpillEnabled, "true"},
            {core::QueryConfig::kPreferredOutputBatchBytes, "512"},
        }));
    std::vector<RowVectorPtr> results;
    CursorParameters params;
    params.planNode = plan;
    params.maxDrivers = 1;
    params.queryCtx = queryCtx;
    params.spillDirectory = spillDirectory->path;
    params.serialExecution = true;
    params.bufferedBytes = 0;

    auto cursor = TaskCursor::create(params);
    auto task = cursor->task();
    bool reclaimedMidOutput = false;
    while (cursor->moveNext()) {
      results.push_back(cursor->current());
      if (!reclaimedMidOutput) {
        const auto bytesBefore = task->pool()->currentBytes();
        memory::MemoryReclaimer::Stats rstats;
        {
          memory::ScopedMemoryArbitrationContext arbitrationContext(
              task->pool());
          task->pool()->reclaim(0, 0, rstats);
        }
        const auto bytesAfter = task->pool()->currentBytes();
        EXPECT_LT(bytesAfter, bytesBefore);
        reclaimedMidOutput = true;
      }
    }
    ASSERT_TRUE(reclaimedMidOutput);
    ASSERT_TRUE(assertEqualResults({expectedVec}, results));

    auto taskStats = exec::toPlanStats(task->taskStats());
    ASSERT_GT(taskStats.at(topNId).spilledBytes, 0);
    ASSERT_GT(taskStats.at(topNId).spilledRows, 0);
    results.clear();
    cursor.reset();
    task.reset();
  }
}

TEST_F(TopNRowNumberTest, radixDenseIntPkAndIntSkFastPath) {
  auto spillDirectory = exec::test::TempDirectoryPath::create();
  constexpr vector_size_t kNumRows = 400;
  std::vector<std::string> payStrings;
  payStrings.reserve(kNumRows);
  for (vector_size_t r = 0; r < kNumRows; ++r) {
    payStrings.push_back(fmt::format("p_{:04d}", r));
  }

  // Include NULL PK, NULL SK, INT64_MIN/MAX, INT32_MIN/MAX, and 0xFFFFFFFFLL
  // (which must not collide with kInvalidSlot sentinel).
  auto pk64 = makeFlatVector<int64_t>(
      kNumRows,
      [](auto r) {
        if (r % 13 == 0) {
          return static_cast<int64_t>(0xFFFFFFFFLL);
        }
        if (r % 17 == 0) {
          return std::numeric_limits<int64_t>::min();
        }
        if (r % 19 == 0) {
          return std::numeric_limits<int64_t>::max();
        }
        return static_cast<int64_t>(r % 23);
      },
      nullEvery(11));
  auto sk64 = makeFlatVector<int64_t>(
      kNumRows,
      [](auto r) {
        if (r % 15 == 0) {
          return static_cast<int64_t>(0xFFFFFFFFLL);
        }
        if (r % 21 == 0) {
          return std::numeric_limits<int64_t>::min();
        }
        if (r % 23 == 0) {
          return std::numeric_limits<int64_t>::max();
        }
        return static_cast<int64_t>((r * 37) % 101 - 50);
      },
      nullEvery(7));
  auto pk32 = makeFlatVector<int32_t>(
      kNumRows,
      [](auto r) {
        if (r % 13 == 0) {
          return std::numeric_limits<int32_t>::min();
        }
        if (r % 17 == 0) {
          return std::numeric_limits<int32_t>::max();
        }
        return static_cast<int32_t>(r % 19);
      },
      nullEvery(9));
  auto sk32 = makeFlatVector<int32_t>(
      kNumRows,
      [](auto r) {
        if (r % 15 == 0) {
          return std::numeric_limits<int32_t>::min();
        }
        if (r % 19 == 0) {
          return std::numeric_limits<int32_t>::max();
        }
        return static_cast<int32_t>((r * 29) % 73 - 36);
      },
      nullEvery(8));
  auto tie = makeFlatVector<int64_t>(
      kNumRows, [](auto r) { return static_cast<int64_t>(r); });
  auto pay = makeFlatVector<StringView>(
      kNumRows, [&payStrings](auto r) { return StringView(payStrings[r]); });

  auto data = makeRowVector(
      {"pk64", "sk64", "pk32", "sk32", "tie", "pay"},
      {pk64, sk64, pk32, sk32, tie, pay});

  // Also test dictionary-wrapped batches to exercise non-flat decode path.
  std::vector<RowVectorPtr> batches = split(data, 8);
  std::vector<RowVectorPtr> dictBatches;
  for (const auto& b : batches) {
    const auto n = b->size();
    auto idxBuf = AlignedBuffer::allocate<vector_size_t>(n, pool_.get());
    auto* rawIdx = idxBuf->asMutable<vector_size_t>();
    for (vector_size_t i = 0; i < n; ++i) {
      rawIdx[i] = n - 1 - i;
    }
    std::vector<VectorPtr> cols;
    cols.reserve(b->childrenSize());
    for (size_t c = 0; c < b->childrenSize(); ++c) {
      cols.push_back(BaseVector::wrapInDictionary(
          nullptr, idxBuf, n, b->childAt(c)));
    }
    dictBatches.push_back(
        std::make_shared<RowVector>(pool_.get(), b->type(), nullptr, n, cols));
  }

  const std::vector<std::pair<std::string, std::string>> keyPairs = {
      {"pk64", "sk64"},
      {"pk32", "sk32"},
      {"pk64", "sk32"},
      {"pk32", "sk64"},
  };
  const std::vector<std::string> sortSpecs = {
      "ASC NULLS FIRST",
      "ASC NULLS LAST",
      "DESC NULLS FIRST",
      "DESC NULLS LAST",
  };

  for (const auto& [pkCol, skCol] : keyPairs) {
    for (const auto& spec : sortSpecs) {
      for (int32_t limit : {1, 3}) {
        for (bool useDict : {false, true}) {
          SCOPED_TRACE(fmt::format(
              "pk={} sk={} spec={} limit={} dict={}",
              pkCol,
              skCol,
              spec,
              limit,
              useDict));
          auto plan = PlanBuilder()
                          .values(useDict ? dictBatches : batches)
                          .topNRowNumber(
                              {pkCol},
                              {fmt::format("{} {}", skCol, spec), "tie ASC"},
                              limit,
                              true)
                          .planNode();
          auto expected = AssertQueryBuilder(plan)
                              .config(
                                  core::QueryConfig::
                                      kTopNRowNumberRadixDenseEnabled,
                                  "false")
                              .copyResults(pool_.get());
          auto actual = AssertQueryBuilder(plan)
                            .config(
                                core::QueryConfig::
                                    kTopNRowNumberRadixDenseEnabled,
                                "true")
                            .copyResults(pool_.get());
          ASSERT_TRUE(assertEqualResults({expected}, {actual}));

          TestScopedSpillInjection scopedSpillInjection(100);
          auto spilled = AssertQueryBuilder(plan)
                             .config(
                                 core::QueryConfig::
                                     kTopNRowNumberRadixDenseEnabled,
                                 "true")
                             .config(core::QueryConfig::kSpillEnabled, "true")
                             .config(
                                 core::QueryConfig::kTopNRowNumberSpillEnabled,
                                 "true")
                             .spillDirectory(spillDirectory->path)
                             .copyResults(pool_.get());
          ASSERT_TRUE(assertEqualResults({expected}, {spilled}));
        }
      }
    }
  }

  // Also test deterministic single-column integer SK fast path (including
  // limit=1 fused hot loop) with NULL PK, NULL SK, and payload.
  {
    constexpr vector_size_t kSingleRows = 200;
    auto spk64 = makeFlatVector<int64_t>(
        kSingleRows,
        [](auto r) { return static_cast<int64_t>(r % 20); },
        nullEvery(25));
    auto ssk64 = makeFlatVector<int64_t>(
        kSingleRows,
        [](auto r) {
          if (r % 17 == 0) {
            return static_cast<int64_t>(0xFFFFFFFFLL);
          }
          return static_cast<int64_t>(r * 100 + (r % 7));
        },
        // Ensure at most one NULL SK per group for deterministic tie-breaking.
        [](auto r) { return r == 5; });
    auto spk32 = makeFlatVector<int32_t>(
        kSingleRows,
        [](auto r) { return static_cast<int32_t>(r % 20); },
        nullEvery(25));
    auto ssk32 = makeFlatVector<int32_t>(
        kSingleRows,
        [](auto r) { return static_cast<int32_t>(r * 50 + (r % 5)); },
        [](auto r) { return r == 5; });
    auto spay = makeFlatVector<int64_t>(
        kSingleRows, [](auto r) { return static_cast<int64_t>(r * 10); });
    auto singleData = makeRowVector(
        {"pk64", "sk64", "pk32", "sk32", "pay"},
        {spk64, ssk64, spk32, ssk32, spay});
    auto singleBatches = split(singleData, 5);
    for (const auto& [pkCol, skCol] : keyPairs) {
      for (const auto& spec : sortSpecs) {
        for (int32_t limit : {1, 3}) {
          SCOPED_TRACE(fmt::format(
              "single pk={} sk={} spec={} limit={}", pkCol, skCol, spec, limit));
          auto plan = PlanBuilder()
                          .values(singleBatches)
                          .topNRowNumber(
                              {pkCol}, {fmt::format("{} {}", skCol, spec)}, limit, true)
                          .planNode();
          auto expected = AssertQueryBuilder(plan)
                              .config(
                                  core::QueryConfig::
                                      kTopNRowNumberRadixDenseEnabled,
                                  "false")
                              .copyResults(pool_.get());
          auto actual = AssertQueryBuilder(plan)
                            .config(
                                core::QueryConfig::
                                    kTopNRowNumberRadixDenseEnabled,
                                "true")
                            .copyResults(pool_.get());
          ASSERT_TRUE(assertEqualResults({expected}, {actual}));

          TestScopedSpillInjection scopedSpillInjection(100);
          auto spilled = AssertQueryBuilder(plan)
                             .config(
                                 core::QueryConfig::
                                     kTopNRowNumberRadixDenseEnabled,
                                 "true")
                             .config(core::QueryConfig::kSpillEnabled, "true")
                             .config(
                                 core::QueryConfig::kTopNRowNumberSpillEnabled,
                                 "true")
                             .spillDirectory(spillDirectory->path)
                             .copyResults(pool_.get());
          ASSERT_TRUE(assertEqualResults({expected}, {spilled}));
        }
      }
    }
  }
}

TEST_F(TopNRowNumberTest, radixDenseMultiColumnSkAndComplexFallback) {
  auto spillDirectory = exec::test::TempDirectoryPath::create();
  constexpr vector_size_t kNumRows = 240;
  std::vector<std::string> strPool;
  strPool.reserve(kNumRows);
  for (vector_size_t r = 0; r < kNumRows; ++r) {
    strPool.push_back(fmt::format("tie_str_{:03d}", (r * 17) % 19));
  }

  // Force frequent primary SK ties (only 3 distinct primary values + nulls).
  auto pkStr = makeFlatVector<StringView>(
      kNumRows, [](auto r) { return StringView(r % 2 == 0 ? "pk_a" : "pk_b"); });
  auto pkInt = makeFlatVector<int64_t>(
      kNumRows, [](auto r) { return static_cast<int64_t>(r % 4); });
  auto skInt = makeFlatVector<int64_t>(
      kNumRows,
      [](auto r) { return static_cast<int64_t>(r % 3); },
      nullEvery(10));
  auto skDbl = makeFlatVector<double>(
      kNumRows,
      [](auto r) {
        switch (r % 6) {
          case 0:
            return -0.0;
          case 1:
            return +0.0;
          case 2:
            return std::numeric_limits<double>::quiet_NaN();
          case 3:
            return -1.5;
          case 4:
            return 2.5;
          default:
            return std::numeric_limits<double>::infinity();
        }
      },
      nullEvery(13));
  auto skFlt = makeFlatVector<float>(
      kNumRows,
      [](auto r) {
        switch (r % 5) {
          case 0:
            return -0.0f;
          case 1:
            return +0.0f;
          case 2:
            return std::numeric_limits<float>::quiet_NaN();
          case 3:
            return -2.0f;
          default:
            return 1.25f;
        }
      },
      nullEvery(11));
  auto skStr = makeFlatVector<StringView>(
      kNumRows,
      [&strPool](auto r) { return StringView(strPool[r]); },
      nullEvery(9));
  auto skArr = makeArrayVector<int32_t>(
      kNumRows,
      [](auto r) { return (r % 3); },
      [](auto r, auto i) { return static_cast<int32_t>((r + i) % 5); },
      nullEvery(12));
  auto skMap = makeMapVector<int32_t, int32_t>(
      kNumRows,
      [](auto r) { return (r % 2) + 1; },
      [](auto idx) { return static_cast<int32_t>(idx % 2); },
      [](auto idx) { return static_cast<int32_t>((idx * 7) % 11); },
      nullEvery(14));
  auto skRow = makeRowVector(
      {"f0", "f1"},
      {makeFlatVector<int32_t>(kNumRows, [](auto r) { return r % 4; }),
       makeFlatVector<int64_t>(
           kNumRows, [](auto r) { return static_cast<int64_t>(r % 7); })});
  auto seq = makeFlatVector<int64_t>(
      kNumRows, [](auto r) { return static_cast<int64_t>(r); });
  auto pay = makeFlatVector<int64_t>(
      kNumRows, [](auto r) { return static_cast<int64_t>(r * 10); });

  auto scalarData = makeRowVector(
      {"pk_i", "pk_s", "sk_i", "sk_d", "sk_f", "sk_s", "seq", "pay"},
      {pkInt, pkStr, skInt, skDbl, skFlt, skStr, seq, pay});
  auto complexData = makeRowVector(
      {"pk_i", "sk_i", "sk_a", "sk_m", "sk_r", "seq", "pay"},
      {pkInt, skInt, skArr, skMap, skRow, seq, pay});

  // 1. All-scalar tail SK (exercises zero-alloc DenseRow scalar cursor path)
  // including fixed-scalar primary prefix (sk_d + sk_f + sk_s + seq) AND
  // BIGINT primary SK (sk_i + sk_d + sk_f + sk_s + seq).
  for (const auto& [pkCol, skOrder] :
       std::vector<std::pair<std::string, std::vector<std::string>>>{
           {"pk_i",
            {"sk_i ASC NULLS FIRST",
             "sk_d DESC NULLS LAST",
             "sk_f ASC NULLS LAST",
             "sk_s DESC NULLS FIRST",
             "seq ASC"}},
           {"pk_s",
            {"sk_d ASC NULLS FIRST",
             "sk_f DESC NULLS LAST",
             "sk_s ASC NULLS LAST",
             "sk_i DESC NULLS FIRST",
             "seq ASC"}},
       }) {
    for (int32_t limit : {1, 4}) {
      SCOPED_TRACE(fmt::format("scalar pk={} limit={}", pkCol, limit));
      auto plan = PlanBuilder()
                      .values(split(scalarData, 6))
                      .topNRowNumber({pkCol}, skOrder, limit, true)
                      .planNode();
      auto expected = AssertQueryBuilder(plan)
                          .config(
                              core::QueryConfig::
                                  kTopNRowNumberRadixDenseEnabled,
                              "false")
                          .copyResults(pool_.get());
      auto actual = AssertQueryBuilder(plan)
                        .config(
                            core::QueryConfig::kTopNRowNumberRadixDenseEnabled,
                            "true")
                        .copyResults(pool_.get());
      ASSERT_TRUE(assertEqualResults({expected}, {actual}));

      TestScopedSpillInjection scopedSpillInjection(100);
      auto spilled = AssertQueryBuilder(plan)
                         .config(
                             core::QueryConfig::kTopNRowNumberRadixDenseEnabled,
                             "true")
                         .config(core::QueryConfig::kSpillEnabled, "true")
                         .config(
                             core::QueryConfig::kTopNRowNumberSpillEnabled,
                             "true")
                         .spillDirectory(spillDirectory->path)
                         .copyResults(pool_.get());
      ASSERT_TRUE(assertEqualResults({expected}, {spilled}));
    }
  }

  // 2. Complex tail SK (ARRAY/MAP/ROW fallback comparator path).
  for (int32_t limit : {1, 3}) {
    SCOPED_TRACE(fmt::format("complex limit={}", limit));
    auto plan = PlanBuilder()
                    .values(split(complexData, 6))
                    .topNRowNumber(
                        {"pk_i"},
                        {"sk_i ASC NULLS LAST",
                         "sk_a DESC NULLS FIRST",
                         "sk_m ASC NULLS LAST",
                         "sk_r DESC NULLS LAST",
                         "seq ASC"},
                        limit,
                        true)
                    .planNode();
    auto expected = AssertQueryBuilder(plan)
                        .config(
                            core::QueryConfig::kTopNRowNumberRadixDenseEnabled,
                            "false")
                        .copyResults(pool_.get());
    auto actual = AssertQueryBuilder(plan)
                      .config(
                          core::QueryConfig::kTopNRowNumberRadixDenseEnabled,
                          "true")
                      .copyResults(pool_.get());
    ASSERT_TRUE(assertEqualResults({expected}, {actual}));

    TestScopedSpillInjection scopedSpillInjection(100);
    auto spilled = AssertQueryBuilder(plan)
                       .config(
                           core::QueryConfig::kTopNRowNumberRadixDenseEnabled,
                           "true")
                       .config(core::QueryConfig::kSpillEnabled, "true")
                       .config(
                           core::QueryConfig::kTopNRowNumberSpillEnabled,
                           "true")
                       .spillDirectory(spillDirectory->path)
                       .copyResults(pool_.get());
    ASSERT_TRUE(assertEqualResults({expected}, {spilled}));
  }
}

TEST_F(TopNRowNumberTest, radixDenseInPlacePayloadReuse) {
  constexpr int32_t kBatches = 24;
  constexpr vector_size_t kBatchSize = 256;
  constexpr int32_t kGroups = 32;
  std::vector<std::string> pkStrings;
  std::vector<std::string> jsonStrings;
  pkStrings.reserve(kBatches * kBatchSize);
  jsonStrings.reserve(kBatches * kBatchSize);

  for (int32_t b = 0; b < kBatches; ++b) {
    for (vector_size_t r = 0; r < kBatchSize; ++r) {
      pkStrings.push_back(fmt::format("url_{:03d}", r % kGroups));
      // Batch 0 allocates ~6 KB slots; subsequent batches vary in [4 KB, 6 KB]
      // so in-place slot reuse absorbs nearly every replacement.
      const size_t len = (b == 0) ? 6144 : (4096 + ((b * 131 + r * 37) % 2048));
      jsonStrings.push_back(fmt::format(
          "b{:02d}_r{:03d}_{}",
          b,
          r,
          std::string(len, static_cast<char>('a' + ((b + r) % 26)))));
    }
  }

  std::vector<RowVectorPtr> batches;
  for (int32_t b = 0; b < kBatches; ++b) {
    const vector_size_t base = b * kBatchSize;
    batches.push_back(makeRowVector(
        {"pk", "sk_date", "json_tie"},
        {makeFlatVector<StringView>(
             kBatchSize,
             [&pkStrings, base](auto r) {
               return StringView(pkStrings[base + r]);
             }),
         makeFlatVector<StringView>(
             kBatchSize,
             [b](auto r) {
               static const std::array<std::string, 24> kDates = []() {
                 std::array<std::string, 24> d;
                 for (int i = 0; i < 24; ++i) {
                   d[i] = fmt::format("2026-{:02d}-{:02d}", 12 - (i / 28), 28 - (i % 28));
                 }
                 return d;
               }();
               return StringView(kDates[b]);
             }),
         makeFlatVector<StringView>(
             kBatchSize,
             [&jsonStrings, base](auto r) {
               return StringView(jsonStrings[base + r]);
             })}));
  }

  core::PlanNodeId topNId;
  auto plan = PlanBuilder()
                  .values(batches)
                  .topNRowNumber({"pk"}, {"sk_date ASC NULLS LAST"}, 1, true)
                  .capturePlanNodeId(topNId)
                  .planNode();
  auto expected = AssertQueryBuilder(plan)
                      .config(
                          core::QueryConfig::kTopNRowNumberRadixDenseEnabled,
                          "false")
                      .copyResults(pool_.get());
  auto queryCtx = core::QueryCtx::create(
      nullptr,
      core::QueryConfig({
          {core::QueryConfig::kTopNRowNumberRadixDenseEnabled, "true"},
      }));
  std::vector<RowVectorPtr> results;
  CursorParameters params;
  params.planNode = plan;
  params.maxDrivers = 1;
  params.queryCtx = queryCtx;
  params.serialExecution = true;
  auto cursor = TaskCursor::create(params);
  auto task = cursor->task();
  while (cursor->moveNext()) {
    results.push_back(cursor->current());
  }
  ASSERT_TRUE(assertEqualResults({expected}, results));
  const auto peakBytes = exec::toPlanStats(task->taskStats()).at(topNId).peakMemoryBytes;
  // Raw winning JSON payload overwritten across 24 batches is ~30 MB+; with
  // in-place reuse the 32 live groups stay well under 12 MB.
  EXPECT_LT(peakBytes, 12ull << 20);
  results.clear();
  cursor.reset();
  task.reset();
}

TEST_F(TopNRowNumberTest, radixDenseStringPkAndSkFastPath) {
  auto spillDirectory = exec::test::TempDirectoryPath::create();
  constexpr vector_size_t kNumRows = 480;
  std::vector<std::string> pkStrings;
  std::vector<std::string> skStrings;
  std::vector<std::string> payStrings;
  pkStrings.reserve(kNumRows);
  skStrings.reserve(kNumRows);
  payStrings.reserve(kNumRows);

  for (vector_size_t r = 0; r < kNumRows; ++r) {
    // Mix empty string, <=12B inline strings, and >12B arena strings.
    const auto g = r % 23;
    if (g == 0) {
      pkStrings.emplace_back("");
    } else if (g % 2 == 0) {
      pkStrings.push_back(fmt::format("pk_{:02d}", g)); // 5B inline
    } else if (g == 1) {
      pkStrings.push_back("pk_exact_12b"); // exactly 12B inline
    } else {
      pkStrings.push_back(fmt::format("long_string_pk_{:03d}_arena", g));
    }

    const auto s = (r * 37) % 29;
    if (s == 0) {
      skStrings.emplace_back("");
    } else if (s % 3 == 0) {
      skStrings.push_back(fmt::format("s_{:02d}", s)); // 4B inline
    } else if (s == 1) {
      skStrings.push_back("sk_exact_12b"); // exactly 12B inline
    } else if (s == 2) {
      // Share identical 4B prefix with sk_exact_12b/long strings to test full
      // comparison beyond prefix.
      skStrings.push_back(fmt::format("long_string_sk_{:03d}_tail_{}", s, r % 3));
    } else {
      skStrings.push_back(
          fmt::format("long_string_sk_{:03d}_value_{:02d}", s, r % 5));
    }

    payStrings.push_back(fmt::format("pay_{:04d}_{}", r, std::string(16, 'x')));
  }

  auto pk = makeFlatVector<StringView>(
      kNumRows,
      [&pkStrings](auto r) { return StringView(pkStrings[r]); },
      nullEvery(11));
  auto sk = makeFlatVector<StringView>(
      kNumRows,
      [&skStrings](auto r) { return StringView(skStrings[r]); },
      nullEvery(7));
  auto tie = makeFlatVector<int64_t>(
      kNumRows, [](auto r) { return static_cast<int64_t>(r); });
  auto pay = makeFlatVector<StringView>(
      kNumRows, [&payStrings](auto r) { return StringView(payStrings[r]); });

  auto data = makeRowVector({"pk", "sk", "tie", "pay"}, {pk, sk, tie, pay});
  std::vector<RowVectorPtr> batches = split(data, 8);
  std::vector<RowVectorPtr> dictBatches;
  dictBatches.reserve(batches.size());
  for (const auto& b : batches) {
    const auto n = b->size();
    auto idxBuf = AlignedBuffer::allocate<vector_size_t>(n, pool_.get());
    auto* rawIdx = idxBuf->asMutable<vector_size_t>();
    for (vector_size_t i = 0; i < n; ++i) {
      rawIdx[i] = n - 1 - i;
    }
    std::vector<VectorPtr> cols;
    cols.reserve(b->childrenSize());
    for (size_t c = 0; c < b->childrenSize(); ++c) {
      cols.push_back(
          BaseVector::wrapInDictionary(nullptr, idxBuf, n, b->childAt(c)));
    }
    dictBatches.push_back(
        std::make_shared<RowVector>(pool_.get(), b->type(), nullptr, n, cols));
  }

  const std::vector<std::string> sortSpecs = {
      "ASC NULLS FIRST",
      "ASC NULLS LAST",
      "DESC NULLS FIRST",
      "DESC NULLS LAST",
  };
  for (const auto& spec : sortSpecs) {
    for (int32_t limit : {1, 3}) {
      for (bool useDict : {false, true}) {
        SCOPED_TRACE(
            fmt::format("spec={} limit={} dict={}", spec, limit, useDict));
        auto plan = PlanBuilder()
                        .values(useDict ? dictBatches : batches)
                        .topNRowNumber(
                            {"pk"},
                            {fmt::format("sk {}", spec), "tie ASC"},
                            limit,
                            true)
                        .planNode();
        auto expected = AssertQueryBuilder(plan)
                            .config(
                                core::QueryConfig::
                                    kTopNRowNumberRadixDenseEnabled,
                                "false")
                            .copyResults(pool_.get());
        auto actual = AssertQueryBuilder(plan)
                          .config(
                              core::QueryConfig::
                                  kTopNRowNumberRadixDenseEnabled,
                              "true")
                          .copyResults(pool_.get());
        ASSERT_TRUE(assertEqualResults({expected}, {actual}));

        TestScopedSpillInjection scopedSpillInjection(100);
        auto spilled = AssertQueryBuilder(plan)
                           .config(
                               core::QueryConfig::
                                   kTopNRowNumberRadixDenseEnabled,
                               "true")
                           .config(core::QueryConfig::kSpillEnabled, "true")
                           .config(
                               core::QueryConfig::kTopNRowNumberSpillEnabled,
                               "true")
                           .spillDirectory(spillDirectory->path)
                           .copyResults(pool_.get());
        ASSERT_TRUE(assertEqualResults({expected}, {spilled}));
      }
    }
  }

  // Exercise deterministic single-column VARCHAR SK fast path (with payload
  // and at most one NULL SK per group) across flat/dict and spill.
  {
    constexpr vector_size_t kSingleRows = 200;
    std::vector<std::string> spks;
    std::vector<std::string> ssks;
    std::vector<std::string> spays;
    spks.reserve(kSingleRows);
    ssks.reserve(kSingleRows);
    spays.reserve(kSingleRows);
    for (vector_size_t r = 0; r < kSingleRows; ++r) {
      spks.push_back(
          r % 3 == 0 ? fmt::format("p_{:02d}", r % 15)
                     : fmt::format("long_str_pk_{:03d}_arena", r % 15));
      ssks.push_back(
          r % 2 == 0 ? fmt::format("s_{:05d}", r)
                     : fmt::format("long_str_sk_{:05d}_arena", r));
      spays.push_back(fmt::format("val_{:04d}", r));
    }
    auto sData = makeRowVector(
        {"pk", "sk", "pay"},
        {makeFlatVector<StringView>(
             kSingleRows,
             [&spks](auto r) { return StringView(spks[r]); },
             nullEvery(23)),
         makeFlatVector<StringView>(
             kSingleRows,
             [&ssks](auto r) { return StringView(ssks[r]); },
             [](auto r) { return r == 7; }),
         makeFlatVector<StringView>(
             kSingleRows, [&spays](auto r) { return StringView(spays[r]); })});
    auto sBatches = split(sData, 5);
    for (const auto& spec : sortSpecs) {
      for (int32_t limit : {1, 3}) {
        SCOPED_TRACE(fmt::format("single str spec={} limit={}", spec, limit));
        auto plan = PlanBuilder()
                        .values(sBatches)
                        .topNRowNumber(
                            {"pk"}, {fmt::format("sk {}", spec)}, limit, true)
                        .planNode();
        auto expected = AssertQueryBuilder(plan)
                            .config(
                                core::QueryConfig::
                                    kTopNRowNumberRadixDenseEnabled,
                                "false")
                            .copyResults(pool_.get());
        auto actual = AssertQueryBuilder(plan)
                          .config(
                              core::QueryConfig::
                                  kTopNRowNumberRadixDenseEnabled,
                              "true")
                          .copyResults(pool_.get());
        ASSERT_TRUE(assertEqualResults({expected}, {actual}));

        TestScopedSpillInjection scopedSpillInjection(100);
        auto spilled = AssertQueryBuilder(plan)
                           .config(
                               core::QueryConfig::
                                   kTopNRowNumberRadixDenseEnabled,
                               "true")
                           .config(core::QueryConfig::kSpillEnabled, "true")
                           .config(
                               core::QueryConfig::kTopNRowNumberSpillEnabled,
                               "true")
                           .spillDirectory(spillDirectory->path)
                           .copyResults(pool_.get());
        ASSERT_TRUE(assertEqualResults({expected}, {spilled}));
      }
    }
  }

  // Exercise arena compaction of long (>12B) VARCHAR primary SKs with no
  // payload/tail SK and repeated replacements.
  {
    constexpr int32_t kBatches = 16;
    constexpr vector_size_t kBatchSize = 512;
    std::vector<std::string> compPks;
    std::vector<std::string> compSks;
    compPks.reserve(kBatches * kBatchSize);
    compSks.reserve(kBatches * kBatchSize);
    for (int32_t b = 0; b < kBatches; ++b) {
      for (vector_size_t r = 0; r < kBatchSize; ++r) {
        compPks.push_back(fmt::format("compact_pk_{:03d}_arena_key", r % 16));
        compSks.push_back(fmt::format(
            "z{:02d}_{:03d}_{}",
            kBatches - b,
            r,
            std::string(1024, static_cast<char>('a' + ((b + r) % 26)))));
      }
    }
    std::vector<RowVectorPtr> compBatches;
    compBatches.reserve(kBatches);
    for (int32_t b = 0; b < kBatches; ++b) {
      const vector_size_t base = b * kBatchSize;
      compBatches.push_back(makeRowVector(
          {"pk", "sk"},
          {makeFlatVector<StringView>(
               kBatchSize,
               [&compPks, base](auto r) {
                 return StringView(compPks[base + r]);
               }),
           makeFlatVector<StringView>(
               kBatchSize,
               [&compSks, base](auto r) {
                 return StringView(compSks[base + r]);
               })}));
    }
    auto plan = PlanBuilder()
                    .values(compBatches)
                    .topNRowNumber({"pk"}, {"sk ASC NULLS LAST"}, 1, true)
                    .planNode();
    auto expected = AssertQueryBuilder(plan)
                        .config(
                            core::QueryConfig::kTopNRowNumberRadixDenseEnabled,
                            "false")
                        .copyResults(pool_.get());
    auto actual = AssertQueryBuilder(plan)
                      .config(
                          core::QueryConfig::kTopNRowNumberRadixDenseEnabled,
                          "true")
                      .copyResults(pool_.get());
    ASSERT_TRUE(assertEqualResults({expected}, {actual}));

    TestScopedSpillInjection scopedSpillInjection(100);
    auto spilled = AssertQueryBuilder(plan)
                       .config(
                           core::QueryConfig::kTopNRowNumberRadixDenseEnabled,
                           "true")
                       .config(core::QueryConfig::kSpillEnabled, "true")
                       .config(
                           core::QueryConfig::kTopNRowNumberSpillEnabled,
                           "true")
                       .spillDirectory(spillDirectory->path)
                       .copyResults(pool_.get());
    ASSERT_TRUE(assertEqualResults({expected}, {spilled}));
  }
}

TEST_F(TopNRowNumberTest, radixDenseZstdSpillAndOutputReclaim) {
  auto spillDirectory = exec::test::TempDirectoryPath::create();
  constexpr int32_t kNumBatches = 12;
  constexpr vector_size_t kBatchSize = 256;
  const vector_size_t totalRows = kNumBatches * kBatchSize;
  std::vector<std::string> skStrings;
  std::vector<std::string> payloadStrings;
  skStrings.reserve(totalRows);
  payloadStrings.reserve(totalRows);
  for (vector_size_t id = 0; id < totalRows; ++id) {
    skStrings.push_back(fmt::format("ts_{:08d}_commit", id));
    payloadStrings.push_back(fmt::format(
        "zstd_pay_{:05d}_{}",
        id,
        std::string(600, static_cast<char>('a' + (id % 26)))));
  }
  std::vector<RowVectorPtr> batches;
  batches.reserve(kNumBatches);
  for (int32_t b = 0; b < kNumBatches; ++b) {
    const vector_size_t base = b * kBatchSize;
    batches.push_back(makeRowVector(
        {"pk0", "pk1", "sk0", "sk1", "pay"},
        {
            makeFlatVector<int32_t>(
                kBatchSize, [base](auto row) { return (base + row) % 7; }),
            makeFlatVector<int64_t>(
                kBatchSize, [base](auto row) { return (base + row) % 256; }),
            makeFlatVector<int64_t>(
                kBatchSize,
                [base](auto row) {
                  return static_cast<int64_t>(((base + row) * 97) % 100003);
                }),
            makeFlatVector<StringView>(
                kBatchSize,
                [&skStrings, base](auto row) {
                  return StringView(skStrings[base + row]);
                }),
            makeFlatVector<StringView>(
                kBatchSize,
                [&payloadStrings, base](auto row) {
                  return StringView(payloadStrings[base + row]);
                }),
        }));
  }

  for (int32_t limit : {1, 3}) {
    SCOPED_TRACE(fmt::format("zstd limit={}", limit));
    core::PlanNodeId topNId;
    auto plan = PlanBuilder()
                    .values(batches)
                    .topNRowNumber(
                        {"pk0", "pk1"},
                        {"sk0 DESC NULLS LAST", "sk1 DESC NULLS LAST"},
                        limit,
                        true)
                    .capturePlanNodeId(topNId)
                    .planNode();
    auto expected = AssertQueryBuilder(plan)
                        .config(
                            core::QueryConfig::kTopNRowNumberRadixDenseEnabled,
                            "false")
                        .copyResults(pool_.get());

    // Multi-run + recursive ZSTD spill.
    {
      TestScopedSpillInjection scopedSpillInjection(100);
      std::shared_ptr<Task> task;
      auto actual = AssertQueryBuilder(plan)
                        .config(
                            core::QueryConfig::kTopNRowNumberRadixDenseEnabled,
                            "true")
                        .config(core::QueryConfig::kSpillEnabled, "true")
                        .config(
                            core::QueryConfig::kTopNRowNumberSpillEnabled,
                            "true")
                        .config(
                            core::QueryConfig::kSpillCompressionKind, "zstd")
                        .config(core::QueryConfig::kMaxSpillLevel, "3")
                        .config(core::QueryConfig::kSpillNumPartitionBits, "2")
                        .spillDirectory(spillDirectory->path)
                        .maxDrivers(1)
                        .copyResults(pool_.get(), task);
      ASSERT_TRUE(assertEqualResults({expected}, {actual}));
      auto taskStats = exec::toPlanStats(task->taskStats());
      const auto& stats = taskStats.at(topNId);
      ASSERT_GT(stats.spilledBytes, 0);
      ASSERT_GT(stats.spilledRows, 0);
      ASSERT_GT(stats.spilledPartitions, 0);
    }

    // Output-phase ZSTD reclaim (exercises spillRemainingOutput +
    // getOutputFromSpilledOutput with reused ZSTD_CCtx/ZSTD_DCtx).
    {
      auto queryCtx = core::QueryCtx::create(
          nullptr,
          core::QueryConfig({
              {core::QueryConfig::kTopNRowNumberRadixDenseEnabled, "true"},
              {core::QueryConfig::kSpillEnabled, "true"},
              {core::QueryConfig::kTopNRowNumberSpillEnabled, "true"},
              {core::QueryConfig::kSpillCompressionKind, "zstd"},
              {core::QueryConfig::kPreferredOutputBatchBytes, "2048"},
          }));
      std::vector<RowVectorPtr> results;
      CursorParameters params;
      params.planNode = plan;
      params.maxDrivers = 1;
      params.queryCtx = queryCtx;
      params.spillDirectory = spillDirectory->path;
      params.serialExecution = true;
      params.bufferedBytes = 0;

      auto cursor = TaskCursor::create(params);
      auto task = cursor->task();
      bool reclaimed = false;
      while (cursor->moveNext()) {
        results.push_back(cursor->current());
        if (!reclaimed) {
          const auto bytesBefore = task->pool()->currentBytes();
          memory::MemoryReclaimer::Stats rstats;
          {
            memory::ScopedMemoryArbitrationContext arbitrationContext(
                task->pool());
            task->pool()->reclaim(0, 0, rstats);
          }
          EXPECT_LT(task->pool()->currentBytes(), bytesBefore);
          reclaimed = true;
        }
      }
      ASSERT_TRUE(reclaimed);
      ASSERT_TRUE(assertEqualResults({expected}, results));
      auto taskStats = exec::toPlanStats(task->taskStats());
      const auto& stats = taskStats.at(topNId);
      ASSERT_GT(stats.spilledBytes, 0);
      ASSERT_GT(stats.spilledRows, 0);
      EXPECT_GT(stats.spillTotalTime, 0);
      results.clear();
      cursor.reset();
      task.reset();
    }
  }
}

TEST_F(TopNRowNumberTest, radixDenseSortedRunKWayMergeSpill) {
  auto spillDirectory = exec::test::TempDirectoryPath::create();
  constexpr int32_t kNumBatches = 40;
  constexpr vector_size_t kBatchSize = 64;
  const vector_size_t totalRows = kNumBatches * kBatchSize;

  std::vector<std::string> pkStrings;
  std::vector<std::string> skStrings;
  std::vector<std::string> payStrings;
  pkStrings.reserve(totalRows);
  skStrings.reserve(totalRows);
  payStrings.reserve(totalRows);
  for (vector_size_t id = 0; id < totalRows; ++id) {
    const auto g = (id * 17) % 37;
    if (g == 0) {
      pkStrings.emplace_back("");
    } else if (g % 2 == 0) {
      pkStrings.push_back(fmt::format("pk_{:02d}", g));
    } else {
      pkStrings.push_back(fmt::format("long_sorted_run_pk_{:03d}_suffix", g));
    }
    skStrings.push_back(fmt::format("sk_{:06d}_{}", (id * 31) % 997, id));
    payStrings.push_back(fmt::format(
        "p_{:04d}_{}", id, std::string(120, static_cast<char>('a' + (id % 26)))));
  }

  std::vector<RowVectorPtr> batches;
  batches.reserve(kNumBatches);
  for (int32_t b = 0; b < kNumBatches; ++b) {
    const vector_size_t base = b * kBatchSize;
    batches.push_back(makeRowVector(
        {"pk_i", "pk_s", "sk_i", "sk_i2", "sk_s", "pay"},
        {
            makeFlatVector<int64_t>(
                kBatchSize,
                [base](auto r) { return static_cast<int64_t>((base + r) % 29); },
                [](auto r) { return (r % 17 == 0); }),
            makeFlatVector<StringView>(
                kBatchSize,
                [&pkStrings, base](auto r) {
                  return StringView(pkStrings[base + r]);
                },
                [](auto r) { return (r % 19 == 0); }),
            makeFlatVector<int64_t>(
                kBatchSize,
                [base](auto r) {
                  return static_cast<int64_t>(((base + r) * 97) % 5003);
                },
                [](auto r) { return (r % 23 == 0); }),
            makeFlatVector<int64_t>(
                kBatchSize,
                [base](auto r) { return static_cast<int64_t>(base + r); }),
            makeFlatVector<StringView>(
                kBatchSize,
                [&skStrings, base](auto r) {
                  return StringView(skStrings[base + r]);
                },
                [](auto r) { return (r % 29 == 0); }),
            makeFlatVector<StringView>(
                kBatchSize,
                [&payStrings, base](auto r) {
                  return StringView(payStrings[base + r]);
                }),
        }));
  }

  struct Case {
    std::string label;
    std::vector<std::string> pk;
    std::vector<std::string> sk;
  };
  const std::vector<Case> cases = {
      {"int_pk_int_sk", {"pk_i"}, {"sk_i DESC NULLS LAST", "sk_i2 ASC"}},
      {"int_pk_single_int_sk", {"pk_i"}, {"sk_i2 DESC NULLS FIRST"}},
      {"str_pk_str_sk", {"pk_s"}, {"sk_s ASC NULLS FIRST", "sk_i2 ASC"}},
      {"str_pk_comp_sk", {"pk_s"}, {"sk_i ASC NULLS LAST", "sk_s DESC NULLS FIRST"}},
      {"comp_pk_comp_sk",
       {"pk_i", "pk_s"},
       {"sk_i DESC NULLS FIRST", "sk_i2 ASC"}},
  };

  for (const auto& c : cases) {
    for (int32_t limit : {1, 3}) {
      for (bool genRn : {false, true}) {
        SCOPED_TRACE(fmt::format(
            "case={} limit={} genRn={}", c.label, limit, genRn));
        core::PlanNodeId topNId;
        auto plan = PlanBuilder()
                        .values(batches)
                        .topNRowNumber(c.pk, c.sk, limit, genRn)
                        .capturePlanNodeId(topNId)
                        .planNode();
        auto expected = AssertQueryBuilder(plan)
                            .config(
                                core::QueryConfig::
                                    kTopNRowNumberRadixDenseEnabled,
                                "false")
                            .copyResults(pool_.get());

        auto runDir = exec::test::TempDirectoryPath::create();
        TestScopedSpillInjection scopedSpillInjection(100);
        std::shared_ptr<Task> task;
        auto actual = AssertQueryBuilder(plan)
                          .config(
                              core::QueryConfig::
                                  kTopNRowNumberRadixDenseEnabled,
                              "true")
                          .config(core::QueryConfig::kSpillEnabled, "true")
                          .config(
                              core::QueryConfig::kTopNRowNumberSpillEnabled,
                              "true")
                          .config(
                              core::QueryConfig::kSpillCompressionKind, "zstd")
                          .config(
                              core::QueryConfig::kPreferredOutputBatchBytes,
                              "4096")
                          .spillDirectory(runDir->path)
                          .maxDrivers(1)
                          .copyResults(pool_.get(), task);
        ASSERT_TRUE(assertEqualResults({expected}, {actual}));

        auto taskStats = exec::toPlanStats(task->taskStats());
        const auto& stats = taskStats.at(topNId);
        EXPECT_GT(stats.spilledBytes, 0);
        EXPECT_GT(stats.spilledRows, 0);
        // 40 runs -> 40 + 1 pre-merge run = 41 files (never 16x hash fan-out).
        EXPECT_LE(stats.spilledFiles, 42);
        auto it = stats.customStats.find("spillReadTotalTime");
        ASSERT_NE(it, stats.customStats.end());
        EXPECT_GT(it->second.sum, 0);

        size_t leftover = 0;
        for (const auto& entry :
             std::filesystem::recursive_directory_iterator(runDir->path)) {
          if (entry.is_regular_file()) {
            ++leftover;
          }
        }
        EXPECT_EQ(leftover, 0);
      }
    }
  }
}

TEST_F(TopNRowNumberTest, radixDenseByteArenaDeadChunkReclaim) {
  constexpr int32_t kNumBatches = 32;
  constexpr vector_size_t kBatchSize = 128;
  constexpr int32_t kGroups = 64;
  std::vector<std::string> payloadStrings;
  payloadStrings.reserve(kNumBatches * kBatchSize);
  for (int32_t b = 0; b < kNumBatches; ++b) {
    // Strictly growing payload length forces overflow and allocates new chunks
    // while leaving older chunks 100% dead.
    const size_t len = 2048 + static_cast<size_t>(b) * 1024;
    for (vector_size_t r = 0; r < kBatchSize; ++r) {
      payloadStrings.push_back(fmt::format(
          "b{:02d}_r{:03d}_{}",
          b,
          r,
          std::string(len, static_cast<char>('a' + ((b + r) % 26)))));
    }
  }
  std::vector<RowVectorPtr> batches;
  batches.reserve(kNumBatches);
  for (int32_t b = 0; b < kNumBatches; ++b) {
    const vector_size_t base = b * kBatchSize;
    batches.push_back(makeRowVector(
        {"pk", "sk", "pay"},
        {
            makeFlatVector<int64_t>(
                kBatchSize, [](auto r) { return static_cast<int64_t>(r % kGroups); }),
            makeFlatVector<int64_t>(
                kBatchSize, [b](auto r) { return static_cast<int64_t>(b * 1000 + r); }),
            makeFlatVector<StringView>(
                kBatchSize,
                [&payloadStrings, base](auto r) {
                  return StringView(payloadStrings[base + r]);
                }),
        }));
  }

  core::PlanNodeId topNId;
  auto plan = PlanBuilder()
                  .values(batches)
                  .topNRowNumber({"pk"}, {"sk DESC NULLS LAST"}, 1, true)
                  .capturePlanNodeId(topNId)
                  .planNode();
  auto expected = AssertQueryBuilder(plan)
                      .config(
                          core::QueryConfig::kTopNRowNumberRadixDenseEnabled,
                          "false")
                      .copyResults(pool_.get());
  auto queryCtx = core::QueryCtx::create(
      nullptr,
      core::QueryConfig({
          {core::QueryConfig::kTopNRowNumberRadixDenseEnabled, "true"},
      }));
  std::vector<RowVectorPtr> results;
  CursorParameters params;
  params.planNode = plan;
  params.maxDrivers = 1;
  params.queryCtx = queryCtx;
  params.serialExecution = true;
  auto cursor = TaskCursor::create(params);
  auto task = cursor->task();
  while (cursor->moveNext()) {
    results.push_back(cursor->current());
  }
  ASSERT_TRUE(assertEqualResults({expected}, results));
  const auto peakBytes =
      exec::toPlanStats(task->taskStats()).at(topNId).peakMemoryBytes;
  // Total payload written across 32 batches is ~72 MiB; live set at end is
  // ~2.2 MiB. With O(1) dead chunk dropping + compaction, peak stays small.
  EXPECT_LT(peakBytes, 24ull << 20);
  results.clear();
  cursor.reset();
  task.reset();
}

} // namespace
} // namespace bytedance::bolt::exec
