// Copyright (c) 2023 dingodb.com, Inc. All Rights Reserved
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

#include <gtest/gtest.h>

#include <atomic>
#include <cstdint>
#include <cstdlib>
#include <functional>
#include <map>
#include <memory>
#include <string>
#include <thread>
#include <vector>

#include "brpc/callback.h"
#include "brpc/controller.h"
#include "common/constant.h"
#include "common/helper.h"
#include "common/role.h"
#include "common/runnable.h"
#include "common/synchronization.h"
#include "config/config.h"
#include "config/yaml_config.h"
#include "engine/bdb_raw_engine.h"
#include "engine/gc_safe_point.h"
#include "engine/mono_store_engine.h"
#include "engine/rocks_raw_engine.h"
#include "event/store_state_machine_event.h"
#include "meta/store_meta_manager.h"
#include "metrics/store_metrics_manager.h"
#include "mvcc/codec.h"
#include "proto/common.pb.h"
#include "proto/error.pb.h"
#include "proto/store.pb.h"
#include "server/server.h"
#include "server/service_helper.h"
#include "server/store_service.h"

namespace dingodb {

DECLARE_int64(stream_message_max_limit_size);

namespace {

std::string MakeOrphanTestYamlConfig(const std::string& log_path, const std::string& store_path) {
  return "cluster:\n"
         "  name: dingodb\n"
         "  instance_id: 12345\n"
         "  coordinators: 127.0.0.1:19190,127.0.0.1:19191,127.0.0.1:19192\n"
         "  keyring: TO_BE_CONTINUED\n"
         "server:\n"
         "  host: 127.0.0.1\n"
         "  port: 23000\n"
         "log:\n"
         "  path: " +
         log_path +
         "\n"
         "store:\n"
         "  path: " +
         store_path + "\n";
}

constexpr int64_t kTestRegionId = 909499;

constexpr int64_t kStartTs = 56125337939214367;
constexpr int64_t kCommitTs = 56125337975914525;
constexpr int64_t kReadTs = 57753750208774218;
constexpr int64_t kLockTtlMs = 214104918985;
constexpr int64_t kNewStartTs = kCommitTs + 1000;
constexpr int64_t kNewCommitTs = kNewStartTs + 20;

class OrphanTestEngine : public RocksRawEngine {
 public:
  SnapshotPtr GetSnapshot() override {
    auto before = before_snapshot;
    if (before) before();
    auto snapshot = RocksRawEngine::GetSnapshot();
    auto after = after_snapshot;
    if (after) after();
    return snapshot;
  }

  std::function<void()> before_snapshot;
  std::function<void()> after_snapshot;
};

class CountingMonoEngine : public MonoStoreEngine {
 public:
  using MonoStoreEngine::MonoStoreEngine;

  class HookedTxnWriter : public MonoStoreEngine::TxnWriter {
   public:
    HookedTxnWriter(RawEnginePtr raw_engine, MonoStoreEnginePtr mono_engine, CountingMonoEngine* owner)
        : MonoStoreEngine::TxnWriter(raw_engine, mono_engine), owner_(owner) {}

    butil::Status TxnPessimisticRollback(std::shared_ptr<Context> ctx, store::RegionPtr region, int64_t start_ts,
                                         int64_t for_update_ts, const std::vector<std::string>& keys) override {
      Fire(owner_->before_pessimistic_rollback);
      return MonoStoreEngine::TxnWriter::TxnPessimisticRollback(ctx, region, start_ts, for_update_ts, keys);
    }

    butil::Status TxnBatchRollback(std::shared_ptr<Context> ctx, int64_t start_ts,
                                   const std::vector<std::string>& keys) override {
      Fire(owner_->before_batch_rollback);
      return MonoStoreEngine::TxnWriter::TxnBatchRollback(ctx, start_ts, keys);
    }

    butil::Status TxnPrewrite(std::shared_ptr<Context> ctx, store::RegionPtr region,
                              const std::vector<pb::store::Mutation>& mutations, const std::string& primary_lock,
                              int64_t start_ts, int64_t lock_ttl, int64_t txn_size, bool try_one_pc,
                              int64_t min_commit_ts, int64_t max_commit_ts,
                              const std::vector<int64_t>& pessimistic_checks,
                              const std::map<int64_t, int64_t>& for_update_ts_checks,
                              const std::map<int64_t, std::string>& lock_extra_datas,
                              const std::vector<std::string>& secondaries, bool use_async_commit) override {
      Fire(owner_->before_prewrite);
      return MonoStoreEngine::TxnWriter::TxnPrewrite(
          ctx, region, mutations, primary_lock, start_ts, lock_ttl, txn_size, try_one_pc, min_commit_ts, max_commit_ts,
          pessimistic_checks, for_update_ts_checks, lock_extra_datas, secondaries, use_async_commit);
    }

    butil::Status TxnCommit(std::shared_ptr<Context> ctx, store::RegionPtr region, int64_t start_ts, int64_t commit_ts,
                            const std::vector<std::string>& keys) override {
      Fire(owner_->before_commit);
      return MonoStoreEngine::TxnWriter::TxnCommit(ctx, region, start_ts, commit_ts, keys);
    }

    butil::Status TxnCheckTxnStatus(std::shared_ptr<Context> ctx, const std::string& primary_key, int64_t lock_ts,
                                    int64_t caller_start_ts, int64_t current_ts, bool force_sync_commit,
                                    bool rollback_if_not_exist) override {
      Fire(owner_->before_check_txn_status);
      return MonoStoreEngine::TxnWriter::TxnCheckTxnStatus(ctx, primary_key, lock_ts, caller_start_ts, current_ts,
                                                           force_sync_commit, rollback_if_not_exist);
    }

    butil::Status TxnCheckSecondaryLocks(std::shared_ptr<Context> ctx, store::RegionPtr region, int64_t start_ts,
                                         const std::vector<std::string>& keys) override {
      Fire(owner_->before_check_secondary_locks);
      return MonoStoreEngine::TxnWriter::TxnCheckSecondaryLocks(ctx, region, start_ts, keys);
    }

    butil::Status TxnResolveLock(std::shared_ptr<Context> ctx, int64_t start_ts, int64_t commit_ts,
                                 const std::vector<std::string>& keys,
                                 const std::map<int64_t, int64_t>& txn_infos) override {
      Fire(owner_->before_resolve_lock);
      return MonoStoreEngine::TxnWriter::TxnResolveLock(ctx, start_ts, commit_ts, keys, txn_infos);
    }

   private:
    static void Fire(const std::function<void()>& callback) {
      auto before = callback;
      if (before) before();
    }

    CountingMonoEngine* owner_;
  };

  Engine::TxnWriterPtr NewTxnWriter(pb::common::RawEngine type) override {
    return std::make_shared<HookedTxnWriter>(GetRawEngine(type), GetSelfPtr(), this);
  }

  butil::Status Write(std::shared_ptr<Context> ctx, std::shared_ptr<WriteData> data) override {
    ++writes;
    auto before = before_write;
    if (before) before();
    auto status = MonoStoreEngine::Write(ctx, data);
    auto after = after_write;
    if (after) after();
    return status;
  }

  std::function<void()> before_pessimistic_rollback;
  std::function<void()> before_batch_rollback;
  std::function<void()> before_prewrite;
  std::function<void()> before_commit;
  std::function<void()> before_check_txn_status;
  std::function<void()> before_check_secondary_locks;
  std::function<void()> before_resolve_lock;
  std::function<void()> before_write;
  std::function<void()> after_write;
  std::atomic<int> writes{0};
};

void SignalServiceDone(BthreadCond* cond) { cond->DecreaseSignal(); }

}  // namespace

class TxnOrphanLockBugTest : public testing::Test {
 protected:
  static void SetUpTestSuite() {
    char root[] = "/tmp/dingo_unit_orphan_lock_XXXXXX";
    ASSERT_NE(::mkdtemp(root), nullptr);
    test_root_path_ = root;
    const std::string test_log_path = test_root_path_ + "/log";
    const std::string test_store_path = test_root_path_ + "/db";
    Helper::CreateDirectories(test_store_path);
    Helper::CreateDirectories(test_log_path);

    config_ = std::make_shared<YamlConfig>();
    ASSERT_EQ(0, config_->Load(MakeOrphanTestYamlConfig(test_log_path, test_store_path)));

    // Keep global ConfigManager untouched so we never inherit or delete another suite's store.path.
    SetRole("store");
    auto& server = Server::GetInstance();
    server.id_ = 1001;
    server.keyring_ = "TO_BE_CONTINUED";
    server.InitCoordinatorInteraction();
    ASSERT_TRUE(server.InitTsProvider());

    raw_engine_ = std::make_shared<OrphanTestEngine>();
    ASSERT_TRUE(raw_engine_->Init(config_, Helper::GetColumnFamilyNamesByRole()));
    bdb_raw_engine_ = std::make_shared<BdbRawEngine>();

    server.rocks_raw_engine_ = raw_engine_;
    server.meta_reader_ = std::make_shared<MetaReader>(raw_engine_);
    server.meta_writer_ = std::make_shared<MetaWriter>(raw_engine_);
    ASSERT_TRUE(server.InitStoreMetaManager());
    server.store_metrics_manager_ = std::make_shared<StoreMetricsManager>(server.meta_reader_, server.meta_writer_);

    auto listener_factory = std::make_shared<StoreSmEventListenerFactory>();
    mono_engine_ = std::make_shared<CountingMonoEngine>(raw_engine_, bdb_raw_engine_, listener_factory->Build(),
                                                        server.GetTsProvider(), server.store_meta_manager_,
                                                        server.store_metrics_manager_);
    ASSERT_TRUE(mono_engine_->Init(config_));
    server.mono_engine_ = mono_engine_;
    server.storage_ = std::make_shared<Storage>(nullptr, mono_engine_, server.GetTsProvider());
    ASSERT_TRUE(server.InitStreamManager());

    read_worker_set_ = SimpleWorkerSet::New("orphan_test_read", 4, 128, false, false);
    ASSERT_TRUE(read_worker_set_->Init());
    write_worker_set_ = SimpleWorkerSet::New("orphan_test_write", 4, 128, false, false);
    ASSERT_TRUE(write_worker_set_->Init());

    store_service_ = std::make_unique<StoreServiceImpl>();
    store_service_->SetStorage(server.GetStorage());
    store_service_->SetReadWorkSet(read_worker_set_);
    store_service_->SetWriteWorkSet(write_worker_set_);
  }

  static void TearDownTestSuite() {
    store_service_.reset();
    if (write_worker_set_) {
      write_worker_set_->Destroy();
      write_worker_set_.reset();
    }
    if (read_worker_set_) {
      read_worker_set_->Destroy();
      read_worker_set_.reset();
    }
    auto& server = Server::GetInstance();
    server.storage_.reset();
    server.mono_engine_.reset();
    server.store_metrics_manager_.reset();
    server.store_meta_manager_.reset();
    server.meta_writer_.reset();
    server.meta_reader_.reset();
    mono_engine_.reset();
    bdb_raw_engine_.reset();
    server.rocks_raw_engine_.reset();
    if (raw_engine_) {
      raw_engine_->Close();
      raw_engine_->Destroy();
      raw_engine_.reset();
    }
    if (!test_root_path_.empty()) {
      Helper::RemoveAllFileOrDirectory(test_root_path_);
    }
  }

  void SetUp() override {
    Server::GetInstance().GetStoreMetaManager()->GetGCSafePointManager()->ClearAll();
    pb::common::RegionDefinition def;
    def.set_id(kTestRegionId);
    def.set_name("txn_orphan_lock_bug_test_region");
    def.mutable_epoch()->set_version(1);
    def.mutable_epoch()->set_conf_version(1);
    def.mutable_range()->set_start_key(Helper::HexToString("74000000000001c590"));
    def.mutable_range()->set_end_key(Helper::HexToString("74000000000001c591"));
    def.set_raw_engine(pb::common::RAW_ENG_ROCKSDB);
    def.set_store_engine(pb::common::STORE_ENG_MONO_STORE);

    region_ = store::Region::New(def);
    region_->SetState(pb::common::StoreRegionState::NORMAL);
    Server::GetInstance().GetStoreMetaManager()->GetStoreRegionMeta()->AddRegion(region_);
    auto region_metrics = StoreRegionMetrics::NewMetrics(kTestRegionId);
    Server::GetInstance().GetStoreMetricsManager()->GetStoreRegionMetrics()->AddMetrics(region_metrics);
  }

  void TearDown() override {
    mono_engine_->before_pessimistic_rollback = nullptr;
    mono_engine_->before_batch_rollback = nullptr;
    mono_engine_->before_prewrite = nullptr;
    mono_engine_->before_commit = nullptr;
    mono_engine_->before_check_txn_status = nullptr;
    mono_engine_->before_check_secondary_locks = nullptr;
    mono_engine_->before_resolve_lock = nullptr;
    mono_engine_->before_write = nullptr;
    mono_engine_->after_write = nullptr;
    raw_engine_->before_snapshot = nullptr;
    raw_engine_->after_snapshot = nullptr;
    CleanRegionCFs();
    Server::GetInstance().GetStoreMetricsManager()->GetStoreRegionMetrics()->DeleteMetrics(kTestRegionId);
    Server::GetInstance().GetStoreMetaManager()->GetStoreRegionMeta()->DeleteRegion(kTestRegionId);
    region_.reset();
  }

  void CleanRegionCFs() {
    Server::GetInstance().GetStoreMetaManager()->GetGCSafePointManager()->ClearAll();
    pb::common::Range range;
    range.set_start_key(mvcc::Codec::EncodeKey(Helper::HexToString("74000000000001c590"), Constant::kMaxVer));
    range.set_end_key(mvcc::Codec::EncodeKey(Helper::HexToString("74000000000001c591"), 0));
    auto writer = raw_engine_->Writer();
    writer->KvBatchDeleteRange({
        {Constant::kTxnWriteCF, {range}},
        {Constant::kTxnDataCF, {range}},
        {Constant::kTxnLockCF, {range}},
    });
  }

  template <typename Request, typename Response>
  Response Call(void (StoreServiceImpl::*method)(google::protobuf::RpcController*, const Request*, Response*,
                                                 google::protobuf::Closure*),
                Request& request) {
    auto* ctx = request.mutable_context();
    ctx->set_region_id(kTestRegionId);
    *ctx->mutable_region_epoch() = region_->Epoch();
    ctx->set_isolation_level(pb::store::SnapshotIsolation);
    brpc::Controller controller;
    Response response;
    BthreadCond cond(1);
    (store_service_.get()->*method)(&controller, &request, &response, brpc::NewCallback(&SignalServiceDone, &cond));
    cond.Wait();
    EXPECT_FALSE(controller.Failed()) << controller.ErrorText();
    return response;
  }

  enum class RegionChange { kNone, kEpoch, kState };

  template <typename Callback>
  auto CallReadOnlyWithRegionChange(RegionChange change, std::function<void()>& hook, Callback callback) {
    const auto before = Dump();
    const auto original_epoch = region_->Epoch();
    const auto original_range = region_->Range(false);
    const auto writes_before = mono_engine_->writes.load();
    int hook_calls = 0;
    hook = [&] {
      ++hook_calls;
      if (change == RegionChange::kEpoch) {
        region_->SetEpochVersionAndRange(original_epoch.version() + 1, original_range);
      } else if (change == RegionChange::kState) {
        region_->SetState(pb::common::StoreRegionState::TOMBSTONE);
      }
    };
    auto response = callback();
    hook = nullptr;
    region_->SetState(pb::common::StoreRegionState::NORMAL);
    region_->SetEpochVersionAndRange(original_epoch.version(), original_range);

    EXPECT_EQ(hook_calls, 1);
    const auto expected = change == RegionChange::kNone    ? pb::error::OK
                          : change == RegionChange::kEpoch ? pb::error::EREGION_VERSION
                                                           : pb::error::EREGION_TOMBSTONE;
    EXPECT_EQ(response.error().errcode(), expected) << response.ShortDebugString();
    if (change == RegionChange::kEpoch) {
      EXPECT_TRUE(response.error().has_store_region_info()) << response.ShortDebugString();
      EXPECT_EQ(response.error().store_region_info().region_id(), kTestRegionId);
      EXPECT_EQ(response.error().store_region_info().current_region_epoch().version(), original_epoch.version() + 1);
    }
    EXPECT_EQ(mono_engine_->writes.load(), writes_before);
    const auto after = Dump();
    EXPECT_EQ(DumpCfContent(after), DumpCfContent(before));
    return response;
  }

  template <typename Callback>
  auto CallAfterWriteWithRegionChange(RegionChange change, Callback callback) {
    const auto original_epoch = region_->Epoch();
    const auto original_range = region_->Range(false);
    const auto writes_before = mono_engine_->writes.load();
    int hook_calls = 0;
    mono_engine_->after_write = [&] {
      ++hook_calls;
      if (change == RegionChange::kEpoch) {
        region_->SetEpochVersionAndRange(original_epoch.version() + 1, original_range);
      } else if (change == RegionChange::kState) {
        region_->SetState(pb::common::StoreRegionState::TOMBSTONE);
      }
    };
    auto response = callback();
    mono_engine_->after_write = nullptr;
    region_->SetState(pb::common::StoreRegionState::NORMAL);
    region_->SetEpochVersionAndRange(original_epoch.version(), original_range);

    EXPECT_EQ(hook_calls, 1);
    EXPECT_EQ(mono_engine_->writes.load(), writes_before + 1);
    EXPECT_EQ(response.error().errcode(), pb::error::OK) << response.ShortDebugString();
    return response;
  }

  static std::string DumpCfContent(pb::store::TxnDumpResponse content) {
    content.clear_response_info();
    content.clear_error();
    content.clear_txn_result();
    return content.SerializeAsString();
  }

  pb::store::TxnDumpResponse Dump() {
    pb::store::TxnDumpRequest request;
    request.set_start_key(keys_.front());
    request.set_end_key(region_->Range(false).end_key());
    request.set_end_ts(Constant::kMaxVer);
    auto response = Call(&StoreServiceImpl::TxnDump, request);
    EXPECT_EQ(response.error().errcode(), pb::error::OK);
    return response;
  }

  void Prewrite(bool inline_secondaries = false, bool pessimistic = false, bool remote_primary = false) {
    pb::store::TxnPrewriteRequest request;
    if (pessimistic) {
      pb::store::TxnPessimisticLockRequest acquire;
      acquire.set_primary_lock(keys_.front());
      acquire.set_start_ts(kStartTs);
      acquire.set_lock_ttl(kLockTtlMs);
      acquire.set_for_update_ts(kStartTs + 1);
      for (const auto& key : keys_) {
        auto* lock = acquire.add_mutations();
        lock->set_op(pb::store::Op::Lock);
        lock->set_key(key);
        request.add_pessimistic_checks(pb::store::TxnPrewriteRequest::DO_PESSIMISTIC_CHECK);
        auto* check = request.add_for_update_ts_checks();
        check->set_index(acquire.mutations_size() - 1);
        check->set_expected_for_update_ts(acquire.for_update_ts());
      }
      auto locked = Call(&StoreServiceImpl::TxnPessimisticLock, acquire);
      ASSERT_EQ(locked.error().errcode(), pb::error::OK);
      ASSERT_EQ(locked.txn_result_size(), 0) << locked.ShortDebugString();
    }
    request.set_primary_lock(remote_primary ? region_->Range(false).end_key() : keys_.front());
    request.set_start_ts(kStartTs);
    request.set_lock_ttl(kLockTtlMs);
    request.set_txn_size(keys_.size() + (remote_primary ? 1 : 0));
    request.set_try_one_pc(false);
    for (const auto& key : keys_) {
      auto* mutation = request.add_mutations();
      mutation->set_op(pb::store::Op::Put);
      mutation->set_key(key);
      mutation->set_value(std::string(inline_secondaries && key != keys_.front() ? 32 : 512, key.back()));
    }
    auto response = Call(&StoreServiceImpl::TxnPrewrite, request);
    ASSERT_EQ(response.error().errcode(), pb::error::OK) << request.ShortDebugString()
                                                         << response.ShortDebugString();
    ASSERT_EQ(response.txn_result_size(), 0) << response.ShortDebugString();
  }

  void PrewriteDelete(bool remote_primary) {
    pb::store::TxnPrewriteRequest request;
    request.set_primary_lock(remote_primary ? region_->Range(false).end_key() : keys_.front());
    request.set_start_ts(kStartTs);
    request.set_lock_ttl(kLockTtlMs);
    request.set_txn_size(remote_primary ? 2 : 1);
    request.set_try_one_pc(false);
    auto* mutation = request.add_mutations();
    mutation->set_op(pb::store::Op::Delete);
    mutation->set_key(keys_.front());
    auto response = Call(&StoreServiceImpl::TxnPrewrite, request);
    ASSERT_EQ(response.error().errcode(), pb::error::OK) << response.ShortDebugString();
    ASSERT_EQ(response.txn_result_size(), 0) << response.ShortDebugString();
  }

  void PrepareReclaimedDelete(bool remote_primary, bool with_committed_sibling = false) {
    ASSERT_NO_FATAL_FAILURE(PrewriteDelete(remote_primary));
    if (with_committed_sibling) {
      pb::store::TxnPrewriteRequest sibling;
      sibling.set_primary_lock(remote_primary ? region_->Range(false).end_key() : keys_.front());
      sibling.set_start_ts(kStartTs);
      sibling.set_lock_ttl(kLockTtlMs);
      sibling.set_txn_size(remote_primary ? 3 : 2);
      sibling.set_try_one_pc(false);
      auto* mutation = sibling.add_mutations();
      mutation->set_op(pb::store::Op::Put);
      mutation->set_key(keys_[1]);
      mutation->set_value(std::string(512, keys_[1].back()));
      auto prewritten = Call(&StoreServiceImpl::TxnPrewrite, sibling);
      ASSERT_EQ(prewritten.error().errcode(), pb::error::OK) << prewritten.ShortDebugString();
      ASSERT_EQ(prewritten.txn_result_size(), 0) << prewritten.ShortDebugString();
    }
    pb::common::KeyValue stale_lock;
    stale_lock.set_key(mvcc::Codec::EncodeKey(keys_.front(), Constant::kLockVer));
    ASSERT_TRUE(raw_engine_->Reader()->KvGet(Constant::kTxnLockCF, stale_lock.key(), *stale_lock.mutable_value()).ok());
    pb::common::KeyValue sibling_stale_lock;
    if (with_committed_sibling) {
      sibling_stale_lock.set_key(mvcc::Codec::EncodeKey(keys_[1], Constant::kLockVer));
      ASSERT_TRUE(raw_engine_->Reader()
                      ->KvGet(Constant::kTxnLockCF, sibling_stale_lock.key(), *sibling_stale_lock.mutable_value())
                      .ok());
    }
    pb::store::TxnCommitRequest commit;
    commit.set_start_ts(kStartTs);
    commit.set_commit_ts(kCommitTs);
    commit.add_keys(keys_.front());
    if (with_committed_sibling) commit.add_keys(keys_[1]);
    auto committed = Call(&StoreServiceImpl::TxnCommit, commit);
    ASSERT_EQ(committed.error().errcode(), pb::error::OK) << committed.ShortDebugString();
    ASSERT_EQ(committed.txn_result().ByteSizeLong(), 0);
    ASSERT_TRUE(raw_engine_->Writer()->KvPut(Constant::kTxnLockCF, stale_lock).ok());
    if (with_committed_sibling) {
      ASSERT_TRUE(raw_engine_->Writer()->KvPut(Constant::kTxnLockCF, sibling_stale_lock).ok());
    }
    ASSERT_NO_FATAL_FAILURE(OverwriteAndGc(keys_.front()));
  }

  // Reinsert the original optimistic 2PC locks after commit to simulate historical
  // locks coexisting with their committed versions, regardless of how they arose.
  void CommitWithStaleLocks(const std::vector<std::string>& keys) {
    ASSERT_NO_FATAL_FAILURE(Prewrite());
    std::vector<pb::common::KeyValue> locks;
    pb::store::TxnCommitRequest request;
    request.set_start_ts(kStartTs);
    request.set_commit_ts(kCommitTs);
    for (const auto& key : keys) {
      request.add_keys(key);
      auto& lock = locks.emplace_back();
      lock.set_key(mvcc::Codec::EncodeKey(key, Constant::kLockVer));
      ASSERT_TRUE(raw_engine_->Reader()->KvGet(Constant::kTxnLockCF, lock.key(), *lock.mutable_value()).ok());
      pb::store::LockInfo info;
      ASSERT_TRUE(info.ParseFromString(lock.value()));
      ASSERT_EQ(info.for_update_ts(), 0);
      ASSERT_EQ(info.lock_ts(), kStartTs);
      ASSERT_TRUE(info.short_value().empty());
      ASSERT_LT(info.lock_ttl(), kReadTs >> 18);
    }
    auto response = Call(&StoreServiceImpl::TxnCommit, request);
    ASSERT_EQ(response.error().errcode(), pb::error::OK) << response.ShortDebugString();
    ASSERT_EQ(response.txn_result().ByteSizeLong(), 0);
    auto committed = Dump();
    ASSERT_EQ(committed.write_keys_size(), keys.size());
    ASSERT_EQ(committed.lock_keys_size(), keys_.size() - keys.size());
    ASSERT_EQ(committed.data_keys_size(), keys_.size());
    for (const auto& lock : locks) {
      ASSERT_TRUE(raw_engine_->Writer()->KvPut(Constant::kTxnLockCF, lock).ok());
    }
  }

  pb::store::TxnCheckTxnStatusResponse CheckExpiredPrimary() {
    pb::store::TxnCheckTxnStatusRequest request;
    request.set_primary_key(keys_.front());
    request.set_lock_ts(kStartTs);
    request.set_caller_start_ts(kReadTs);
    request.set_current_ts(kReadTs);
    request.set_rollback_if_not_exist(true);
    return Call(&StoreServiceImpl::TxnCheckTxnStatus, request);
  }

  pb::store::TxnResolveLockResponse BatchResolve(int64_t commit_ts) {
    pb::store::TxnResolveLockRequest request;
    auto* info = request.add_txn_infos();
    info->set_start_ts(kStartTs);
    info->set_commit_ts(commit_ts);
    return Call(&StoreServiceImpl::TxnResolveLock, request);
  }

  pb::store::TxnPrewriteRequest MakeOptimisticRemotePrewrite(const std::vector<std::string>& keys) {
    pb::store::TxnPrewriteRequest request;
    request.set_primary_lock(region_->Range(false).end_key());
    request.set_start_ts(kStartTs);
    request.set_lock_ttl(kLockTtlMs);
    request.set_txn_size(keys.size() + 1);
    request.set_try_one_pc(false);
    for (const auto& key : keys) {
      auto* mutation = request.add_mutations();
      mutation->set_op(pb::store::Op::Put);
      mutation->set_key(key);
      mutation->set_value(std::string(512, key.back()));
    }
    return request;
  }

  enum class RollbackEntrypoint { kResolve, kBatchRollback, kBatchSinglePage, kBatchMultiPage };
  std::string last_rollback_error;

  int RollbackThrough(RollbackEntrypoint entrypoint) {
    if (entrypoint == RollbackEntrypoint::kBatchSinglePage ||
        entrypoint == RollbackEntrypoint::kBatchMultiPage) {
      const auto old_limit = FLAGS_stream_message_max_limit_size;
      FLAGS_stream_message_max_limit_size =
          entrypoint == RollbackEntrypoint::kBatchMultiPage ? 1 : 100;
      auto response = BatchResolve(0);
      FLAGS_stream_message_max_limit_size = old_limit;
      last_rollback_error = response.ShortDebugString();
      return response.error().errcode();
    }
    if (entrypoint == RollbackEntrypoint::kResolve) {
      pb::store::TxnResolveLockRequest request;
      request.set_start_ts(kStartTs);
      request.set_commit_ts(0);
      for (const auto& key : keys_) request.add_keys(key);
      auto response = Call(&StoreServiceImpl::TxnResolveLock, request);
      last_rollback_error = response.ShortDebugString();
      return response.error().errcode();
    }
    pb::store::TxnBatchRollbackRequest request;
    request.set_start_ts(kStartTs);
    for (const auto& key : keys_) request.add_keys(key);
    auto response = Call(&StoreServiceImpl::TxnBatchRollback, request);
    last_rollback_error = response.ShortDebugString();
    return response.error().errcode();
  }

  void PrepareInlineSecondary(pb::common::KeyValue& saved_lock, bool commit_secondary, bool pessimistic = false) {
    ResizeKeys(2);
    ASSERT_NO_FATAL_FAILURE(Prewrite(/*inline_secondaries=*/true, pessimistic));
    saved_lock.set_key(mvcc::Codec::EncodeKey(keys_[1], Constant::kLockVer));
    ASSERT_TRUE(raw_engine_->Reader()->KvGet(Constant::kTxnLockCF, saved_lock.key(), *saved_lock.mutable_value()).ok());
    pb::store::LockInfo lock;
    ASSERT_TRUE(lock.ParseFromString(saved_lock.value()));
    ASSERT_EQ(lock.for_update_ts(), pessimistic ? kStartTs + 1 : 0);
    // Reproduce an old store's on-disk prewrite: the small value was only in the lock.
    ASSERT_TRUE(lock.short_value().empty());
    const auto data_key = mvcc::Codec::EncodeKey(keys_[1], kStartTs);
    ASSERT_TRUE(raw_engine_->Reader()->KvGet(Constant::kTxnDataCF, data_key, *lock.mutable_short_value()).ok());
    ASSERT_EQ(lock.short_value(), std::string(32, keys_[1].back()));
    saved_lock.set_value(lock.SerializeAsString());
    ASSERT_TRUE(raw_engine_->Writer()->KvPut(Constant::kTxnLockCF, saved_lock).ok());
    ASSERT_TRUE(raw_engine_->Writer()->KvDelete(Constant::kTxnDataCF, data_key).ok());

    pb::store::TxnCommitRequest commit;
    commit.set_start_ts(kStartTs);
    commit.set_commit_ts(kCommitTs);
    commit.add_keys(keys_[0]);
    if (commit_secondary) commit.add_keys(keys_[1]);
    auto response = Call(&StoreServiceImpl::TxnCommit, commit);
    ASSERT_EQ(response.error().errcode(), pb::error::OK) << response.ShortDebugString();
    ASSERT_EQ(response.txn_result().ByteSizeLong(), 0);
  }

  void CheckDeletedInlineReplay(bool pessimistic);

  void RunGc() {
    auto manager = Server::GetInstance().GetStoreMetaManager()->GetGCSafePointManager();
    manager->SetGcFlagAndSafePointTs({{region_->Definition().tenant_id(), kReadTs}}, false);
    pb::store::TxnGcRequest gc;
    gc.set_safe_point_ts(kReadTs);
    auto response = Call(&StoreServiceImpl::TxnGc, gc);
    ASSERT_EQ(response.error().errcode(), pb::error::OK) << response.ShortDebugString();
  }

  void OverwriteAndGc(const std::string& key) {
    // Simulate a later ETL write coexisting with the historical lock. Let TxnGc reclaim the old version.
    pb::common::KeyValue data;
    data.set_key(mvcc::Codec::EncodeKey(key, kNewStartTs));
    data.set_value(std::string(512, 'Z'));
    ASSERT_TRUE(raw_engine_->Writer()->KvPut(Constant::kTxnDataCF, data).ok());
    pb::store::WriteInfo put;
    put.set_start_ts(kNewStartTs);
    put.set_op(pb::store::Op::Put);
    pb::common::KeyValue write;
    write.set_key(mvcc::Codec::EncodeKey(key, kNewCommitTs));
    write.set_value(put.SerializeAsString());
    ASSERT_TRUE(raw_engine_->Writer()->KvPut(Constant::kTxnWriteCF, write).ok());

    ASSERT_NO_FATAL_FAILURE(RunGc());
    std::string value;
    ASSERT_EQ(
        raw_engine_->Reader()->KvGet(Constant::kTxnWriteCF, mvcc::Codec::EncodeKey(key, kCommitTs), value).error_code(),
        pb::error::EKEY_NOT_FOUND);
    ASSERT_EQ(
        raw_engine_->Reader()->KvGet(Constant::kTxnDataCF, mvcc::Codec::EncodeKey(key, kStartTs), value).error_code(),
        pb::error::EKEY_NOT_FOUND);
  }

  pb::store::TxnScanResponse Scan() {
    pb::store::TxnScanRequest request;
    request.set_start_ts(kReadTs);
    *request.mutable_range()->mutable_range() = region_->Range(false);
    request.mutable_range()->set_with_start(true);
    request.set_limit(100);
    request.mutable_stream_meta()->set_limit(100);
    request.mutable_stream_meta()->set_close(true);
    return Call(&StoreServiceImpl::TxnScan, request);
  }

  void CheckCommittedRows(int updated_index = -1) {
    auto dump = Dump();
    EXPECT_EQ(dump.lock_keys_size(), 0);
    EXPECT_EQ(dump.data_keys_size(), keys_.size());
    ASSERT_EQ(dump.write_keys_size(), keys_.size());

    auto scan = Scan();
    ASSERT_EQ(scan.error().errcode(), pb::error::OK) << scan.error().ShortDebugString();
    ASSERT_EQ(scan.kvs_size(), keys_.size());
    for (int i = 0; i < scan.kvs_size(); ++i) {
      EXPECT_EQ(dump.write_keys(i).commit_ts(), i == updated_index ? kNewCommitTs : kCommitTs);
      EXPECT_EQ(dump.write_values(i).write_info().op(), pb::store::Op::Put);
      EXPECT_EQ(dump.write_values(i).write_info().start_ts(), i == updated_index ? kNewStartTs : kStartTs);
      EXPECT_EQ(scan.kvs(i).key(), keys_[i]);
      EXPECT_EQ(scan.kvs(i).value(), std::string(512, i == updated_index ? 'Z' : keys_[i].back()));
    }
  }

  void CheckPagedResolveAndRetry(int64_t commit_ts, int updated_index = -1) {
    for (int attempt = 0; attempt < 2; ++attempt) {
      const auto old_limit = FLAGS_stream_message_max_limit_size;
      FLAGS_stream_message_max_limit_size = 2;
      auto response = BatchResolve(commit_ts);
      FLAGS_stream_message_max_limit_size = old_limit;
      ASSERT_EQ(response.error().errcode(), pb::error::OK) << response.ShortDebugString();
      ASSERT_EQ(response.txn_result().ByteSizeLong(), 0);
      ASSERT_NO_FATAL_FAILURE(CheckCommittedRows(updated_index));
    }
  }

  static inline std::shared_ptr<Config> config_;
  static inline std::string test_root_path_;
  static inline std::shared_ptr<OrphanTestEngine> raw_engine_;
  static inline std::shared_ptr<BdbRawEngine> bdb_raw_engine_;
  static inline std::shared_ptr<CountingMonoEngine> mono_engine_;
  static inline WorkerSetPtr read_worker_set_;
  static inline WorkerSetPtr write_worker_set_;
  static inline std::unique_ptr<StoreServiceImpl> store_service_;
  store::RegionPtr region_;
  const std::string prefix_ = Helper::HexToString("74000000000001c590");
  std::vector<std::string> keys_{prefix_ + "1", prefix_ + "2", prefix_ + "3", prefix_ + "4"};

  void ResizeKeys(size_t count) {
    keys_ = {prefix_ + "1", prefix_ + "2", prefix_ + "3", prefix_ + "4"};
    keys_.resize(count);
  }
};

TEST_F(TxnOrphanLockBugTest, CommittedMutationStopsMixedPrewriteInEitherOrder) {
  pb::store::TxnPrewriteRequest request;
  request.set_primary_lock(region_->Range(false).end_key());  // Primary is outside this region.
  request.set_start_ts(kStartTs);
  request.set_lock_ttl(kLockTtlMs);
  request.set_txn_size(3);
  auto* committed = request.add_mutations();
  committed->set_op(pb::store::Op::Put);
  committed->set_key(keys_[0]);
  committed->set_value(std::string(512, 'A'));
  auto prewrite = Call(&StoreServiceImpl::TxnPrewrite, request);
  ASSERT_EQ(prewrite.error().errcode(), pb::error::OK);
  ASSERT_EQ(prewrite.txn_result_size(), 0);
  pb::store::TxnCommitRequest commit;
  commit.set_start_ts(kStartTs);
  commit.set_commit_ts(kCommitTs);
  commit.add_keys(keys_[0]);
  auto result = Call(&StoreServiceImpl::TxnCommit, commit);
  ASSERT_EQ(result.error().errcode(), pb::error::OK);
  ASSERT_EQ(result.txn_result().ByteSizeLong(), 0);

  auto* fresh = request.add_mutations();
  fresh->set_op(pb::store::Op::Put);
  fresh->set_key(keys_[1]);
  fresh->set_value(std::string(512, 'B'));
  for (bool reverse : {false, true}) {
    if (reverse) request.mutable_mutations()->SwapElements(0, 1);
    for (bool one_pc : {false, true}) {
      request.set_try_one_pc(one_pc);
      auto replay = Call(&StoreServiceImpl::TxnPrewrite, request);
      ASSERT_EQ(replay.error().errcode(), pb::error::OK) << replay.ShortDebugString();
      EXPECT_EQ(replay.txn_result_size(), 0);
      EXPECT_EQ(replay.one_pc_commit_ts(), one_pc ? kCommitTs : 0);
      auto dump = Dump();
      EXPECT_EQ(dump.lock_keys_size(), 0);
      EXPECT_EQ(dump.data_keys_size(), 1);
      ASSERT_EQ(dump.write_keys_size(), 1);
      EXPECT_EQ(dump.write_keys(0).commit_ts(), kCommitTs);
    }
  }
}

static pb::store::TxnPrewriteRequest MakeAsyncPrewrite(const std::vector<std::string>& keys) {
  pb::store::TxnPrewriteRequest request;
  request.set_primary_lock(keys.front());
  request.set_start_ts(kStartTs);
  request.set_lock_ttl(kLockTtlMs);
  request.set_txn_size(keys.size());
  request.set_use_async_commit(true);
  request.set_min_commit_ts(kStartTs + 10);
  for (const auto& key : keys) {
    if (key != keys.front()) request.add_secondaries(key);
    auto* mutation = request.add_mutations();
    mutation->set_op(pb::store::Op::Put);
    mutation->set_key(key);
    mutation->set_value(std::string(512, key.back()));
  }
  return request;
}

TEST_F(TxnOrphanLockBugTest, ResolveChecksAsyncSecondaryMinCommitTsBeforeWritingPrimary) {
  // Only the last secondary (page two) requires the higher timestamp.
  auto first = MakeAsyncPrewrite(keys_);
  auto last = first;
  last.clear_secondaries();
  last.clear_mutations();
  *last.add_mutations() = first.mutations(first.mutations_size() - 1);
  last.set_min_commit_ts(kCommitTs);
  first.mutable_mutations()->RemoveLast();
  auto first_result = Call(&StoreServiceImpl::TxnPrewrite, first);
  ASSERT_EQ(first_result.error().errcode(), pb::error::OK);
  ASSERT_EQ(first_result.txn_result_size(), 0);
  ASSERT_GT(first_result.min_commit_ts(), kStartTs);
  ASSERT_LT(first_result.min_commit_ts(), kCommitTs);
  auto last_result = Call(&StoreServiceImpl::TxnPrewrite, last);
  ASSERT_EQ(last_result.error().errcode(), pb::error::OK);
  ASSERT_EQ(last_result.txn_result_size(), 0);
  ASSERT_EQ(last_result.min_commit_ts(), kCommitTs);

  pb::store::TxnResolveLockRequest primary;
  primary.set_start_ts(kStartTs);
  primary.set_commit_ts(kCommitTs - 1);
  primary.add_keys(keys_.front());
  auto explicit_result = Call(&StoreServiceImpl::TxnResolveLock, primary);
  EXPECT_EQ(explicit_result.error().errcode(), pb::error::EILLEGAL_PARAMTETERS);
  auto dump = Dump();
  ASSERT_EQ(dump.write_keys_size(), 0);
  ASSERT_EQ(dump.lock_keys_size(), keys_.size());
  ASSERT_EQ(dump.data_keys_size(), keys_.size());

  const auto old_limit = FLAGS_stream_message_max_limit_size;
  FLAGS_stream_message_max_limit_size = 2;
  auto paged_result = BatchResolve(kCommitTs - 1);
  FLAGS_stream_message_max_limit_size = old_limit;
  EXPECT_EQ(paged_result.error().errcode(), pb::error::EILLEGAL_PARAMTETERS);
  dump = Dump();
  ASSERT_EQ(dump.write_keys_size(), 0);
  ASSERT_EQ(dump.lock_keys_size(), keys_.size());
  ASSERT_EQ(dump.data_keys_size(), keys_.size());
  CheckPagedResolveAndRetry(kCommitTs);
}

TEST_F(TxnOrphanLockBugTest, AsyncSecondaryCommitAndResolveHonorPrimaryRollbackDecision) {
  ResizeKeys(3);
  for (bool use_resolve : {false, true}) {
    if (use_resolve) CleanRegionCFs();

    // The primary records both secondaries, but only C was prewritten. A real
    // CheckSecondaryLocks RPC persists the exact rollback decision for S.
    auto prewrite = MakeAsyncPrewrite(keys_);
    prewrite.mutable_mutations()->RemoveLast();
    auto prewritten = Call(&StoreServiceImpl::TxnPrewrite, prewrite);
    ASSERT_EQ(prewritten.error().errcode(), pb::error::OK) << prewritten.ShortDebugString();
    ASSERT_EQ(prewritten.txn_result_size(), 0);
    ASSERT_GT(prewritten.min_commit_ts(), kStartTs);
    const int64_t commit_ts = prewritten.min_commit_ts();

    pb::store::TxnCheckSecondaryLocksRequest check;
    check.set_start_ts(kStartTs);
    check.add_keys(keys_[2]);
    auto checked = Call(&StoreServiceImpl::TxnCheckSecondaryLocks, check);
    ASSERT_EQ(checked.error().errcode(), pb::error::OK) << checked.ShortDebugString();
    ASSERT_EQ(checked.locks_size(), 0);
    EXPECT_EQ(checked.commit_ts(), 0);
    EXPECT_TRUE(checked.txn_result().has_txn_not_found());

    const auto before = Dump();
    ASSERT_EQ(before.lock_keys_size(), 2);
    ASSERT_EQ(before.data_keys_size(), 2);
    ASSERT_EQ(before.write_keys_size(), 1);
    ASSERT_EQ(before.write_keys(0).key(), keys_[2]);
    ASSERT_EQ(before.write_values(0).write_info().op(), pb::store::Op::Rollback);
    const auto writes_before = mono_engine_->writes.load();

    if (use_resolve) {
      pb::store::TxnResolveLockRequest resolve;
      resolve.set_start_ts(kStartTs);
      resolve.set_commit_ts(commit_ts);
      resolve.add_keys(keys_[1]);
      auto resolved = Call(&StoreServiceImpl::TxnResolveLock, resolve);
      EXPECT_EQ(resolved.error().errcode(), pb::error::EILLEGAL_PARAMTETERS) << resolved.ShortDebugString();
    } else {
      pb::store::TxnCommitRequest commit;
      commit.set_start_ts(kStartTs);
      commit.set_commit_ts(commit_ts);
      commit.add_keys(keys_[1]);
      auto committed = Call(&StoreServiceImpl::TxnCommit, commit);
      ASSERT_EQ(committed.error().errcode(), pb::error::OK) << committed.ShortDebugString();
      ASSERT_TRUE(committed.txn_result().has_write_conflict()) << committed.ShortDebugString();
      EXPECT_EQ(committed.txn_result().write_conflict().reason(), pb::store::WriteConflict::SelfRolledBack);
      EXPECT_EQ(committed.txn_result().write_conflict().key(), keys_[2]);
    }

    EXPECT_EQ(mono_engine_->writes.load(), writes_before);
    const auto after = Dump();
    EXPECT_EQ(DumpCfContent(after), DumpCfContent(before));
    ASSERT_EQ(after.write_keys_size(), 1);
    EXPECT_EQ(after.write_keys(0).key(), keys_[2]);
    EXPECT_EQ(after.write_values(0).write_info().op(), pb::store::Op::Rollback);
  }
}

TEST_F(TxnOrphanLockBugTest, AsyncPrimaryCommitAndResolveFailAfterSecondaryRollbackGc) {
  ResizeKeys(2);
  for (bool use_resolve : {false, true}) {
    if (use_resolve) CleanRegionCFs();

    auto prewrite = MakeAsyncPrewrite(keys_);
    prewrite.mutable_mutations()->RemoveLast();
    auto prewritten = Call(&StoreServiceImpl::TxnPrewrite, prewrite);
    ASSERT_EQ(prewritten.error().errcode(), pb::error::OK) << prewritten.ShortDebugString();
    ASSERT_EQ(prewritten.txn_result_size(), 0);
    ASSERT_GT(prewritten.min_commit_ts(), kStartTs);
    const int64_t commit_ts = prewritten.min_commit_ts();

    pb::store::TxnCheckSecondaryLocksRequest check;
    check.set_start_ts(kStartTs);
    check.add_keys(keys_[1]);
    auto checked = Call(&StoreServiceImpl::TxnCheckSecondaryLocks, check);
    ASSERT_EQ(checked.error().errcode(), pb::error::OK) << checked.ShortDebugString();
    ASSERT_TRUE(checked.txn_result().has_txn_not_found());
    const auto rollback_key = mvcc::Codec::EncodeKey(keys_[1], kStartTs);
    std::string value;
    ASSERT_TRUE(raw_engine_->Reader()->KvGet(Constant::kTxnWriteCF, rollback_key, value).ok());

    ASSERT_NO_FATAL_FAILURE(RunGc());
    ASSERT_EQ(raw_engine_->Reader()->KvGet(Constant::kTxnWriteCF, rollback_key, value).error_code(),
              pb::error::EKEY_NOT_FOUND);
    const auto before = Dump();
    ASSERT_EQ(before.lock_keys_size(), 1);
    ASSERT_EQ(before.lock_keys(0).key(), keys_[0]);
    ASSERT_EQ(before.data_keys_size(), 1);
    ASSERT_EQ(before.data_keys(0).key(), keys_[0]);
    ASSERT_EQ(before.write_keys_size(), 0);
    const auto writes_before = mono_engine_->writes.load();

    if (use_resolve) {
      pb::store::TxnResolveLockRequest resolve;
      resolve.set_start_ts(kStartTs);
      resolve.set_commit_ts(commit_ts);
      resolve.add_keys(keys_[0]);
      auto resolved = Call(&StoreServiceImpl::TxnResolveLock, resolve);
      EXPECT_EQ(resolved.error().errcode(), pb::error::EILLEGAL_PARAMTETERS) << resolved.ShortDebugString();
    } else {
      pb::store::TxnCommitRequest commit;
      commit.set_start_ts(kStartTs);
      commit.set_commit_ts(commit_ts);
      commit.add_keys(keys_[0]);
      auto committed = Call(&StoreServiceImpl::TxnCommit, commit);
      EXPECT_EQ(committed.error().errcode(), pb::error::EILLEGAL_PARAMTETERS) << committed.ShortDebugString();
    }

    EXPECT_EQ(mono_engine_->writes.load(), writes_before);
    const auto after = Dump();
    EXPECT_EQ(DumpCfContent(after), DumpCfContent(before));
    ASSERT_EQ(after.lock_keys_size(), 1);
    EXPECT_EQ(after.lock_keys(0).key(), keys_[0]);
    ASSERT_EQ(after.data_keys_size(), 1);
    EXPECT_EQ(after.data_keys(0).key(), keys_[0]);
    EXPECT_EQ(after.write_keys_size(), 0);
  }
}

TEST_F(TxnOrphanLockBugTest, AsyncPrimaryCommitAndResolveRejectMissingOrReplacementSecondary) {
  ResizeKeys(2);
  for (bool replacement : {false, true}) {
    for (bool use_resolve : {false, true}) {
      if (replacement || use_resolve) CleanRegionCFs();

      auto prewrite = MakeAsyncPrewrite(keys_);
      prewrite.mutable_mutations()->RemoveLast();
      auto prewritten = Call(&StoreServiceImpl::TxnPrewrite, prewrite);
      ASSERT_EQ(prewritten.error().errcode(), pb::error::OK) << prewritten.ShortDebugString();
      ASSERT_EQ(prewritten.txn_result_size(), 0);
      ASSERT_GT(prewritten.min_commit_ts(), kStartTs);
      const int64_t commit_ts = prewritten.min_commit_ts();

      if (replacement) {
        pb::store::LockInfo lock;
        lock.set_key(keys_[1]);
        lock.set_primary_lock(keys_[0]);
        lock.set_lock_ts(kNewStartTs);
        lock.set_lock_type(pb::store::Op::Put);
        lock.set_short_value("replacement transaction");
        pb::common::KeyValue kv;
        kv.set_key(mvcc::Codec::EncodeKey(keys_[1], Constant::kLockVer));
        kv.set_value(lock.SerializeAsString());
        ASSERT_TRUE(raw_engine_->Writer()->KvPut(Constant::kTxnLockCF, kv).ok());
      }

      const auto before = Dump();
      ASSERT_EQ(before.lock_keys_size(), replacement ? 2 : 1);
      ASSERT_EQ(before.data_keys_size(), 1);
      ASSERT_EQ(before.write_keys_size(), 0);
      const auto writes_before = mono_engine_->writes.load();

      if (use_resolve) {
        pb::store::TxnResolveLockRequest resolve;
        resolve.set_start_ts(kStartTs);
        resolve.set_commit_ts(commit_ts);
        resolve.add_keys(keys_[0]);
        auto resolved = Call(&StoreServiceImpl::TxnResolveLock, resolve);
        EXPECT_EQ(resolved.error().errcode(), pb::error::EILLEGAL_PARAMTETERS) << resolved.ShortDebugString();
      } else {
        pb::store::TxnCommitRequest commit;
        commit.set_start_ts(kStartTs);
        commit.set_commit_ts(commit_ts);
        commit.add_keys(keys_[0]);
        auto committed = Call(&StoreServiceImpl::TxnCommit, commit);
        EXPECT_EQ(committed.error().errcode(), pb::error::EILLEGAL_PARAMTETERS) << committed.ShortDebugString();
      }

      EXPECT_EQ(mono_engine_->writes.load(), writes_before);
      EXPECT_EQ(DumpCfContent(Dump()), DumpCfContent(before));
    }
  }
}

TEST_F(TxnOrphanLockBugTest, AsyncPrimaryCommitAndResolveRejectPessimisticSecondaryLock) {
  ResizeKeys(2);
  for (bool use_resolve : {false, true}) {
    if (use_resolve) CleanRegionCFs();

    auto prewrite = MakeAsyncPrewrite(keys_);
    prewrite.mutable_mutations()->RemoveLast();
    auto prewritten = Call(&StoreServiceImpl::TxnPrewrite, prewrite);
    ASSERT_EQ(prewritten.error().errcode(), pb::error::OK) << prewritten.ShortDebugString();
    ASSERT_EQ(prewritten.txn_result_size(), 0);
    const int64_t commit_ts = prewritten.min_commit_ts();

    pb::store::TxnPessimisticLockRequest acquire;
    acquire.set_primary_lock(keys_[0]);
    acquire.set_start_ts(kStartTs);
    acquire.set_lock_ttl(kLockTtlMs);
    acquire.set_for_update_ts(kStartTs + 1);
    auto* mutation = acquire.add_mutations();
    mutation->set_op(pb::store::Op::Lock);
    mutation->set_key(keys_[1]);
    auto locked = Call(&StoreServiceImpl::TxnPessimisticLock, acquire);
    ASSERT_EQ(locked.error().errcode(), pb::error::OK) << locked.ShortDebugString();
    ASSERT_EQ(locked.txn_result_size(), 0);

    std::string lock_value;
    ASSERT_TRUE(raw_engine_->Reader()
                    ->KvGet(Constant::kTxnLockCF, mvcc::Codec::EncodeKey(keys_[1], Constant::kLockVer), lock_value)
                    .ok());
    pb::store::LockInfo secondary_lock;
    ASSERT_TRUE(secondary_lock.ParseFromString(lock_value));
    ASSERT_EQ(secondary_lock.lock_ts(), kStartTs);
    ASSERT_EQ(secondary_lock.lock_type(), pb::store::Op::Lock);

    const auto before = Dump();
    const auto writes_before = mono_engine_->writes.load();
    if (use_resolve) {
      pb::store::TxnResolveLockRequest resolve;
      resolve.set_start_ts(kStartTs);
      resolve.set_commit_ts(commit_ts);
      resolve.add_keys(keys_[0]);
      auto resolved = Call(&StoreServiceImpl::TxnResolveLock, resolve);
      EXPECT_EQ(resolved.error().errcode(), pb::error::EILLEGAL_PARAMTETERS) << resolved.ShortDebugString();
    } else {
      pb::store::TxnCommitRequest commit;
      commit.set_start_ts(kStartTs);
      commit.set_commit_ts(commit_ts);
      commit.add_keys(keys_[0]);
      auto committed = Call(&StoreServiceImpl::TxnCommit, commit);
      EXPECT_EQ(committed.error().errcode(), pb::error::EILLEGAL_PARAMTETERS) << committed.ShortDebugString();
    }

    EXPECT_EQ(mono_engine_->writes.load(), writes_before);
    EXPECT_EQ(DumpCfContent(Dump()), DumpCfContent(before));
  }
}

TEST_F(TxnOrphanLockBugTest, SecondaryCommitsBetweenLockScanAndPrimaryLatch) {
  // Ordinary 2PC has no list of secondaries on the primary. The second page
  // must still include this key even if its lock vanishes during latch discovery.
  ASSERT_NO_FATAL_FAILURE(Prewrite());
  std::atomic<int> snapshots{0};
  pb::store::TxnCommitResponse committed;
  raw_engine_->before_snapshot = [&] {
    // The first snapshot belongs to the lock scan. The next is the pre-latch read.
    if (++snapshots != 2) return;
    pb::store::TxnCommitRequest commit;
    commit.set_start_ts(kStartTs);
    commit.set_commit_ts(kCommitTs);
    commit.add_keys(keys_.back());
    committed = Call(&StoreServiceImpl::TxnCommit, commit);
  };
  const auto limit = FLAGS_stream_message_max_limit_size;
  FLAGS_stream_message_max_limit_size = 2;
  auto resolved = BatchResolve(0);
  FLAGS_stream_message_max_limit_size = limit;
  raw_engine_->before_snapshot = nullptr;
  ASSERT_EQ(committed.error().errcode(), pb::error::OK);
  ASSERT_EQ(committed.txn_result().ByteSizeLong(), 0);
  ASSERT_EQ(resolved.error().errcode(), pb::error::EILLEGAL_PARAMTETERS);
  auto dump = Dump();
  ASSERT_EQ(dump.write_keys_size(), 1);
  EXPECT_EQ(dump.write_keys(0).key(), keys_.back());
  EXPECT_EQ(dump.write_keys(0).commit_ts(), kCommitTs);
  EXPECT_EQ(dump.lock_keys_size(), keys_.size() - 1);
  EXPECT_EQ(dump.data_keys_size(), keys_.size());
  CheckPagedResolveAndRetry(kCommitTs);
}

TEST_F(TxnOrphanLockBugTest, CommittedAsyncSecondaryWithoutLockPreventsPrimaryRollback) {
  auto request = MakeAsyncPrewrite(keys_);
  auto prewrite = Call(&StoreServiceImpl::TxnPrewrite, request);
  ASSERT_EQ(prewrite.error().errcode(), pb::error::OK);
  ASSERT_EQ(prewrite.txn_result_size(), 0);
  pb::store::TxnCommitRequest commit;
  commit.set_start_ts(kStartTs);
  commit.set_commit_ts(kCommitTs);
  commit.add_keys(keys_[1]);
  auto result = Call(&StoreServiceImpl::TxnCommit, commit);
  ASSERT_EQ(result.error().errcode(), pb::error::OK) << result.ShortDebugString();
  ASSERT_EQ(result.txn_result().ByteSizeLong(), 0);
  auto before = Dump();
  ASSERT_EQ(before.write_keys_size(), 1);
  ASSERT_EQ(before.write_keys(0).key(), keys_[1]);
  ASSERT_EQ(before.lock_keys_size(), keys_.size() - 1);
  for (const auto& lock : before.lock_keys()) ASSERT_NE(lock.key(), keys_[1]);

  // The committed secondary is invisible to a lock scan. Its primary still lists it.
  const auto old_limit = FLAGS_stream_message_max_limit_size;
  FLAGS_stream_message_max_limit_size = 2;
  auto paged = BatchResolve(0);
  FLAGS_stream_message_max_limit_size = old_limit;
  EXPECT_EQ(paged.error().errcode(), pb::error::EILLEGAL_PARAMTETERS);
  pb::store::TxnResolveLockRequest resolve;
  resolve.set_start_ts(kStartTs);
  resolve.add_keys(keys_.front());
  EXPECT_EQ(Call(&StoreServiceImpl::TxnResolveLock, resolve).error().errcode(), pb::error::EILLEGAL_PARAMTETERS);
  pb::store::TxnBatchRollbackRequest rollback;
  rollback.set_start_ts(kStartTs);
  rollback.add_keys(keys_.front());
  EXPECT_EQ(Call(&StoreServiceImpl::TxnBatchRollback, rollback).error().errcode(), pb::error::EILLEGAL_PARAMTETERS);
  auto after = Dump();
  ASSERT_EQ(after.lock_keys_size(), keys_.size() - 1);
  ASSERT_EQ(after.data_keys_size(), keys_.size());
  ASSERT_EQ(after.write_keys_size(), 1);
  EXPECT_EQ(after.write_values(0).write_info().op(), pb::store::Op::Put);
  EXPECT_EQ(after.write_keys(0).commit_ts(), kCommitTs);
  CheckPagedResolveAndRetry(kCommitTs);
}

TEST_F(TxnOrphanLockBugTest, PrewriteReplayReturnsPrimaryCommitTsWithPendingSecondary) {
  pb::store::TxnPrewriteRequest request;
  request.set_primary_lock(keys_[0]);
  request.set_start_ts(kStartTs);
  request.set_lock_ttl(kLockTtlMs);
  request.set_txn_size(2);
  request.set_use_async_commit(true);
  request.add_secondaries(keys_[1]);
  for (int i = 0; i < 2; ++i) {
    auto* mutation = request.add_mutations();
    mutation->set_op(pb::store::Op::Put);
    mutation->set_key(keys_[i]);
    mutation->set_value(std::string(512, keys_[i].back()));
  }
  auto prewrite = Call(&StoreServiceImpl::TxnPrewrite, request);
  ASSERT_EQ(prewrite.error().errcode(), pb::error::OK);
  ASSERT_EQ(prewrite.txn_result_size(), 0);
  ASSERT_GT(prewrite.min_commit_ts(), kStartTs);
  pb::store::TxnCommitRequest commit;
  commit.set_start_ts(kStartTs);
  commit.set_commit_ts(prewrite.min_commit_ts() + 10);
  commit.add_keys(keys_[0]);
  auto result = Call(&StoreServiceImpl::TxnCommit, commit);
  ASSERT_EQ(result.error().errcode(), pb::error::OK);
  ASSERT_EQ(result.txn_result().ByteSizeLong(), 0);

  for (bool reverse : {false, true}) {
    if (reverse) request.mutable_mutations()->SwapElements(0, 1);
    for (bool one_pc : {false, true}) {
      request.set_try_one_pc(one_pc);
      auto replay = Call(&StoreServiceImpl::TxnPrewrite, request);
      ASSERT_EQ(replay.error().errcode(), pb::error::OK) << replay.ShortDebugString();
      EXPECT_EQ(replay.txn_result_size(), 0);
      EXPECT_EQ(replay.min_commit_ts(), commit.commit_ts());
      EXPECT_EQ(replay.one_pc_commit_ts(), one_pc ? commit.commit_ts() : 0);
      auto dump = Dump();
      EXPECT_EQ(dump.lock_keys_size(), 1);
      EXPECT_EQ(dump.data_keys_size(), 2);
      ASSERT_EQ(dump.write_keys_size(), 1);
      EXPECT_EQ(dump.write_keys(0).commit_ts(), commit.commit_ts());
    }
  }
}

TEST_F(TxnOrphanLockBugTest, ExpiredCommittedPrimaryReturnsCommitTsAndResolvesSecondaries) {
  ASSERT_NO_FATAL_FAILURE(CommitWithStaleLocks(keys_));
  auto status = CheckExpiredPrimary();
  ASSERT_EQ(status.error().errcode(), pb::error::OK);
  ASSERT_EQ(status.commit_ts(), kCommitTs);
  EXPECT_EQ(status.action(), pb::store::Action::LockNotExistDoNothing);
  EXPECT_EQ(status.lock_ttl(), 0);
  EXPECT_EQ(Dump().lock_keys_size(), 3);
  CheckPagedResolveAndRetry(status.commit_ts());
}

TEST_F(TxnOrphanLockBugTest, StaleBatchRollbackProtectsAllPagesAndIsIdempotent) {
  ASSERT_NO_FATAL_FAILURE(CommitWithStaleLocks(keys_));
  CheckPagedResolveAndRetry(0);
}

TEST_F(TxnOrphanLockBugTest, ExplicitRollbackRejectsCommitAndResolveStillCleansStaleLocks) {
  ASSERT_NO_FATAL_FAILURE(CommitWithStaleLocks(keys_));
  const auto before = Dump();
  const auto writes_before = mono_engine_->writes.load();
  pb::store::TxnBatchRollbackRequest rollback;
  rollback.set_start_ts(kStartTs);
  rollback.add_keys(keys_[2]);
  rollback.add_keys(keys_[3]);
  auto rejected = Call(&StoreServiceImpl::TxnBatchRollback, rollback);
  ASSERT_EQ(rejected.error().errcode(), pb::error::EILLEGAL_PARAMTETERS);
  EXPECT_EQ(rejected.error().errmsg(), "cannot rollback already committed transaction");
  EXPECT_EQ(mono_engine_->writes.load(), writes_before);
  EXPECT_EQ(DumpCfContent(Dump()), DumpCfContent(before));

  // ResolveLock(commit_ts=0) retains its existing exact-commit cleanup semantics.
  pb::store::TxnResolveLockRequest resolve;
  resolve.set_start_ts(kStartTs);
  resolve.set_commit_ts(0);
  for (const auto& key : keys_) resolve.add_keys(key);
  ASSERT_EQ(Call(&StoreServiceImpl::TxnResolveLock, resolve).error().errcode(), pb::error::OK);
  CheckCommittedRows();
}

TEST_F(TxnOrphanLockBugTest, DirectRollbackRejectsCommittedPrimaryWithPendingSiblingWithoutMutation) {
  ResizeKeys(2);
  for (bool residual_lock : {false, true}) {
    CleanRegionCFs();
    ASSERT_NO_FATAL_FAILURE(Prewrite());
    pb::common::KeyValue primary_lock;
    primary_lock.set_key(mvcc::Codec::EncodeKey(keys_[0], Constant::kLockVer));
    ASSERT_TRUE(
        raw_engine_->Reader()->KvGet(Constant::kTxnLockCF, primary_lock.key(), *primary_lock.mutable_value()).ok());
    pb::store::TxnCommitRequest commit;
    commit.set_start_ts(kStartTs);
    commit.set_commit_ts(kCommitTs);
    commit.add_keys(keys_[0]);
    auto committed = Call(&StoreServiceImpl::TxnCommit, commit);
    ASSERT_EQ(committed.error().errcode(), pb::error::OK) << committed.ShortDebugString();
    if (residual_lock) {
      ASSERT_TRUE(raw_engine_->Writer()->KvPut(Constant::kTxnLockCF, primary_lock).ok());
    }

    const auto before = Dump();
    const auto writes_before = mono_engine_->writes.load();
    pb::store::TxnBatchRollbackRequest rollback;
    rollback.set_start_ts(kStartTs);
    for (bool pending_first : {false, true}) {
      rollback.clear_keys();
      rollback.add_keys(keys_[pending_first ? 1 : 0]);
      rollback.add_keys(keys_[pending_first ? 0 : 1]);
      auto response = Call(&StoreServiceImpl::TxnBatchRollback, rollback);
      ASSERT_EQ(response.error().errcode(), pb::error::EILLEGAL_PARAMTETERS) << response.ShortDebugString();
      EXPECT_EQ(response.error().errmsg(), "cannot rollback already committed transaction");
      EXPECT_EQ(mono_engine_->writes.load(), writes_before);
      const auto after = Dump();
      EXPECT_EQ(DumpCfContent(after), DumpCfContent(before));
      ASSERT_EQ(after.write_keys_size(), 1);
      EXPECT_EQ(after.write_values(0).write_info().op(), pb::store::Op::Put);
      EXPECT_EQ(after.lock_keys_size(), residual_lock ? 2 : 1);
    }
  }
}

TEST_F(TxnOrphanLockBugTest, DirectRollbackStillAbortsUncommittedRemotePrimaryTransaction) {
  ResizeKeys(2);
  ASSERT_NO_FATAL_FAILURE(Prewrite(false, false, /*remote_primary=*/true));
  pb::store::TxnBatchRollbackRequest rollback;
  rollback.set_start_ts(kStartTs);
  for (const auto& key : keys_) rollback.add_keys(key);
  auto response = Call(&StoreServiceImpl::TxnBatchRollback, rollback);
  ASSERT_EQ(response.error().errcode(), pb::error::OK) << response.ShortDebugString();
  auto dump = Dump();
  EXPECT_EQ(dump.lock_keys_size(), 0);
  EXPECT_EQ(dump.data_keys_size(), 0);
  ASSERT_EQ(dump.write_keys_size(), keys_.size());
  for (const auto& write : dump.write_values()) {
    EXPECT_EQ(write.write_info().op(), pb::store::Op::Rollback);
  }
}

TEST_F(TxnOrphanLockBugTest, DirectRollbackMissingDecisionBelowSafePointFailsClosed) {
  ResizeKeys(1);
  auto manager = Server::GetInstance().GetStoreMetaManager()->GetGCSafePointManager();
  const auto tenant = region_->Definition().tenant_id();
  manager->SetGcFlagAndSafePointTs({{tenant, kReadTs}}, false);
  const auto before = Dump();
  const auto writes_before = mono_engine_->writes.load();
  pb::store::TxnBatchRollbackRequest rollback;
  rollback.set_start_ts(kStartTs);
  rollback.add_keys(keys_[0]);
  auto rejected = Call(&StoreServiceImpl::TxnBatchRollback, rollback);
  ASSERT_EQ(rejected.error().errcode(), pb::error::EILLEGAL_PARAMTETERS) << rejected.ShortDebugString();
  EXPECT_EQ(rejected.error().errmsg(), "rollback decision may have been reclaimed by GC");
  EXPECT_EQ(mono_engine_->writes.load(), writes_before);
  EXPECT_EQ(DumpCfContent(Dump()), DumpCfContent(before));

  manager->SetGcFlagAndSafePointTs({{tenant, kStartTs}}, false);
  auto allowed = Call(&StoreServiceImpl::TxnBatchRollback, rollback);
  ASSERT_EQ(allowed.error().errcode(), pb::error::OK) << allowed.ShortDebugString();
  EXPECT_EQ(mono_engine_->writes.load(), writes_before + 1);
  auto dump = Dump();
  EXPECT_EQ(dump.lock_keys_size(), 0);
  EXPECT_EQ(dump.data_keys_size(), 0);
  ASSERT_EQ(dump.write_keys_size(), 1);
  EXPECT_EQ(dump.write_values(0).write_info().op(), pb::store::Op::Rollback);
}

TEST_F(TxnOrphanLockBugTest, PessimisticRollbackRejectsCommittedPrimaryWithoutMutation) {
  ResizeKeys(1);
  ASSERT_NO_FATAL_FAILURE(Prewrite(false, /*pessimistic=*/true));
  pb::store::TxnCommitRequest commit;
  commit.set_start_ts(kStartTs);
  commit.set_commit_ts(kCommitTs);
  commit.add_keys(keys_[0]);
  auto committed = Call(&StoreServiceImpl::TxnCommit, commit);
  ASSERT_EQ(committed.error().errcode(), pb::error::OK) << committed.ShortDebugString();
  ASSERT_EQ(Dump().lock_keys_size(), 0);
  const auto before = Dump();
  const auto writes_before = mono_engine_->writes.load();

  pb::store::TxnPessimisticRollbackRequest rollback;
  rollback.set_start_ts(kStartTs);
  rollback.set_for_update_ts(kStartTs + 1);
  rollback.add_keys(keys_[0]);
  auto response = Call(&StoreServiceImpl::TxnPessimisticRollback, rollback);
  ASSERT_EQ(response.error().errcode(), pb::error::EILLEGAL_PARAMTETERS) << response.ShortDebugString();
  EXPECT_EQ(response.error().errmsg(), "cannot rollback already committed transaction");
  EXPECT_EQ(mono_engine_->writes.load(), writes_before);
  EXPECT_EQ(DumpCfContent(Dump()), DumpCfContent(before));
}

TEST_F(TxnOrphanLockBugTest, PessimisticRollbackSecondaryRejectsCommittedPrimaryAndPreservesStatementRollback) {
  ResizeKeys(2);
  pb::common::KeyValue residual_lock;
  mono_engine_->before_prewrite = [&] {
    residual_lock.set_key(mvcc::Codec::EncodeKey(keys_[1], Constant::kLockVer));
    EXPECT_TRUE(raw_engine_->Reader()
                    ->KvGet(Constant::kTxnLockCF, residual_lock.key(), *residual_lock.mutable_value())
                    .ok());
  };
  ASSERT_NO_FATAL_FAILURE(Prewrite(false, /*pessimistic=*/true));
  mono_engine_->before_prewrite = nullptr;
  ASSERT_FALSE(residual_lock.value().empty());
  pb::store::LockInfo pure_lock;
  ASSERT_TRUE(pure_lock.ParseFromString(residual_lock.value()));
  ASSERT_EQ(pure_lock.lock_type(), pb::store::Op::Lock);

  pb::store::TxnCommitRequest commit;
  commit.set_start_ts(kStartTs);
  commit.set_commit_ts(kCommitTs);
  commit.add_keys(keys_[0]);
  auto committed = Call(&StoreServiceImpl::TxnCommit, commit);
  ASSERT_EQ(committed.error().errcode(), pb::error::OK) << committed.ShortDebugString();
  ASSERT_TRUE(raw_engine_->Writer()->KvPut(Constant::kTxnLockCF, residual_lock).ok());

  const auto before = Dump();
  const auto writes_before = mono_engine_->writes.load();
  pb::store::TxnPessimisticRollbackRequest rollback;
  rollback.set_start_ts(kStartTs);
  rollback.set_for_update_ts(kStartTs + 1);
  rollback.add_keys(keys_[1]);
  auto rejected = Call(&StoreServiceImpl::TxnPessimisticRollback, rollback);
  EXPECT_EQ(rejected.error().errcode(), pb::error::EILLEGAL_PARAMTETERS) << rejected.ShortDebugString();
  EXPECT_EQ(rejected.error().errmsg(), "cannot rollback already committed transaction");
  EXPECT_EQ(mono_engine_->writes.load(), writes_before);
  EXPECT_EQ(DumpCfContent(Dump()), DumpCfContent(before));

  // A secondary statement rollback remains valid while its primary is only locked.
  CleanRegionCFs();
  pb::store::TxnPessimisticLockRequest acquire;
  acquire.set_primary_lock(keys_[0]);
  acquire.set_start_ts(kStartTs);
  acquire.set_lock_ttl(kLockTtlMs);
  acquire.set_for_update_ts(kStartTs + 1);
  for (const auto& key : keys_) {
    auto* mutation = acquire.add_mutations();
    mutation->set_op(pb::store::Op::Lock);
    mutation->set_key(key);
  }
  auto locked = Call(&StoreServiceImpl::TxnPessimisticLock, acquire);
  ASSERT_EQ(locked.error().errcode(), pb::error::OK) << locked.ShortDebugString();
  auto allowed = Call(&StoreServiceImpl::TxnPessimisticRollback, rollback);
  ASSERT_EQ(allowed.error().errcode(), pb::error::OK) << allowed.ShortDebugString();
  EXPECT_EQ(allowed.txn_result_size(), 0);
  auto dump = Dump();
  ASSERT_EQ(dump.lock_keys_size(), 1);
  EXPECT_EQ(dump.lock_keys(0).key(), keys_[0]);
  EXPECT_EQ(dump.write_keys_size(), 0);
}

TEST_F(TxnOrphanLockBugTest, PessimisticRollbackPureLockCleanupIsUnchangedBelowSafePoint) {
  ResizeKeys(1);
  pb::store::TxnPessimisticLockRequest acquire;
  acquire.set_primary_lock(keys_[0]);
  acquire.set_start_ts(kStartTs);
  acquire.set_lock_ttl(kLockTtlMs);
  acquire.set_for_update_ts(kStartTs + 1);
  auto* mutation = acquire.add_mutations();
  mutation->set_op(pb::store::Op::Lock);
  mutation->set_key(keys_[0]);
  auto locked = Call(&StoreServiceImpl::TxnPessimisticLock, acquire);
  ASSERT_EQ(locked.error().errcode(), pb::error::OK) << locked.ShortDebugString();
  ASSERT_EQ(locked.txn_result_size(), 0);
  auto manager = Server::GetInstance().GetStoreMetaManager()->GetGCSafePointManager();
  manager->SetGcFlagAndSafePointTs({{region_->Definition().tenant_id(), kReadTs}}, false);

  pb::store::TxnPessimisticRollbackRequest rollback;
  rollback.set_start_ts(kStartTs);
  rollback.set_for_update_ts(kStartTs + 1);
  rollback.add_keys(keys_[0]);
  auto response = Call(&StoreServiceImpl::TxnPessimisticRollback, rollback);
  ASSERT_EQ(response.error().errcode(), pb::error::OK) << response.ShortDebugString();
  EXPECT_EQ(response.txn_result_size(), 0);
  auto dump = Dump();
  EXPECT_EQ(dump.lock_keys_size(), 0);
  EXPECT_EQ(dump.data_keys_size(), 0);
  EXPECT_EQ(dump.write_keys_size(), 0);
}

TEST_F(TxnOrphanLockBugTest, PessimisticRollbackMissingDecisionBelowSafePointFailsClosed) {
  ResizeKeys(1);
  auto manager = Server::GetInstance().GetStoreMetaManager()->GetGCSafePointManager();
  const auto tenant = region_->Definition().tenant_id();
  manager->SetGcFlagAndSafePointTs({{tenant, kReadTs}}, false);
  const auto before = Dump();
  const auto writes_before = mono_engine_->writes.load();
  pb::store::TxnPessimisticRollbackRequest rollback;
  rollback.set_start_ts(kStartTs);
  rollback.set_for_update_ts(kStartTs + 1);
  rollback.add_keys(keys_[0]);
  auto rejected = Call(&StoreServiceImpl::TxnPessimisticRollback, rollback);
  ASSERT_EQ(rejected.error().errcode(), pb::error::EILLEGAL_PARAMTETERS) << rejected.ShortDebugString();
  EXPECT_EQ(rejected.error().errmsg(), "rollback decision may have been reclaimed by GC");
  EXPECT_EQ(mono_engine_->writes.load(), writes_before);
  EXPECT_EQ(DumpCfContent(Dump()), DumpCfContent(before));

  manager->SetGcFlagAndSafePointTs({{tenant, kStartTs}}, false);
  auto allowed = Call(&StoreServiceImpl::TxnPessimisticRollback, rollback);
  ASSERT_EQ(allowed.error().errcode(), pb::error::OK) << allowed.ShortDebugString();
  EXPECT_EQ(mono_engine_->writes.load(), writes_before);
  EXPECT_EQ(DumpCfContent(Dump()), DumpCfContent(before));

  manager->SetGcFlagAndSafePointTs({{tenant, kReadTs}}, false);
  pb::store::WriteInfo rollback_write;
  rollback_write.set_start_ts(kStartTs);
  rollback_write.set_op(pb::store::Op::Rollback);
  pb::common::KeyValue kv;
  kv.set_key(mvcc::Codec::EncodeKey(keys_[0], kStartTs));
  kv.set_value(rollback_write.SerializeAsString());
  ASSERT_TRUE(raw_engine_->Writer()->KvPut(Constant::kTxnWriteCF, kv).ok());
  const auto with_rollback = Dump();
  auto exact_rollback = Call(&StoreServiceImpl::TxnPessimisticRollback, rollback);
  ASSERT_EQ(exact_rollback.error().errcode(), pb::error::OK) << exact_rollback.ShortDebugString();
  EXPECT_EQ(mono_engine_->writes.load(), writes_before);
  EXPECT_EQ(DumpCfContent(Dump()), DumpCfContent(with_rollback));
}

TEST_F(TxnOrphanLockBugTest, ExpiredUncommittedPrimaryStillRollsBack) {
  ResizeKeys(1);
  ASSERT_NO_FATAL_FAILURE(Prewrite());
  auto status = CheckExpiredPrimary();
  ASSERT_EQ(status.error().errcode(), pb::error::OK);
  EXPECT_EQ(status.action(), pb::store::Action::TTLExpireRollback);
  EXPECT_EQ(status.commit_ts(), 0);
  auto dump = Dump();
  EXPECT_EQ(dump.data_keys_size(), 0);
  EXPECT_EQ(dump.lock_keys_size(), 0);
  ASSERT_EQ(dump.write_keys_size(), 1);
  EXPECT_EQ(dump.write_values(0).write_info().op(), pb::store::Op::Rollback);
}

TEST_F(TxnOrphanLockBugTest, MissingCommittedDataPreservesLockAndWrite) {
  ResizeKeys(1);
  ASSERT_NO_FATAL_FAILURE(CommitWithStaleLocks(keys_));
  ASSERT_TRUE(raw_engine_->Writer()->KvDelete(Constant::kTxnDataCF, mvcc::Codec::EncodeKey(keys_[0], kStartTs)).ok());
  EXPECT_NE(CheckExpiredPrimary().error().errcode(), pb::error::OK);
  EXPECT_NE(BatchResolve(0).error().errcode(), pb::error::OK);
  auto dump = Dump();
  EXPECT_EQ(dump.lock_keys_size(), 1);
  ASSERT_EQ(dump.write_keys_size(), 1);
  EXPECT_EQ(dump.write_values(0).write_info().op(), pb::store::Op::Put);
}

TEST_F(TxnOrphanLockBugTest, ContradictoryCommitAndRollbackPreserveAllRecords) {
  ResizeKeys(1);
  ASSERT_NO_FATAL_FAILURE(CommitWithStaleLocks(keys_));
  pb::store::WriteInfo rollback;
  rollback.set_start_ts(kStartTs);
  rollback.set_op(pb::store::Op::Rollback);
  pb::common::KeyValue kv;
  kv.set_key(mvcc::Codec::EncodeKey(keys_.front(), kStartTs));
  kv.set_value(rollback.SerializeAsString());
  ASSERT_TRUE(raw_engine_->Writer()->KvPut(Constant::kTxnWriteCF, kv).ok());

  EXPECT_NE(CheckExpiredPrimary().error().errcode(), pb::error::OK);
  EXPECT_NE(BatchResolve(0).error().errcode(), pb::error::OK);
  auto dump = Dump();
  EXPECT_EQ(dump.lock_keys_size(), 1);
  EXPECT_EQ(dump.data_keys_size(), 1);
  ASSERT_EQ(dump.write_keys_size(), 2);
  EXPECT_EQ(dump.write_values(0).write_info().op(), pb::store::Op::Put);
  EXPECT_EQ(dump.write_values(1).write_info().op(), pb::store::Op::Rollback);
}

TEST_F(TxnOrphanLockBugTest, MixedCommittedAndPendingLocksRejectRollbackWithoutMutation) {
  ASSERT_NO_FATAL_FAILURE(CommitWithStaleLocks({keys_.back()}));
  const auto old_limit = FLAGS_stream_message_max_limit_size;
  FLAGS_stream_message_max_limit_size = 2;
  auto response = BatchResolve(0);
  FLAGS_stream_message_max_limit_size = old_limit;
  EXPECT_NE(response.error().errcode(), pb::error::OK);
  auto dump = Dump();
  EXPECT_EQ(dump.lock_keys_size(), keys_.size());
  EXPECT_EQ(dump.data_keys_size(), keys_.size());
  ASSERT_EQ(dump.write_keys_size(), 1);
  EXPECT_EQ(dump.write_values(0).write_info().op(), pb::store::Op::Put);
}

TEST_F(TxnOrphanLockBugTest, RolledBackPrimaryConflictsWithCommittedStaleSecondariesAtAnyPageSize) {
  ASSERT_NO_FATAL_FAILURE(CommitWithStaleLocks({keys_[1], keys_[2], keys_[3]}));
  ASSERT_EQ(CheckExpiredPrimary().action(), pb::store::Action::TTLExpireRollback);
  const auto writes_before = mono_engine_->writes.load();
  pb::store::TxnBatchRollbackRequest rollback;
  rollback.set_start_ts(kStartTs);
  rollback.add_keys(keys_[1]);
  EXPECT_EQ(Call(&StoreServiceImpl::TxnBatchRollback, rollback).error().errcode(), pb::error::EILLEGAL_PARAMTETERS);
  for (int limit : {4, 2}) {
    const auto old_limit = FLAGS_stream_message_max_limit_size;
    FLAGS_stream_message_max_limit_size = limit;
    auto result = BatchResolve(0);
    FLAGS_stream_message_max_limit_size = old_limit;
    EXPECT_EQ(result.error().errcode(), pb::error::EILLEGAL_PARAMTETERS);
  }
  EXPECT_EQ(mono_engine_->writes.load(), writes_before);
  auto dump = Dump();
  EXPECT_EQ(dump.lock_keys_size(), 3);
  EXPECT_EQ(dump.data_keys_size(), 3);
  EXPECT_EQ(dump.write_keys_size(), 4);
}

TEST_F(TxnOrphanLockBugTest, StaleRollbackAfterPrimaryCleanupPreservesPendingSecondaries) {
  ASSERT_NO_FATAL_FAILURE(CommitWithStaleLocks({keys_.front()}));
  ASSERT_EQ(CheckExpiredPrimary().commit_ts(), kCommitTs);
  EXPECT_NE(BatchResolve(0).error().errcode(), pb::error::OK);
  pb::store::TxnBatchRollbackRequest rollback;
  rollback.set_start_ts(kStartTs);
  rollback.add_keys(keys_.back());
  EXPECT_NE(Call(&StoreServiceImpl::TxnBatchRollback, rollback).error().errcode(), pb::error::OK);
  auto dump = Dump();
  EXPECT_EQ(dump.lock_keys_size(), 3);
  EXPECT_EQ(dump.data_keys_size(), keys_.size());
  EXPECT_EQ(dump.write_keys_size(), 1);
  CheckPagedResolveAndRetry(kCommitTs);
}

TEST_F(TxnOrphanLockBugTest, ResolveDoesNotDeleteAReplacementLock) {
  ResizeKeys(1);
  ASSERT_NO_FATAL_FAILURE(CommitWithStaleLocks(keys_));
  pb::store::LockInfo replacement;
  replacement.set_key(keys_.front());
  replacement.set_primary_lock(keys_.front());
  replacement.set_lock_ts(kReadTs);
  replacement.set_lock_type(pb::store::Op::Put);
  replacement.set_short_value("new transaction");
  pb::common::KeyValue kv;
  kv.set_key(mvcc::Codec::EncodeKey(keys_.front(), Constant::kLockVer));
  kv.set_value(replacement.SerializeAsString());
  ASSERT_TRUE(raw_engine_->Writer()->KvPut(Constant::kTxnLockCF, kv).ok());
  EXPECT_EQ(CheckExpiredPrimary().commit_ts(), kCommitTs);
  pb::store::TxnResolveLockRequest resolve;
  resolve.set_start_ts(kStartTs);
  resolve.add_keys(keys_.front());
  ASSERT_EQ(Call(&StoreServiceImpl::TxnResolveLock, resolve).error().errcode(), pb::error::OK);
  std::string value;
  ASSERT_TRUE(raw_engine_->Reader()->KvGet(Constant::kTxnLockCF, kv.key(), value).ok());
  EXPECT_EQ(value, kv.value());
  EXPECT_EQ(Dump().data_keys_size(), 1);
}

TEST_F(TxnOrphanLockBugTest, ResolveRejectsMissingPrewriteData) {
  ResizeKeys(1);
  ASSERT_NO_FATAL_FAILURE(Prewrite());
  ASSERT_TRUE(raw_engine_->Writer()->KvDelete(Constant::kTxnDataCF, mvcc::Codec::EncodeKey(keys_[0], kStartTs)).ok());
  EXPECT_NE(BatchResolve(kCommitTs).error().errcode(), pb::error::OK);
  auto dump = Dump();
  EXPECT_EQ(dump.lock_keys_size(), 1);
  EXPECT_EQ(dump.write_keys_size(), 0);
}

TEST_F(TxnOrphanLockBugTest, SecondaryOnlyRollbackRejectedWhileInRegionPrimaryStillLocked) {
  ASSERT_NO_FATAL_FAILURE(Prewrite());

  pb::store::TxnBatchRollbackRequest sec_rb;
  sec_rb.set_start_ts(kStartTs);
  sec_rb.add_keys(keys_[1]);
  EXPECT_EQ(Call(&StoreServiceImpl::TxnBatchRollback, sec_rb).error().errcode(), pb::error::EILLEGAL_PARAMTETERS);

  pb::store::TxnResolveLockRequest sec_res;
  sec_res.set_start_ts(kStartTs);
  sec_res.set_commit_ts(0);
  sec_res.add_keys(keys_[1]);
  EXPECT_EQ(Call(&StoreServiceImpl::TxnResolveLock, sec_res).error().errcode(), pb::error::EILLEGAL_PARAMTETERS);

  // Secondary data and locks remain intact so full optimistic commit succeeds atomically.
  pb::store::TxnCommitRequest commit;
  commit.set_start_ts(kStartTs);
  commit.set_commit_ts(kCommitTs);
  for (const auto& key : keys_) {
    commit.add_keys(key);
  }
  auto commit_resp = Call(&StoreServiceImpl::TxnCommit, commit);
  ASSERT_EQ(commit_resp.error().errcode(), pb::error::OK) << commit_resp.ShortDebugString();
  ASSERT_EQ(commit_resp.txn_result().ByteSizeLong(), 0);
  CheckCommittedRows();
}

TEST_F(TxnOrphanLockBugTest, PaginatedBatchResolveLockAndConcurrentCommitNeverSplitBrain) {
  // Put primary on page 2 (keys_[3]) while secondaries keys_[0..2] start on page 1.
  auto prewrite_primary_last = [&](int64_t start_ts) {
    pb::store::TxnPrewriteRequest req;
    req.set_primary_lock(keys_.back());
    req.set_start_ts(start_ts);
    req.set_lock_ttl(kLockTtlMs);
    req.set_txn_size(keys_.size());
    req.set_try_one_pc(false);
    for (const auto& key : keys_) {
      auto* m = req.add_mutations();
      m->set_op(pb::store::Op::Put);
      m->set_key(key);
      m->set_value(std::string(512, key.back()));
    }
    auto resp = Call(&StoreServiceImpl::TxnPrewrite, req);
    ASSERT_EQ(resp.error().errcode(), pb::error::OK) << resp.ShortDebugString();
    ASSERT_EQ(resp.txn_result_size(), 0);
  };

  // 1. Paginated rollback when primary is on page 2 persists primary rollback first and cleans all pages.
  ASSERT_NO_FATAL_FAILURE(prewrite_primary_last(kStartTs));
  const auto old_limit = FLAGS_stream_message_max_limit_size;
  FLAGS_stream_message_max_limit_size = 2;
  auto rb_resp = BatchResolve(0);
  FLAGS_stream_message_max_limit_size = old_limit;
  ASSERT_EQ(rb_resp.error().errcode(), pb::error::OK) << rb_resp.ShortDebugString();
  auto dump = Dump();
  EXPECT_EQ(dump.lock_keys_size(), 0);
  EXPECT_EQ(dump.data_keys_size(), 0);
  ASSERT_EQ(dump.write_keys_size(), keys_.size());
  for (int i = 0; i < dump.write_values_size(); ++i) {
    EXPECT_EQ(dump.write_values(i).write_info().op(), pb::store::Op::Rollback);
  }

  // 2. Concurrent primary commit vs secondary BatchResolveLock(0) across 8 rounds:
  //    outcome must ALWAYS be either all-committed (with intact 512B data) or all-rolled-back, never split-brain.
  for (int round = 0; round < 8; ++round) {
    CleanRegionCFs();
    const int64_t ts_start = kStartTs + 1000 + round * 100;
    const int64_t ts_commit = ts_start + 20;
    ASSERT_NO_FATAL_FAILURE(prewrite_primary_last(ts_start));

    pb::store::TxnCommitResponse pk_commit_resp;
    pb::store::TxnResolveLockResponse resolve_rb_resp;
    std::thread t_commit([&]() {
      pb::store::TxnCommitRequest creq;
      creq.set_start_ts(ts_start);
      creq.set_commit_ts(ts_commit);
      creq.add_keys(keys_.back());
      pk_commit_resp = Call(&StoreServiceImpl::TxnCommit, creq);
    });
    std::thread t_rollback([&]() {
      pb::store::TxnResolveLockRequest rreq;
      auto* info = rreq.add_txn_infos();
      info->set_start_ts(ts_start);
      info->set_commit_ts(0);
      resolve_rb_resp = Call(&StoreServiceImpl::TxnResolveLock, rreq);
    });
    t_commit.join();
    t_rollback.join();

    const bool pk_committed =
        pk_commit_resp.error().errcode() == pb::error::OK && pk_commit_resp.txn_result().ByteSizeLong() == 0;
    if (pk_committed) {
      pb::store::TxnCommitRequest sec_commit;
      sec_commit.set_start_ts(ts_start);
      sec_commit.set_commit_ts(ts_commit);
      for (size_t i = 0; i + 1 < keys_.size(); ++i) {
        sec_commit.add_keys(keys_[i]);
      }
      auto sec_resp = Call(&StoreServiceImpl::TxnCommit, sec_commit);
      ASSERT_EQ(sec_resp.error().errcode(), pb::error::OK) << sec_resp.ShortDebugString();
      ASSERT_EQ(sec_resp.txn_result().ByteSizeLong(), 0) << sec_resp.ShortDebugString();

      pb::store::TxnScanRequest sreq;
      sreq.set_start_ts(ts_commit + 10);
      *sreq.mutable_range()->mutable_range() = region_->Range(false);
      sreq.mutable_range()->set_with_start(true);
      sreq.set_limit(100);
      sreq.mutable_stream_meta()->set_limit(100);
      sreq.mutable_stream_meta()->set_close(true);
      auto scan = Call(&StoreServiceImpl::TxnScan, sreq);
      ASSERT_EQ(scan.error().errcode(), pb::error::OK) << scan.ShortDebugString();
      ASSERT_EQ(scan.kvs_size(), keys_.size());
    } else {
      ASSERT_TRUE(pk_commit_resp.txn_result().has_write_conflict());
      ASSERT_EQ(resolve_rb_resp.error().errcode(), pb::error::OK);
      auto d = Dump();
      EXPECT_EQ(d.lock_keys_size(), 0);
      EXPECT_EQ(d.data_keys_size(), 0);
    }
  }
}

TEST_F(TxnOrphanLockBugTest, AsyncCommitSecondaryBatchPreservesFlagMinCommitTsAndCheckSecondaryLocksCleansOrphanLock) {
  // Batch 1: primary with use_async_commit=true and secondaries list.
  pb::store::TxnPrewriteRequest pk_req;
  pk_req.set_primary_lock(keys_[0]);
  pk_req.set_start_ts(kStartTs);
  pk_req.set_lock_ttl(kLockTtlMs);
  pk_req.set_txn_size(3);
  pk_req.set_use_async_commit(true);
  pk_req.set_min_commit_ts(kStartTs + 10);
  pk_req.add_secondaries(keys_[1]);
  pk_req.add_secondaries(keys_[2]);
  auto* pm = pk_req.add_mutations();
  pm->set_op(pb::store::Op::Put);
  pm->set_key(keys_[0]);
  pm->set_value(std::string(512, keys_[0].back()));
  auto pk_resp = Call(&StoreServiceImpl::TxnPrewrite, pk_req);
  ASSERT_EQ(pk_resp.error().errcode(), pb::error::OK) << pk_resp.ShortDebugString();
  EXPECT_GE(pk_resp.min_commit_ts(), kStartTs + 10);

  // Batch 2: secondaries with use_async_commit=true and empty secondaries list (standard Percolator async commit).
  const int64_t high_min_ts = kCommitTs + 500;
  pb::store::TxnPrewriteRequest sec_req;
  sec_req.set_primary_lock(keys_[0]);
  sec_req.set_start_ts(kStartTs);
  sec_req.set_lock_ttl(kLockTtlMs);
  sec_req.set_txn_size(3);
  sec_req.set_use_async_commit(true);
  sec_req.set_min_commit_ts(high_min_ts);
  for (int i = 1; i <= 2; ++i) {
    auto* sm = sec_req.add_mutations();
    sm->set_op(pb::store::Op::Put);
    sm->set_key(keys_[i]);
    sm->set_value(std::string(512, keys_[i].back()));
  }
  auto sec_resp = Call(&StoreServiceImpl::TxnPrewrite, sec_req);
  ASSERT_EQ(sec_resp.error().errcode(), pb::error::OK) << sec_resp.ShortDebugString();
  EXPECT_GE(sec_resp.min_commit_ts(), high_min_ts);

  // Committing primary below secondary's min_commit_ts must report commit_ts_expired.
  pb::store::TxnCommitRequest low_commit;
  low_commit.set_start_ts(kStartTs);
  low_commit.set_commit_ts(high_min_ts - 10);
  low_commit.add_keys(keys_[0]);
  auto low_resp = Call(&StoreServiceImpl::TxnCommit, low_commit);
  ASSERT_EQ(low_resp.error().errcode(), pb::error::OK);
  EXPECT_TRUE(low_resp.txn_result().has_commit_ts_expired());

  // Save secondary lock to simulate a stale orphan lock after commit.
  std::string sec1_lock_raw;
  const std::string sec1_lock_key = mvcc::Codec::EncodeKey(keys_[1], Constant::kLockVer);
  ASSERT_TRUE(raw_engine_->Reader()->KvGet(Constant::kTxnLockCF, sec1_lock_key, sec1_lock_raw).ok());
  pb::store::LockInfo sec1_lock_info;
  ASSERT_TRUE(sec1_lock_info.ParseFromString(sec1_lock_raw));
  EXPECT_TRUE(sec1_lock_info.use_async_commit());

  const int64_t final_commit_ts = sec_resp.min_commit_ts();
  pb::store::TxnCommitRequest ok_commit;
  ok_commit.set_start_ts(kStartTs);
  ok_commit.set_commit_ts(final_commit_ts);
  for (int i = 0; i <= 2; ++i) {
    ok_commit.add_keys(keys_[i]);
  }
  auto ok_resp = Call(&StoreServiceImpl::TxnCommit, ok_commit);
  ASSERT_EQ(ok_resp.error().errcode(), pb::error::OK) << ok_resp.ShortDebugString();
  ASSERT_EQ(ok_resp.txn_result().ByteSizeLong(), 0);

  // Reinsert stale orphan lock on keys_[1] and call TxnCheckSecondaryLocks: must return final_commit_ts & clean lock!
  pb::common::KeyValue stale_kv;
  stale_kv.set_key(sec1_lock_key);
  stale_kv.set_value(sec1_lock_raw);
  ASSERT_TRUE(raw_engine_->Writer()->KvPut(Constant::kTxnLockCF, stale_kv).ok());

  pb::store::TxnCheckSecondaryLocksRequest chk_sec;
  chk_sec.set_start_ts(kStartTs);
  chk_sec.add_keys(keys_[1]);
  chk_sec.add_keys(keys_[2]);
  auto chk_resp = Call(&StoreServiceImpl::TxnCheckSecondaryLocks, chk_sec);
  ASSERT_EQ(chk_resp.error().errcode(), pb::error::OK) << chk_resp.ShortDebugString();
  EXPECT_EQ(chk_resp.locks_size(), 0);
  EXPECT_EQ(chk_resp.commit_ts(), final_commit_ts);
  EXPECT_EQ(Dump().lock_keys_size(), 0);
  EXPECT_EQ(Dump().data_keys_size(), 3);
}

TEST_F(TxnOrphanLockBugTest, DelayedSplitBatchPrewriteBlockedAfterPrimaryRollbackOrCommit) {
  // 1. Primary expires and rolls back; delayed secondary Prewrite batch must NOT create orphan locks.
  ResizeKeys(2);
  {
    pb::store::TxnPrewriteRequest pk_only;
    pk_only.set_primary_lock(keys_[0]);
    pk_only.set_start_ts(kStartTs);
    pk_only.set_lock_ttl(kLockTtlMs);
    pk_only.set_txn_size(2);
    auto* m = pk_only.add_mutations();
    m->set_op(pb::store::Op::Put);
    m->set_key(keys_[0]);
    m->set_value(std::string(512, keys_[0].back()));
    ASSERT_EQ(Call(&StoreServiceImpl::TxnPrewrite, pk_only).error().errcode(), pb::error::OK);
  }
  ASSERT_EQ(CheckExpiredPrimary().action(), pb::store::Action::TTLExpireRollback);

  pb::store::TxnPrewriteRequest delayed_sec;
  delayed_sec.set_primary_lock(keys_[0]);
  delayed_sec.set_start_ts(kStartTs);
  delayed_sec.set_lock_ttl(kLockTtlMs);
  delayed_sec.set_txn_size(2);
  auto* sm = delayed_sec.add_mutations();
  sm->set_op(pb::store::Op::Put);
  sm->set_key(keys_[1]);
  sm->set_value(std::string(512, keys_[1].back()));
  auto delayed_resp = Call(&StoreServiceImpl::TxnPrewrite, delayed_sec);
  ASSERT_EQ(delayed_resp.error().errcode(), pb::error::OK);
  ASSERT_EQ(delayed_resp.txn_result_size(), 1);
  EXPECT_EQ(delayed_resp.txn_result(0).write_conflict().reason(),
            pb::store::WriteConflict_Reason::WriteConflict_Reason_SelfRolledBack);
  EXPECT_EQ(Dump().lock_keys_size(), 0);
  EXPECT_EQ(Dump().data_keys_size(), 0);

  // 2. Committed optimistic (and pessimistic-check replay) Prewrite must be idempotent and never re-add locks,
  //    while a post-commit Prewrite for an unprewritten secondary key is rejected.
  CleanRegionCFs();
  keys_ = {prefix_ + "1", prefix_ + "2", prefix_ + "3"};
  const std::vector<std::string> committed_subset{keys_[0], keys_[1]};
  keys_ = committed_subset;
  ASSERT_NO_FATAL_FAILURE(Prewrite());
  pb::store::TxnCommitRequest creq;
  creq.set_start_ts(kStartTs);
  creq.set_commit_ts(kCommitTs);
  creq.add_keys(committed_subset[0]);
  creq.add_keys(committed_subset[1]);
  ASSERT_EQ(Call(&StoreServiceImpl::TxnCommit, creq).error().errcode(), pb::error::OK);

  // Replay with pessimistic_checks=[1, 1] (Path A1 in reproduce_path_agy_20261225.md) must NOT write locks back!
  pb::store::TxnPrewriteRequest replay_req;
  replay_req.set_primary_lock(committed_subset[0]);
  replay_req.set_start_ts(kStartTs);
  replay_req.set_lock_ttl(kLockTtlMs);
  replay_req.set_txn_size(2);
  for (const auto& k : committed_subset) {
    auto* m = replay_req.add_mutations();
    m->set_op(pb::store::Op::Put);
    m->set_key(k);
    m->set_value(std::string(512, k.back()));
    replay_req.add_pessimistic_checks(static_cast<pb::store::TxnPrewriteRequest_PessimisticCheck>(1));
  }
  auto replay_resp = Call(&StoreServiceImpl::TxnPrewrite, replay_req);
  ASSERT_EQ(replay_resp.error().errcode(), pb::error::OK);
  EXPECT_EQ(replay_resp.txn_result_size(), 0);
  EXPECT_EQ(Dump().lock_keys_size(), 0);

  // Adding a brand-new unprewritten secondary after primary committed must be rejected.
  pb::store::TxnPrewriteRequest extra_sec;
  extra_sec.set_primary_lock(committed_subset[0]);
  extra_sec.set_start_ts(kStartTs);
  extra_sec.set_lock_ttl(kLockTtlMs);
  extra_sec.set_txn_size(3);
  auto* em = extra_sec.add_mutations();
  em->set_op(pb::store::Op::Put);
  em->set_key(prefix_ + "3");
  em->set_value(std::string(512, '3'));
  EXPECT_EQ(Call(&StoreServiceImpl::TxnPrewrite, extra_sec).error().errcode(), pb::error::EILLEGAL_PARAMTETERS);
  EXPECT_EQ(Dump().lock_keys_size(), 0);
}

TEST_F(TxnOrphanLockBugTest, CommitWithOrphanLockCleansLockOnlyAndRejectsConflictingDuplicateCommitTs) {
  ResizeKeys(1);
  ASSERT_NO_FATAL_FAILURE(CommitWithStaleLocks(keys_));

  // Conflicting commit_ts must NOT write a second write_cf Put pointing to the same data_cf(key, kStartTs).
  pb::store::TxnCommitRequest bad_commit;
  bad_commit.set_start_ts(kStartTs);
  bad_commit.set_commit_ts(kCommitTs + 100);
  bad_commit.add_keys(keys_[0]);
  EXPECT_EQ(Call(&StoreServiceImpl::TxnCommit, bad_commit).error().errcode(), pb::error::EILLEGAL_PARAMTETERS);
  EXPECT_EQ(Dump().write_keys_size(), 1);
  EXPECT_EQ(Dump().lock_keys_size(), 1);

  // Matching commit_ts retry cleans the orphan lock without duplicating write_cf.
  pb::store::TxnCommitRequest same_commit;
  same_commit.set_start_ts(kStartTs);
  same_commit.set_commit_ts(kCommitTs);
  same_commit.add_keys(keys_[0]);
  auto ok_resp = Call(&StoreServiceImpl::TxnCommit, same_commit);
  ASSERT_EQ(ok_resp.error().errcode(), pb::error::OK);
  CheckCommittedRows();
}

TEST_F(TxnOrphanLockBugTest, PartialGcSupersededAndUnupdatedOrphanLocksCleanUpWithoutWedgingBatchResolve) {
  ASSERT_NO_FATAL_FAILURE(CommitWithStaleLocks(keys_));
  ASSERT_NO_FATAL_FAILURE(OverwriteAndGc(keys_[0]));
  CheckPagedResolveAndRetry(0, 0);
}

TEST_F(TxnOrphanLockBugTest, ResolveCommittedPrimaryAfterSecondaryGc) {
  ASSERT_NO_FATAL_FAILURE(CommitWithStaleLocks(keys_));
  ASSERT_NO_FATAL_FAILURE(OverwriteAndGc(keys_[2]));
  auto status = CheckExpiredPrimary();
  ASSERT_EQ(status.commit_ts(), kCommitTs);
  CheckPagedResolveAndRetry(status.commit_ts(), 2);
}

void TxnOrphanLockBugTest::CheckDeletedInlineReplay(bool pessimistic) {
  pb::common::KeyValue old_lock;
  ASSERT_NO_FATAL_FAILURE(PrepareInlineSecondary(old_lock, /*commit_secondary=*/true, pessimistic));

  // A later transaction deletes the secondary. GC removes both its Put and the tombstone.
  pb::store::TxnPrewriteRequest del;
  del.set_primary_lock(keys_[1]);
  del.set_start_ts(kNewStartTs);
  del.set_lock_ttl(kLockTtlMs);
  del.set_txn_size(1);
  auto* mutation = del.add_mutations();
  mutation->set_key(keys_[1]);
  mutation->set_op(pb::store::Op::Delete);
  auto prewrite = Call(&StoreServiceImpl::TxnPrewrite, del);
  ASSERT_EQ(prewrite.error().errcode(), pb::error::OK);
  ASSERT_EQ(prewrite.txn_result_size(), 0);
  pb::store::TxnCommitRequest commit;
  commit.add_keys(keys_[1]);
  commit.set_start_ts(kNewStartTs);
  commit.set_commit_ts(kNewCommitTs);
  auto deleted = Call(&StoreServiceImpl::TxnCommit, commit);
  ASSERT_EQ(deleted.error().errcode(), pb::error::OK);
  ASSERT_EQ(deleted.txn_result().ByteSizeLong(), 0);
  ASSERT_NO_FATAL_FAILURE(RunGc());
  ASSERT_EQ(Dump().write_keys_size(), 1);
  ASSERT_EQ(Scan().kvs_size(), 1);

  ASSERT_TRUE(raw_engine_->Writer()->KvPut(Constant::kTxnLockCF, old_lock).ok());
  auto status = CheckExpiredPrimary();
  ASSERT_EQ(status.commit_ts(), kCommitTs);
  EXPECT_EQ(BatchResolve(status.commit_ts()).error().errcode(), pb::error::EINTERNAL);
  pb::store::TxnResolveLockRequest resolve;
  resolve.set_start_ts(kStartTs);
  resolve.set_commit_ts(kCommitTs);
  resolve.add_keys(keys_[1]);
  EXPECT_EQ(Call(&StoreServiceImpl::TxnResolveLock, resolve).error().errcode(), pb::error::EINTERNAL);
  commit.set_start_ts(kStartTs);
  commit.set_commit_ts(kCommitTs);
  EXPECT_EQ(Call(&StoreServiceImpl::TxnCommit, commit).error().errcode(), pb::error::EINTERNAL);

  auto dump = Dump();
  ASSERT_EQ(dump.write_keys_size(), 1);
  EXPECT_EQ(dump.write_keys(0).key(), keys_[0]);
  EXPECT_EQ(dump.data_keys_size(), 1);
  std::string value;
  ASSERT_TRUE(raw_engine_->Reader()->KvGet(Constant::kTxnLockCF, old_lock.key(), value).ok());
  EXPECT_EQ(value, old_lock.value());
}

TEST_F(TxnOrphanLockBugTest, InlineLockCannotRecreateDeletedPutAfterGc) {
  CheckDeletedInlineReplay(/*pessimistic=*/false);
}

TEST_F(TxnOrphanLockBugTest, PessimisticInlineLockCannotRecreateDeletedPutAfterGc) {
  CheckDeletedInlineReplay(/*pessimistic=*/true);
}

TEST_F(TxnOrphanLockBugTest, FirstSmallPutBelowSafePointCommitsAndReleasesPendingValue) {
  ResizeKeys(2);
  for (const bool pessimistic : {false, true}) {
    CleanRegionCFs();
    auto manager = Server::GetInstance().GetStoreMetaManager()->GetGCSafePointManager();
    manager->ClearAll();
    ASSERT_NO_FATAL_FAILURE(Prewrite(/*inline_secondaries=*/true, pessimistic));
    ASSERT_EQ(Dump().data_keys_size(), 2);
    manager->SetGcFlagAndSafePointTs({{region_->Definition().tenant_id(), kReadTs}}, false);
    pb::store::TxnCommitRequest commit;
    commit.set_start_ts(kStartTs);
    commit.set_commit_ts(kCommitTs);
    for (const auto& key : keys_) commit.add_keys(key);
    auto result = Call(&StoreServiceImpl::TxnCommit, commit);
    ASSERT_EQ(result.error().errcode(), pb::error::OK) << result.ShortDebugString();
    ASSERT_EQ(result.txn_result().ByteSizeLong(), 0);
    auto dump = Dump();
    ASSERT_EQ(dump.write_keys_size(), 2);
    EXPECT_EQ(dump.lock_keys_size(), 0);
    EXPECT_EQ(dump.data_keys_size(), 1);
    EXPECT_EQ(dump.write_values(1).write_info().short_value(), std::string(32, keys_[1].back()));
    auto scan = Scan();
    ASSERT_EQ(scan.kvs_size(), 2);
    EXPECT_EQ(scan.kvs(1).value(), std::string(32, keys_[1].back()));
  }
}

TEST_F(TxnOrphanLockBugTest, PendingSmallPutBelowSafePointCanResolveOrRollback) {
  ResizeKeys(2);
  for (const auto commit_ts : {kCommitTs, int64_t{0}}) {
    CleanRegionCFs();
    ASSERT_NO_FATAL_FAILURE(Prewrite(/*inline_secondaries=*/true));
    ASSERT_NO_FATAL_FAILURE(RunGc());
    ASSERT_EQ(BatchResolve(commit_ts).error().errcode(), pb::error::OK);
    auto dump = Dump();
    EXPECT_EQ(dump.lock_keys_size(), 0);
    EXPECT_EQ(dump.data_keys_size(), commit_ts ? 1 : 0);
    ASSERT_EQ(dump.write_keys_size(), 2);
    EXPECT_EQ(dump.write_values(1).write_info().op(), commit_ts ? pb::store::Op::Put : pb::store::Op::Rollback);
    EXPECT_EQ(Scan().kvs_size(), commit_ts ? 2 : 0);
  }
}

TEST_F(TxnOrphanLockBugTest, InlineLockWithVerifiedSuccessorOnlyRemovesLock) {
  pb::common::KeyValue old_lock;
  ASSERT_NO_FATAL_FAILURE(PrepareInlineSecondary(old_lock, /*commit_secondary=*/true));
  ASSERT_NO_FATAL_FAILURE(OverwriteAndGc(keys_[1]));
  ASSERT_TRUE(raw_engine_->Writer()->KvPut(Constant::kTxnLockCF, old_lock).ok());
  CheckPagedResolveAndRetry(kCommitTs, 1);
}

TEST_F(TxnOrphanLockBugTest, InlineSecondaryAboveSafePointStillCommits) {
  pb::common::KeyValue old_lock;
  ASSERT_NO_FATAL_FAILURE(PrepareInlineSecondary(old_lock, /*commit_secondary=*/false));
  auto manager = Server::GetInstance().GetStoreMetaManager()->GetGCSafePointManager();
  manager->SetGcFlagAndSafePointTs({{region_->Definition().tenant_id(), kCommitTs - 1}}, false);
  ASSERT_EQ(BatchResolve(kCommitTs).error().errcode(), pb::error::OK);
  ASSERT_NO_FATAL_FAILURE(RunGc());
  // An intact exact write remains sufficient for idempotent cleanup below the safe point.
  ASSERT_TRUE(raw_engine_->Writer()->KvPut(Constant::kTxnLockCF, old_lock).ok());
  ASSERT_EQ(BatchResolve(kCommitTs).error().errcode(), pb::error::OK);
  EXPECT_EQ(Dump().lock_keys_size(), 0);
  auto scan = Scan();
  ASSERT_EQ(scan.error().errcode(), pb::error::OK);
  ASSERT_EQ(scan.kvs_size(), 2);
  EXPECT_EQ(scan.kvs(1).value(), std::string(32, keys_[1].back()));
}

TEST_F(TxnOrphanLockBugTest, ResolveCommittedSecondariesAfterPrimaryGc) {
  ASSERT_NO_FATAL_FAILURE(CommitWithStaleLocks(keys_));
  auto status = CheckExpiredPrimary();
  ASSERT_EQ(status.commit_ts(), kCommitTs);
  ASSERT_NO_FATAL_FAILURE(OverwriteAndGc(keys_[0]));
  CheckPagedResolveAndRetry(status.commit_ts(), 0);
}

TEST_F(TxnOrphanLockBugTest, PrimaryGcDoesNotAuthorizePendingSecondary) {
  ASSERT_NO_FATAL_FAILURE(CommitWithStaleLocks({keys_[0]}));
  ASSERT_EQ(CheckExpiredPrimary().commit_ts(), kCommitTs);
  ASSERT_NO_FATAL_FAILURE(OverwriteAndGc(keys_[0]));
  EXPECT_NE(BatchResolve(kCommitTs).error().errcode(), pb::error::OK);
  auto dump = Dump();
  EXPECT_EQ(dump.lock_keys_size(), 3);
  EXPECT_EQ(dump.data_keys_size(), 4);
  EXPECT_EQ(dump.write_keys_size(), 1);
}

TEST_F(TxnOrphanLockBugTest, ResolvePreservesSecondaryWithUnexplainedData) {
  ASSERT_NO_FATAL_FAILURE(CommitWithStaleLocks(keys_));
  ASSERT_NO_FATAL_FAILURE(OverwriteAndGc(keys_[2]));
  ASSERT_EQ(CheckExpiredPrimary().commit_ts(), kCommitTs);
  // A missing write with a surviving prewrite value is not evidence of completed GC.
  pb::common::KeyValue data;
  data.set_key(mvcc::Codec::EncodeKey(keys_[2], kStartTs));
  data.set_value(std::string(512, keys_[2].back()));
  ASSERT_TRUE(raw_engine_->Writer()->KvPut(Constant::kTxnDataCF, data).ok());
  EXPECT_NE(BatchResolve(kCommitTs).error().errcode(), pb::error::OK);
  auto dump = Dump();
  EXPECT_EQ(dump.lock_keys_size(), 3);
  EXPECT_EQ(dump.data_keys_size(), 5);
  EXPECT_EQ(dump.write_keys_size(), 4);
}

TEST_F(TxnOrphanLockBugTest, ResolvePreservesLocksUntilSuccessorIsBelowSafePoint) {
  ASSERT_NO_FATAL_FAILURE(CommitWithStaleLocks(keys_));
  ASSERT_NO_FATAL_FAILURE(OverwriteAndGc(keys_[2]));
  ASSERT_EQ(CheckExpiredPrimary().commit_ts(), kCommitTs);
  // A new leader may not have observed the safe point used to reclaim the old version yet.
  auto manager = Server::GetInstance().GetStoreMetaManager()->GetGCSafePointManager();
  const auto tenant = region_->Definition().tenant_id();
  manager->SetGcFlagAndSafePointTs({{tenant, kNewCommitTs - 1}}, false);
  EXPECT_NE(BatchResolve(kCommitTs).error().errcode(), pb::error::OK);
  EXPECT_EQ(Dump().lock_keys_size(), 3);
  manager->SetGcFlagAndSafePointTs({{tenant, kNewCommitTs}}, false);
  CheckPagedResolveAndRetry(kCommitTs, 2);
}

TEST_F(TxnOrphanLockBugTest, ReclaimedPrimaryCannotAuthorizeRollbackOfPendingSecondaries) {
  ASSERT_NO_FATAL_FAILURE(CommitWithStaleLocks({keys_[0]}));
  ASSERT_EQ(CheckExpiredPrimary().commit_ts(), kCommitTs);
  ASSERT_NO_FATAL_FAILURE(OverwriteAndGc(keys_[0]));
  const auto before = Dump();
  ASSERT_EQ(before.lock_keys_size(), 3);
  ASSERT_EQ(before.write_keys_size(), 1);
  EXPECT_EQ(CheckExpiredPrimary().error().errcode(), pb::error::EILLEGAL_PARAMTETERS);
  pb::store::TxnBatchRollbackRequest rollback;
  rollback.set_start_ts(kStartTs);
  rollback.add_keys(keys_[1]);
  EXPECT_EQ(Call(&StoreServiceImpl::TxnBatchRollback, rollback).error().errcode(), pb::error::EILLEGAL_PARAMTETERS);
  EXPECT_EQ(BatchResolve(0).error().errcode(), pb::error::EILLEGAL_PARAMTETERS);
  const auto limit = FLAGS_stream_message_max_limit_size;
  FLAGS_stream_message_max_limit_size = 2;
  auto paged = BatchResolve(0);
  FLAGS_stream_message_max_limit_size = limit;
  EXPECT_EQ(paged.error().errcode(), pb::error::EILLEGAL_PARAMTETERS);
  auto after = Dump();
  EXPECT_EQ(after.data_keys_size(), before.data_keys_size());
  EXPECT_EQ(after.lock_keys_size(), before.lock_keys_size());
  EXPECT_EQ(after.write_keys_size(), before.write_keys_size());
}

TEST_F(TxnOrphanLockBugTest, FailedPrimaryOverwrittenBeforeGcDoesNotBlockSecondaryRollback) {
  auto request = MakeAsyncPrewrite(keys_);
  request.set_use_async_commit(false);
  request.clear_secondaries();
  request.mutable_mutations()->DeleteSubrange(0, 1);
  auto result = Call(&StoreServiceImpl::TxnPrewrite, request);
  ASSERT_EQ(result.error().errcode(), pb::error::OK);
  ASSERT_EQ(result.txn_result_size(), 0);
  pb::store::WriteInfo newer;
  newer.set_start_ts(kNewStartTs);
  newer.set_op(pb::store::Op::Put);
  newer.set_short_value("newer");
  pb::common::KeyValue kv;
  kv.set_key(mvcc::Codec::EncodeKey(keys_[0], kNewCommitTs));
  kv.set_value(newer.SerializeAsString());
  ASSERT_TRUE(raw_engine_->Writer()->KvPut(Constant::kTxnWriteCF, kv).ok());
  auto manager = Server::GetInstance().GetStoreMetaManager()->GetGCSafePointManager();
  manager->SetGcFlagAndSafePointTs({{region_->Definition().tenant_id(), kStartTs}}, false);
  ASSERT_EQ(BatchResolve(0).error().errcode(), pb::error::OK);
  auto dump = Dump();
  EXPECT_EQ(dump.lock_keys_size(), 0);
  EXPECT_EQ(dump.data_keys_size(), 0);
  ASSERT_EQ(dump.write_keys_size(), 4);
  EXPECT_EQ(dump.write_values(0).write_info().short_value(), "newer");
  for (int i = 1; i < 4; ++i) EXPECT_EQ(dump.write_values(i).write_info().op(), pb::store::Op::Rollback);
}

TEST_F(TxnOrphanLockBugTest, ExactRollbackOverridesLiveAndAsyncPrimaryLocks) {
  ResizeKeys(1);
  ASSERT_NO_FATAL_FAILURE(Prewrite());
  pb::common::KeyValue kv;
  kv.set_key(mvcc::Codec::EncodeKey(keys_[0], Constant::kLockVer));
  ASSERT_TRUE(raw_engine_->Reader()->KvGet(Constant::kTxnLockCF, kv.key(), *kv.mutable_value()).ok());
  pb::store::LockInfo lock;
  ASSERT_TRUE(lock.ParseFromString(kv.value()));
  ASSERT_EQ(CheckExpiredPrimary().action(), pb::store::Action::TTLExpireRollback);
  for (bool async : {false, true}) {
    lock.set_use_async_commit(async);
    lock.set_lock_ttl((kReadTs >> 18) + 1000);
    kv.set_value(lock.SerializeAsString());
    ASSERT_TRUE(raw_engine_->Writer()->KvPut(Constant::kTxnLockCF, kv).ok());
    auto status = CheckExpiredPrimary();
    EXPECT_EQ(status.error().errcode(), pb::error::OK);
    EXPECT_EQ(status.action(), pb::store::Action::LockNotExistRollback);
    EXPECT_EQ(status.commit_ts(), 0);
    EXPECT_EQ(status.lock_ttl(), 0);
    EXPECT_FALSE(status.txn_result().has_locked());
    auto dump = Dump();
    EXPECT_EQ(dump.lock_keys_size(), 0);
    EXPECT_EQ(dump.data_keys_size(), 0);
    ASSERT_EQ(dump.write_keys_size(), 1);
    EXPECT_EQ(dump.write_values(0).write_info().op(), pb::store::Op::Rollback);
  }
}

TEST_F(TxnOrphanLockBugTest, MixedCommitAndOrphanCleanupUseOneWrite) {
  for (bool resolve : {false, true}) {
    CleanRegionCFs();
    ASSERT_NO_FATAL_FAILURE(CommitWithStaleLocks({keys_.front()}));
    const auto before = mono_engine_->writes.load();
    if (resolve) {
      pb::store::TxnResolveLockRequest request;
      request.set_start_ts(kStartTs);
      request.set_commit_ts(kCommitTs);
      for (const auto& key : keys_) request.add_keys(key);
      ASSERT_EQ(Call(&StoreServiceImpl::TxnResolveLock, request).error().errcode(), pb::error::OK);
    } else {
      pb::store::TxnCommitRequest request;
      request.set_start_ts(kStartTs);
      request.set_commit_ts(kCommitTs);
      for (const auto& key : keys_) request.add_keys(key);
      ASSERT_EQ(Call(&StoreServiceImpl::TxnCommit, request).error().errcode(), pb::error::OK);
    }
    EXPECT_EQ(mono_engine_->writes.load(), before + 1);
    ASSERT_NO_FATAL_FAILURE(CheckCommittedRows());
  }
}

TEST_F(TxnOrphanLockBugTest, ExactPageEndsAtRegionBound) {
  ResizeKeys(2);
  auto range = region_->Range(false);
  range.set_end_key(keys_.back() + '\0');
  region_->SetEpochVersionAndRange(region_->Epoch().version() + 1, range);
  ASSERT_NO_FATAL_FAILURE(Prewrite());
  const auto limit = FLAGS_stream_message_max_limit_size;
  FLAGS_stream_message_max_limit_size = 2;
  auto resolved = BatchResolve(kCommitTs);
  FLAGS_stream_message_max_limit_size = limit;
  ASSERT_EQ(resolved.error().errcode(), pb::error::OK) << resolved.ShortDebugString();
  CheckCommittedRows();
}

TEST_F(TxnOrphanLockBugTest, LatchExpansionExhaustionRequiresRetry) {
  // Each snapshot sees a different in-region primary, including every post-acquisition recheck.
  int generation = 0;
  raw_engine_->before_snapshot = [&] {
    pb::store::LockInfo lock;
    lock.set_key(keys_[1]);
    lock.set_primary_lock(prefix_ + "p" + std::to_string(++generation));
    lock.set_lock_ts(kStartTs);
    lock.set_lock_type(pb::store::Op::Put);
    pb::common::KeyValue kv;
    kv.set_key(mvcc::Codec::EncodeKey(keys_[1], Constant::kLockVer));
    kv.set_value(lock.SerializeAsString());
    EXPECT_TRUE(raw_engine_->Writer()->KvPut(Constant::kTxnLockCF, kv).ok());
  };
  std::unique_ptr<LatchContext> ctx;
  // An unrelated lock must not pull a different primary into this request on every attempt.
  auto status = ServiceHelper::AcquireLatchesWithInRegionPrimaries(region_, region_->Epoch(), {keys_[1]}, "", true,
                                                                   kNewStartTs, ctx);
  EXPECT_TRUE(status.ok());
  if (ctx) {
    EXPECT_EQ(ctx->GetLock()->requiredHashes.size(), 1);
    ServiceHelper::LatchesRelease(*ctx);
    ctx.reset();
  }
  status = ServiceHelper::AcquireLatchesWithInRegionPrimaries(region_, region_->Epoch(), {keys_[1]}, "", true, kStartTs,
                                                              ctx);
  raw_engine_->before_snapshot = nullptr;
  // The Java SDK maps this error to Strategy.RETRY.
  EXPECT_EQ(status.error_code(), pb::error::EREGION_UNAVAILABLE);
  EXPECT_EQ(ctx, nullptr);
  if (ctx) ServiceHelper::LatchesRelease(*ctx);

  // Once the primary is stable, a retry must be able to acquire the same latches.
  status = ServiceHelper::AcquireLatchesWithInRegionPrimaries(region_, region_->Epoch(), {keys_[1]}, "", true, kStartTs,
                                                              ctx);
  ASSERT_TRUE(status.ok());
  ASSERT_NE(ctx, nullptr);
  ServiceHelper::LatchesRelease(*ctx);
}

TEST_F(TxnOrphanLockBugTest, SmallPutConcurrentCommitDuringPagedValidateUsesConsistentSnapshot) {
  ResizeKeys(3);
  pb::store::TxnPrewriteRequest prewrite;
  prewrite.set_primary_lock(region_->Range(false).end_key());  // Out-of-region primary.
  prewrite.set_start_ts(kStartTs);
  prewrite.set_lock_ttl(kLockTtlMs);
  prewrite.set_txn_size(4);
  for (const auto& key : keys_) {
    auto* m = prewrite.add_mutations();
    m->set_op(pb::store::Op::Put);
    m->set_key(key);
    m->set_value(std::string(32, key.back()));  // <= 256B staged in kTxnDataCF and deleted on commit.
  }
  auto pre_resp = Call(&StoreServiceImpl::TxnPrewrite, prewrite);
  ASSERT_EQ(pre_resp.error().errcode(), pb::error::OK) << pre_resp.ShortDebugString();

  std::atomic<int> snapshots{0};
  pb::store::TxnCommitResponse concurrent_commit;
  raw_engine_->after_snapshot = [&] {
    // Snapshot 1: lock scan iterator. Snapshot 2: page-1 validate_only TxnReader.
    if (++snapshots != 2) return;
    pb::store::TxnCommitRequest creq;
    creq.set_start_ts(kStartTs);
    creq.set_commit_ts(kCommitTs);
    creq.add_keys(keys_[0]);
    concurrent_commit = Call(&StoreServiceImpl::TxnCommit, creq);
  };

  const auto old_limit = FLAGS_stream_message_max_limit_size;
  FLAGS_stream_message_max_limit_size = 2;
  auto resolved = BatchResolve(kCommitTs);
  FLAGS_stream_message_max_limit_size = old_limit;
  raw_engine_->after_snapshot = nullptr;

  ASSERT_EQ(concurrent_commit.error().errcode(), pb::error::OK) << concurrent_commit.ShortDebugString();
  ASSERT_EQ(resolved.error().errcode(), pb::error::OK) << resolved.ShortDebugString();
  auto dump = Dump();
  EXPECT_EQ(dump.lock_keys_size(), 0);
  EXPECT_EQ(dump.data_keys_size(), 0);
  ASSERT_EQ(dump.write_keys_size(), 3);
  auto scan = Scan();
  ASSERT_EQ(scan.error().errcode(), pb::error::OK);
  ASSERT_EQ(scan.kvs_size(), 3);
  for (size_t i = 0; i < keys_.size(); ++i) {
    EXPECT_EQ(scan.kvs(i).value(), std::string(32, keys_[i].back()));
  }
}

TEST_F(TxnOrphanLockBugTest, PagedRollbackRejectsPossibleGcOrCommitConflictBeforeWritingFirstPage) {
  ResizeKeys(3);
  pb::store::TxnPrewriteRequest prewrite;
  prewrite.set_primary_lock(region_->Range(false).end_key());
  prewrite.set_start_ts(kStartTs);
  prewrite.set_lock_ttl(kLockTtlMs);
  prewrite.set_txn_size(4);
  for (const auto& key : keys_) {
    auto* m = prewrite.add_mutations();
    m->set_op(pb::store::Op::Put);
    m->set_key(key);
    m->set_value(std::string(512, key.back()));
  }
  ASSERT_EQ(Call(&StoreServiceImpl::TxnPrewrite, prewrite).error().errcode(), pb::error::OK);

  // Page 1 (keys_[0], keys_[1]) has exact Rollback records + newer writes (so Page 1 alone has saw_possible_gc=false).
  // Page 2 (keys_[2]) has no Rollback record + newer write with safe_point > kStartTs (saw_possible_gc=true).
  for (int i = 0; i < 3; ++i) {
    if (i < 2) {
      pb::store::WriteInfo rb;
      rb.set_start_ts(kStartTs);
      rb.set_op(pb::store::Op::Rollback);
      pb::common::KeyValue rb_kv;
      rb_kv.set_key(mvcc::Codec::EncodeKey(keys_[i], kStartTs));
      rb_kv.set_value(rb.SerializeAsString());
      ASSERT_TRUE(raw_engine_->Writer()->KvPut(Constant::kTxnWriteCF, rb_kv).ok());
    }
    pb::store::WriteInfo newer;
    newer.set_start_ts(kNewStartTs);
    newer.set_op(pb::store::Op::Put);
    newer.set_short_value("newer");
    pb::common::KeyValue newer_kv;
    newer_kv.set_key(mvcc::Codec::EncodeKey(keys_[i], kNewCommitTs));
    newer_kv.set_value(newer.SerializeAsString());
    ASSERT_TRUE(raw_engine_->Writer()->KvPut(Constant::kTxnWriteCF, newer_kv).ok());
  }
  auto manager = Server::GetInstance().GetStoreMetaManager()->GetGCSafePointManager();
  manager->SetGcFlagAndSafePointTs({{region_->Definition().tenant_id(), kReadTs}}, false);

  const auto writes_before = mono_engine_->writes.load();
  const auto old_limit = FLAGS_stream_message_max_limit_size;
  FLAGS_stream_message_max_limit_size = 2;
  auto res = BatchResolve(0);
  FLAGS_stream_message_max_limit_size = old_limit;
  EXPECT_EQ(res.error().errcode(), pb::error::EILLEGAL_PARAMTETERS);
  EXPECT_EQ(mono_engine_->writes.load(), writes_before);
  EXPECT_EQ(Dump().lock_keys_size(), 3);

  // Also verify exact Rollback + newer write on Page 1 conflicts with a surviving Commit record on Page 2.
  pb::store::WriteInfo committed;
  committed.set_start_ts(kStartTs);
  committed.set_op(pb::store::Op::Put);
  pb::common::KeyValue commit_kv;
  commit_kv.set_key(mvcc::Codec::EncodeKey(keys_[2], kCommitTs));
  commit_kv.set_value(committed.SerializeAsString());
  ASSERT_TRUE(raw_engine_->Writer()->KvPut(Constant::kTxnWriteCF, commit_kv).ok());

  FLAGS_stream_message_max_limit_size = 2;
  auto conflict_res = BatchResolve(0);
  FLAGS_stream_message_max_limit_size = old_limit;
  EXPECT_EQ(conflict_res.error().errcode(), pb::error::EILLEGAL_PARAMTETERS);
  EXPECT_EQ(mono_engine_->writes.load(), writes_before);
  EXPECT_EQ(Dump().lock_keys_size(), 3);
}

TEST_F(TxnOrphanLockBugTest, RemotePrimaryPagedResolveKeepsOriginalCandidateSetWhenLocksVanish) {
  ResizeKeys(3);
  // 1. Commit-resolve (commit_ts > 0): Page 2 key rolls back and loses its lock right after validate_only snapshot.
  ASSERT_NO_FATAL_FAILURE(Prewrite(false, false, /*remote_primary=*/true));
  {
    std::atomic<int> snapshots{0};
    const auto writes_before = mono_engine_->writes.load();
    pb::store::TxnBatchRollbackResponse rb_resp;
    raw_engine_->after_snapshot = [&] {
      // Snapshot 1: lock scan. Snapshot 2: page-1 validate_only. Snapshot 3: page-2 validate_only.
      if (++snapshots != 3) return;
      pb::store::TxnBatchRollbackRequest rb;
      rb.set_start_ts(kStartTs);
      rb.add_keys(keys_[2]);
      rb_resp = Call(&StoreServiceImpl::TxnBatchRollback, rb);
    };
    const auto old_limit = FLAGS_stream_message_max_limit_size;
    FLAGS_stream_message_max_limit_size = 2;
    auto res = BatchResolve(kCommitTs);
    FLAGS_stream_message_max_limit_size = old_limit;
    raw_engine_->after_snapshot = nullptr;

    ASSERT_EQ(rb_resp.error().errcode(), pb::error::OK);
    EXPECT_EQ(res.error().errcode(), pb::error::EILLEGAL_PARAMTETERS);
    EXPECT_EQ(mono_engine_->writes.load(), writes_before + 1);  // Only the concurrent rollback.
    auto dump = Dump();
    ASSERT_EQ(dump.write_keys_size(), 1);
    EXPECT_EQ(dump.write_keys(0).key(), keys_[2]);
    EXPECT_EQ(dump.write_values(0).write_info().op(), pb::store::Op::Rollback);
    ASSERT_EQ(dump.lock_keys_size(), 2);
    ASSERT_EQ(dump.data_keys_size(), 2);
    for (int i = 0; i < 2; ++i) {
      EXPECT_EQ(dump.lock_keys(i).key(), keys_[i]);
      EXPECT_EQ(dump.data_values(i).value(), std::string(512, keys_[i].back()));
    }
    ASSERT_EQ(BatchResolve(0).error().errcode(), pb::error::OK);
    EXPECT_EQ(Dump().lock_keys_size(), 0);
    EXPECT_EQ(Dump().data_keys_size(), 0);
  }

  // 2. Rollback-resolve (commit_ts == 0): Page 1 keys commit and lose their locks right after pre-scan snapshot;
  //    Page 2 pending key must NOT be rolled back.
  CleanRegionCFs();
  ASSERT_NO_FATAL_FAILURE(Prewrite(false, false, /*remote_primary=*/true));
  {
    std::atomic<int> snapshots{0};
    pb::store::TxnCommitResponse commit_resp;
    raw_engine_->after_snapshot = [&] {
      // Snapshot 1: lock scan. Snapshot 2: pre-scan TxnReader.
      if (++snapshots != 2) return;
      pb::store::TxnCommitRequest creq;
      creq.set_start_ts(kStartTs);
      creq.set_commit_ts(kCommitTs);
      creq.add_keys(keys_[0]);
      creq.add_keys(keys_[1]);
      commit_resp = Call(&StoreServiceImpl::TxnCommit, creq);
    };
    const auto old_limit = FLAGS_stream_message_max_limit_size;
    FLAGS_stream_message_max_limit_size = 2;
    auto res = BatchResolve(0);
    FLAGS_stream_message_max_limit_size = old_limit;
    raw_engine_->after_snapshot = nullptr;

    ASSERT_EQ(commit_resp.error().errcode(), pb::error::OK);
    EXPECT_EQ(res.error().errcode(), pb::error::EILLEGAL_PARAMTETERS);
    // keys_[2] on Page 2 must still have its lock and prewrite data intact (not rolled back!).
    auto dump = Dump();
    EXPECT_EQ(dump.lock_keys_size(), 1);
    EXPECT_EQ(dump.data_keys_size(), 3);
    ASSERT_EQ(dump.write_keys_size(), 2);
  }
}

TEST_F(TxnOrphanLockBugTest, RemotePrimaryLastPageCommitStopsRollbackBeforeFirstWrite) {
  ResizeKeys(3);
  ASSERT_NO_FATAL_FAILURE(Prewrite(false, false, /*remote_primary=*/true));
  const auto writes_before = mono_engine_->writes.load();
  std::atomic<int> snapshots{0};
  pb::store::TxnCommitResponse committed;
  raw_engine_->after_snapshot = [&] {
    if (++snapshots != 2) return;  // The rollback pre-scan has already taken its snapshot.
    pb::store::TxnCommitRequest request;
    request.set_start_ts(kStartTs);
    request.set_commit_ts(kCommitTs);
    request.add_keys(keys_.back());
    committed = Call(&StoreServiceImpl::TxnCommit, request);
  };
  const auto old_limit = FLAGS_stream_message_max_limit_size;
  FLAGS_stream_message_max_limit_size = 2;
  auto result = BatchResolve(0);
  FLAGS_stream_message_max_limit_size = old_limit;
  raw_engine_->after_snapshot = nullptr;
  ASSERT_EQ(committed.error().errcode(), pb::error::OK);
  ASSERT_EQ(committed.txn_result().ByteSizeLong(), 0);
  EXPECT_EQ(result.error().errcode(), pb::error::EILLEGAL_PARAMTETERS);
  EXPECT_EQ(mono_engine_->writes.load(), writes_before + 1);
  auto dump = Dump();
  ASSERT_EQ(dump.write_keys_size(), 1);
  EXPECT_EQ(dump.write_keys(0).key(), keys_.back());
  EXPECT_EQ(dump.write_keys(0).commit_ts(), kCommitTs);
  ASSERT_EQ(dump.lock_keys_size(), 2);
  ASSERT_EQ(dump.data_keys_size(), 3);
  for (int i = 0; i < 2; ++i) {
    EXPECT_EQ(dump.lock_keys(i).key(), keys_[i]);
    EXPECT_EQ(dump.data_values(i).value(), std::string(512, keys_[i].back()));
  }
  CheckPagedResolveAndRetry(kCommitTs);
}

TEST_F(TxnOrphanLockBugTest, RemotePrimaryRejectsConflictingWritersDuringPageApply) {
  ResizeKeys(3);
  for (int64_t decision : {kCommitTs, int64_t{0}}) {
    CleanRegionCFs();
    ASSERT_NO_FATAL_FAILURE(Prewrite(false, false, /*remote_primary=*/true));
    std::atomic<int> attempts{0};
    mono_engine_->before_write = [&] {
      if (++attempts != 1) return;
      // The resolver holds page 1 latches. Page 2 must still be protected.
      if (decision == 0) {
        pb::store::TxnCommitRequest commit;
        commit.set_start_ts(kStartTs);
        commit.set_commit_ts(kCommitTs);
        commit.add_keys(keys_.back());
        EXPECT_EQ(Call(&StoreServiceImpl::TxnCommit, commit).error().errcode(), pb::error::EREGION_UNAVAILABLE);
      } else {
        pb::store::TxnBatchRollbackRequest rollback;
        rollback.set_start_ts(kStartTs);
        rollback.add_keys(keys_.back());
        EXPECT_EQ(Call(&StoreServiceImpl::TxnBatchRollback, rollback).error().errcode(),
                  pb::error::EREGION_UNAVAILABLE);
      }
      pb::store::TxnResolveLockRequest resolve;
      resolve.set_start_ts(kStartTs);
      resolve.set_commit_ts(decision == 0 ? kCommitTs : 0);
      resolve.add_keys(keys_.back());
      EXPECT_EQ(Call(&StoreServiceImpl::TxnResolveLock, resolve).error().errcode(), pb::error::EREGION_UNAVAILABLE);
      EXPECT_EQ(BatchResolve(resolve.commit_ts()).error().errcode(), pb::error::EREGION_UNAVAILABLE);
    };
    const auto old_limit = FLAGS_stream_message_max_limit_size;
    FLAGS_stream_message_max_limit_size = 2;
    auto result = BatchResolve(decision);
    FLAGS_stream_message_max_limit_size = old_limit;
    mono_engine_->before_write = nullptr;
    ASSERT_EQ(result.error().errcode(), pb::error::OK);
    EXPECT_EQ(attempts.load(), 2);
    auto dump = Dump();
    ASSERT_EQ(dump.write_keys_size(), 3);
    EXPECT_EQ(dump.lock_keys_size(), 0);
    EXPECT_EQ(dump.data_keys_size(), decision == 0 ? 0 : 3);
    for (const auto& write : dump.write_values()) {
      EXPECT_EQ(write.write_info().op(), decision == 0 ? pb::store::Op::Rollback : pb::store::Op::Put);
    }
    ASSERT_EQ(BatchResolve(decision).error().errcode(), pb::error::OK);
  }
}

TEST_F(TxnOrphanLockBugTest, RemotePrimaryPagedResolveRetriesDuringOptimisticPrewrite) {
  for (int64_t decision : {int64_t{0}, kCommitTs}) {
    CleanRegionCFs();
    pb::store::TxnPrewriteRequest request;
    request.set_primary_lock(region_->Range(false).end_key());
    request.set_start_ts(kStartTs);
    request.set_lock_ttl(kLockTtlMs);
    request.set_txn_size(keys_.size() + 1);
    auto late = request;
    for (const auto& key : keys_) {
      auto* mutation = (key == keys_.back() ? late : request).add_mutations();
      mutation->set_op(pb::store::Op::Put);
      mutation->set_key(key);
      mutation->set_value(std::string(512, key.back()));
    }
    // Optimistic clients can omit the checks or explicitly skip them.
    if (decision != 0) late.add_pessimistic_checks(pb::store::TxnPrewriteRequest::SKIP_PESSIMISTIC_CHECK);
    auto first = Call(&StoreServiceImpl::TxnPrewrite, request);
    ASSERT_EQ(first.error().errcode(), pb::error::OK);
    ASSERT_EQ(first.txn_result_size(), 0);

    const auto writes_before = mono_engine_->writes.load();
    pb::store::TxnResolveLockResponse blocked;
    mono_engine_->before_write = [&] {
      // Three locks are visible across two pages, the fourth is still being written.
      if (mono_engine_->writes.load() == writes_before + 1) blocked = BatchResolve(decision);
    };
    const auto old_limit = FLAGS_stream_message_max_limit_size;
    FLAGS_stream_message_max_limit_size = 2;
    auto prewrite = Call(&StoreServiceImpl::TxnPrewrite, late);
    mono_engine_->before_write = nullptr;
    FLAGS_stream_message_max_limit_size = old_limit;
    ASSERT_EQ(prewrite.error().errcode(), pb::error::OK);
    ASSERT_EQ(prewrite.txn_result_size(), 0);
    EXPECT_EQ(blocked.error().errcode(), pb::error::EREGION_UNAVAILABLE);
    EXPECT_EQ(mono_engine_->writes.load(), writes_before + 1);
    auto dump = Dump();
    EXPECT_EQ(dump.write_keys_size(), 0);
    EXPECT_EQ(dump.data_keys_size(), 4);
    EXPECT_EQ(dump.lock_keys_size(), 4);

    FLAGS_stream_message_max_limit_size = 2;
    auto retry = BatchResolve(decision);
    FLAGS_stream_message_max_limit_size = old_limit;
    ASSERT_EQ(retry.error().errcode(), pb::error::OK);
    ASSERT_EQ(retry.txn_result().ByteSizeLong(), 0);
    if (decision == 0) {
      dump = Dump();
      EXPECT_EQ(dump.lock_keys_size(), 0);
      EXPECT_EQ(dump.data_keys_size(), 0);
      ASSERT_EQ(dump.write_keys_size(), 4);
      for (const auto& write : dump.write_values()) EXPECT_EQ(write.write_info().op(), pb::store::Op::Rollback);
    } else {
      CheckCommittedRows();
    }
  }
}

TEST_F(TxnOrphanLockBugTest, RemotePrimaryPrewriteWithCommitModeStillBlocksBlindRetry) {
  ResizeKeys(3);
  ASSERT_NO_FATAL_FAILURE(Prewrite(false, false, /*remote_primary=*/true));
  const auto writes_before = mono_engine_->writes.load();
  for (bool one_pc : {true, false}) {
    auto replay = MakeAsyncPrewrite({keys_.back()});
    replay.set_primary_lock(region_->Range(false).end_key());
    replay.set_txn_size(keys_.size() + 1);
    replay.set_try_one_pc(one_pc);
    replay.set_use_async_commit(!one_pc);
    // Observe the request before a repeated prewrite can fall back to 2PC.
    std::atomic<int> snapshots{0};
    pb::store::TxnResolveLockResponse blocked;
    raw_engine_->after_snapshot = [&] {
      if (++snapshots == 1) blocked = BatchResolve(0);
    };
    const auto old_limit = FLAGS_stream_message_max_limit_size;
    FLAGS_stream_message_max_limit_size = 2;
    auto result = Call(&StoreServiceImpl::TxnPrewrite, replay);
    FLAGS_stream_message_max_limit_size = old_limit;
    raw_engine_->after_snapshot = nullptr;
    ASSERT_EQ(result.error().errcode(), pb::error::OK);
    ASSERT_EQ(result.txn_result_size(), 0);
    EXPECT_EQ(blocked.error().errcode(), pb::error::EILLEGAL_PARAMTETERS);
    EXPECT_EQ(mono_engine_->writes.load(), writes_before);
  }
}

TEST_F(TxnOrphanLockBugTest, RemotePrimaryUncertainSecondaryCheckStillBlocksBlindRetry) {
  ResizeKeys(3);
  ASSERT_NO_FATAL_FAILURE(Prewrite(false, false, /*remote_primary=*/true));
  pb::store::TxnCheckSecondaryLocksRequest check;
  check.set_start_ts(kStartTs);
  check.add_keys(prefix_ + "4");  // A missing secondary makes the check write a rollback.
  pb::store::TxnResolveLockResponse blocked;
  const auto writes_before = mono_engine_->writes.load();
  mono_engine_->before_write = [&] {
    if (mono_engine_->writes.load() == writes_before + 1) blocked = BatchResolve(kCommitTs);
  };
  const auto old_limit = FLAGS_stream_message_max_limit_size;
  FLAGS_stream_message_max_limit_size = 2;
  auto result = Call(&StoreServiceImpl::TxnCheckSecondaryLocks, check);
  mono_engine_->before_write = nullptr;
  FLAGS_stream_message_max_limit_size = old_limit;
  ASSERT_EQ(result.error().errcode(), pb::error::OK);
  EXPECT_EQ(blocked.error().errcode(), pb::error::EILLEGAL_PARAMTETERS);
  auto dump = Dump();
  EXPECT_EQ(dump.lock_keys_size(), 3);
  EXPECT_EQ(dump.data_keys_size(), 3);
  ASSERT_EQ(dump.write_keys_size(), 1);
  EXPECT_EQ(dump.write_values(0).write_info().op(), pb::store::Op::Rollback);
}

TEST_F(TxnOrphanLockBugTest, RemotePrimaryRetriesOnlyMatchingDecisionWhileCommitIsApplying) {
  ResizeKeys(3);
  ASSERT_NO_FATAL_FAILURE(Prewrite(false, false, /*remote_primary=*/true));
  const auto writes_before = mono_engine_->writes.load();
  pb::store::TxnResolveLockResponse rollback;
  pb::store::TxnResolveLockResponse same_commit;
  mono_engine_->before_write = [&] {
    const auto old_limit = FLAGS_stream_message_max_limit_size;
    FLAGS_stream_message_max_limit_size = 2;
    rollback = BatchResolve(0);
    same_commit = BatchResolve(kCommitTs);
    FLAGS_stream_message_max_limit_size = old_limit;
  };
  pb::store::TxnCommitRequest commit;
  commit.set_start_ts(kStartTs);
  commit.set_commit_ts(kCommitTs);
  commit.add_keys(keys_.back());
  auto committed = Call(&StoreServiceImpl::TxnCommit, commit);
  mono_engine_->before_write = nullptr;
  ASSERT_EQ(committed.error().errcode(), pb::error::OK);
  ASSERT_EQ(committed.txn_result().ByteSizeLong(), 0);
  // Retrying the conflicting rollback would no longer see the last key's lock.
  EXPECT_EQ(rollback.error().errcode(), pb::error::EILLEGAL_PARAMTETERS);
  EXPECT_EQ(same_commit.error().errcode(), pb::error::EREGION_UNAVAILABLE);
  EXPECT_EQ(mono_engine_->writes.load(), writes_before + 1);
  CheckPagedResolveAndRetry(kCommitTs);
}

TEST_F(TxnOrphanLockBugTest, SupersededPagePropagatesItsPersistedRollback) {
  ResizeKeys(3);
  ASSERT_NO_FATAL_FAILURE(Prewrite(false, false, /*remote_primary=*/true));
  auto manager = Server::GetInstance().GetStoreMetaManager()->GetGCSafePointManager();
  manager->SetGcFlagAndSafePointTs({{region_->Definition().tenant_id(), kStartTs}}, false);
  for (int i = 0; i < 2; ++i) {
    pb::store::WriteInfo newer;
    newer.set_start_ts(kNewStartTs);
    newer.set_op(pb::store::Op::Put);
    newer.set_short_value("newer");
    pb::common::KeyValue kv;
    kv.set_key(mvcc::Codec::EncodeKey(keys_[i], kNewCommitTs));
    kv.set_value(newer.SerializeAsString());
    ASSERT_TRUE(raw_engine_->Writer()->KvPut(Constant::kTxnWriteCF, kv).ok());
  }

  // Bypass the RPC guard to isolate the cross-page check. Neither key on page 1
  // had an exact decision, but both acquire a Rollback in the first write.
  std::atomic<int> writes{0};
  mono_engine_->before_write = [&] {
    if (++writes != 1) return;
    pb::store::WriteInfo put;
    put.set_start_ts(kStartTs);
    put.set_op(pb::store::Op::Put);
    pb::common::KeyValue kv;
    kv.set_key(mvcc::Codec::EncodeKey(keys_.back(), kCommitTs));
    kv.set_value(put.SerializeAsString());
    ASSERT_TRUE(raw_engine_->Writer()->KvPut(Constant::kTxnWriteCF, kv).ok());
    ASSERT_TRUE(raw_engine_->Writer()
                    ->KvDelete(Constant::kTxnLockCF, mvcc::Codec::EncodeKey(keys_.back(), Constant::kLockVer))
                    .ok());
  };
  const auto old_limit = FLAGS_stream_message_max_limit_size;
  FLAGS_stream_message_max_limit_size = 2;
  auto result = BatchResolve(0);
  FLAGS_stream_message_max_limit_size = old_limit;
  mono_engine_->before_write = nullptr;
  EXPECT_EQ(result.error().errcode(), pb::error::EILLEGAL_PARAMTETERS);
  EXPECT_EQ(writes.load(), 1);
  auto dump = Dump();
  ASSERT_EQ(dump.write_keys_size(), 5);
  EXPECT_EQ(dump.write_values(1).write_info().op(), pb::store::Op::Rollback);
  EXPECT_EQ(dump.write_values(3).write_info().op(), pb::store::Op::Rollback);
  EXPECT_EQ(dump.write_values(4).write_info().op(), pb::store::Op::Put);
  ASSERT_EQ(dump.data_keys_size(), 1);
  EXPECT_EQ(dump.data_values(0).value(), std::string(512, keys_.back().back()));
}

TEST_F(TxnOrphanLockBugTest, MissingReclaimedCommitVetoesPendingSiblingRollback) {
  ResizeKeys(2);
  ASSERT_NO_FATAL_FAILURE(CommitWithStaleLocks({keys_[0]}));
  ASSERT_TRUE(raw_engine_->Writer()
                  ->KvDelete(Constant::kTxnLockCF, mvcc::Codec::EncodeKey(keys_[0], Constant::kLockVer))
                  .ok());
  ASSERT_NO_FATAL_FAILURE(OverwriteAndGc(keys_[0]));
  const auto before = Dump();
  const auto writes_before = mono_engine_->writes.load();

  pb::store::TxnResolveLockRequest resolve;
  resolve.set_start_ts(kStartTs);
  resolve.set_commit_ts(0);
  resolve.add_keys(keys_[0]);
  resolve.add_keys(keys_[1]);
  auto response = Call(&StoreServiceImpl::TxnResolveLock, resolve);
  EXPECT_EQ(response.error().errcode(), pb::error::EILLEGAL_PARAMTETERS);
  EXPECT_EQ(mono_engine_->writes.load(), writes_before);
  const auto after = Dump();
  EXPECT_EQ(DumpCfContent(after), DumpCfContent(before));
  ASSERT_EQ(after.lock_keys_size(), 1);
  EXPECT_EQ(after.lock_keys(0).key(), keys_[1]);
  ASSERT_EQ(after.data_keys_size(), 2);
  EXPECT_EQ(after.data_values(1).value(), std::string(512, keys_[1].back()));
}

TEST_F(TxnOrphanLockBugTest, PaginatedExactPrimaryRollbackCleansReclaimedOrphan) {
  ResizeKeys(2);
  ASSERT_NO_FATAL_FAILURE(CommitWithStaleLocks({keys_[1]}));
  pb::store::WriteInfo rollback;
  rollback.set_start_ts(kStartTs);
  rollback.set_op(pb::store::Op::Rollback);
  pb::common::KeyValue rollback_kv;
  rollback_kv.set_key(mvcc::Codec::EncodeKey(keys_[0], kStartTs));
  rollback_kv.set_value(rollback.SerializeAsString());
  ASSERT_NO_FATAL_FAILURE(OverwriteAndGc(keys_[1]));
  // GC must not reclaim the exact primary decision used by this test.
  ASSERT_TRUE(raw_engine_->Writer()->KvPut(Constant::kTxnWriteCF, rollback_kv).ok());

  const auto old_limit = FLAGS_stream_message_max_limit_size;
  FLAGS_stream_message_max_limit_size = 1;
  auto response = BatchResolve(0);
  FLAGS_stream_message_max_limit_size = old_limit;
  ASSERT_EQ(response.error().errcode(), pb::error::OK) << response.ShortDebugString();
  auto dump = Dump();
  EXPECT_EQ(dump.lock_keys_size(), 0);
  ASSERT_EQ(dump.data_keys_size(), 1);
  EXPECT_EQ(dump.data_keys(0).key(), keys_[1]);
  EXPECT_EQ(dump.data_values(0).value(), std::string(512, 'Z'));
  ASSERT_EQ(dump.write_keys_size(), 3);
  for (int i = 0; i < dump.write_keys_size(); ++i) {
    if (dump.write_keys(i).commit_ts() == kNewCommitTs) {
      EXPECT_EQ(dump.write_keys(i).key(), keys_[1]);
      EXPECT_EQ(dump.write_values(i).write_info().start_ts(), kNewStartTs);
      EXPECT_EQ(dump.write_values(i).write_info().op(), pb::store::Op::Put);
    } else {
      EXPECT_EQ(dump.write_keys(i).commit_ts(), kStartTs);
      EXPECT_EQ(dump.write_values(i).write_info().start_ts(), kStartTs);
      EXPECT_EQ(dump.write_values(i).write_info().op(), pb::store::Op::Rollback);
    }
  }
  auto scan = Scan();
  ASSERT_EQ(scan.error().errcode(), pb::error::OK);
  ASSERT_EQ(scan.kvs_size(), 1);
  EXPECT_EQ(scan.kvs(0).key(), keys_[1]);
  EXPECT_EQ(scan.kvs(0).value(), std::string(512, 'Z'));
}

TEST_F(TxnOrphanLockBugTest, CompletedLocalPrimaryRollbackAuthorizesLaterAmbiguousPage) {
  ResizeKeys(2);
  ASSERT_NO_FATAL_FAILURE(Prewrite());
  const auto writes_before = mono_engine_->writes.load();
  bool ambiguous_page_prepared = false;
  raw_engine_->before_snapshot = [&] {
    if (ambiguous_page_prepared || mono_engine_->writes.load() != writes_before + 1) {
      return;
    }
    ambiguous_page_prepared = true;
    // Page two was already returned by the original lock stream. Its lock is
    // gone by the time ResolveLockKeys takes that page's snapshot, and a newer
    // leader safe point makes the missing decision ambiguous.
    EXPECT_TRUE(raw_engine_->Writer()
                    ->KvDelete(Constant::kTxnLockCF, mvcc::Codec::EncodeKey(keys_[1], Constant::kLockVer))
                    .ok());
    auto manager = Server::GetInstance().GetStoreMetaManager()->GetGCSafePointManager();
    manager->SetGcFlagAndSafePointTs({{region_->Definition().tenant_id(), kReadTs}}, false);
  };

  const auto old_limit = FLAGS_stream_message_max_limit_size;
  FLAGS_stream_message_max_limit_size = 1;
  auto response = BatchResolve(0);
  FLAGS_stream_message_max_limit_size = old_limit;
  raw_engine_->before_snapshot = nullptr;
  ASSERT_EQ(response.error().errcode(), pb::error::OK) << response.ShortDebugString();
  EXPECT_TRUE(ambiguous_page_prepared);
  EXPECT_EQ(mono_engine_->writes.load(), writes_before + 1);

  auto dump = Dump();
  EXPECT_EQ(dump.lock_keys_size(), 0);
  ASSERT_EQ(dump.write_keys_size(), 1);
  EXPECT_EQ(dump.write_keys(0).key(), keys_[0]);
  EXPECT_EQ(dump.write_keys(0).commit_ts(), kStartTs);
  EXPECT_EQ(dump.write_values(0).write_info().op(), pb::store::Op::Rollback);
  ASSERT_EQ(dump.data_keys_size(), 1);
  EXPECT_EQ(dump.data_keys(0).key(), keys_[1]);
}

TEST_F(TxnOrphanLockBugTest, LocalPrimaryRejectsSecondaryRollbackPromotionBeforeAmbiguousPage) {
  for (bool inline_put : {false, true}) {
    SCOPED_TRACE(::testing::Message() << "inline_put=" << inline_put);
    CleanRegionCFs();
    ResizeKeys(3);
    pb::store::TxnPrewriteRequest prewrite;
    prewrite.set_primary_lock(keys_[0]);
    prewrite.set_start_ts(kStartTs);
    prewrite.set_lock_ttl(kLockTtlMs);
    prewrite.set_txn_size(keys_.size());
    prewrite.set_try_one_pc(false);
    for (int i = 0; i < 3; ++i) {
      auto* mutation = prewrite.add_mutations();
      mutation->set_op(i == 2 && !inline_put ? pb::store::Op::Delete : pb::store::Op::Put);
      mutation->set_key(keys_[i]);
      if (mutation->op() == pb::store::Op::Put) {
        mutation->set_value(std::string(i == 2 ? 32 : 512, keys_[i].back()));
      }
    }
    auto prewritten = Call(&StoreServiceImpl::TxnPrewrite, prewrite);
    ASSERT_EQ(prewritten.error().errcode(), pb::error::OK) << prewritten.ShortDebugString();
    ASSERT_EQ(prewritten.txn_result_size(), 0) << prewritten.ShortDebugString();

    if (inline_put) {
      const auto encoded_lock = mvcc::Codec::EncodeKey(keys_[2], Constant::kLockVer);
      pb::common::KeyValue lock_kv;
      ASSERT_TRUE(raw_engine_->Reader()->KvGet(Constant::kTxnLockCF, encoded_lock, *lock_kv.mutable_value()).ok());
      pb::store::LockInfo lock;
      ASSERT_TRUE(lock.ParseFromString(lock_kv.value()));
      ASSERT_TRUE(lock.short_value().empty());
      const auto encoded_data = mvcc::Codec::EncodeKey(keys_[2], kStartTs);
      ASSERT_TRUE(raw_engine_->Reader()->KvGet(Constant::kTxnDataCF, encoded_data, *lock.mutable_short_value()).ok());
      lock_kv.set_key(encoded_lock);
      lock_kv.set_value(lock.SerializeAsString());
      ASSERT_TRUE(raw_engine_->Writer()->KvPut(Constant::kTxnLockCF, lock_kv).ok());
      ASSERT_TRUE(raw_engine_->Writer()->KvDelete(Constant::kTxnDataCF, encoded_data).ok());
    }

    // The local primary has neither its lock nor an exact decision, only a newer write.
    ASSERT_TRUE(raw_engine_->Writer()
                    ->KvDelete(Constant::kTxnLockCF, mvcc::Codec::EncodeKey(keys_[0], Constant::kLockVer))
                    .ok());
    pb::store::WriteInfo newer;
    newer.set_start_ts(kNewStartTs);
    newer.set_op(pb::store::Op::Put);
    newer.set_short_value("newer");
    pb::common::KeyValue newer_kv;
    newer_kv.set_key(mvcc::Codec::EncodeKey(keys_[0], kNewCommitTs));
    newer_kv.set_value(newer.SerializeAsString());
    ASSERT_TRUE(raw_engine_->Writer()->KvPut(Constant::kTxnWriteCF, newer_kv).ok());

    // A secondary rollback is not proof that the primary rolled back. The last
    // page is ambiguous only after the safe point advances below its Delete or
    // inline Put lock, so the original validation pass must still succeed.
    pb::store::WriteInfo rollback;
    rollback.set_start_ts(kStartTs);
    rollback.set_op(pb::store::Op::Rollback);
    pb::common::KeyValue rollback_kv;
    rollback_kv.set_key(mvcc::Codec::EncodeKey(keys_[1], kStartTs));
    rollback_kv.set_value(rollback.SerializeAsString());
    ASSERT_TRUE(raw_engine_->Writer()->KvPut(Constant::kTxnWriteCF, rollback_kv).ok());
    auto manager = Server::GetInstance().GetStoreMetaManager()->GetGCSafePointManager();
    manager->SetGcFlagAndSafePointTs({{region_->Definition().tenant_id(), kStartTs}}, false);

    const auto before = Dump();
    const auto writes_before = mono_engine_->writes.load();
    int snapshots = 0;
    bool safe_point_advanced = false;
    raw_engine_->before_snapshot = [&] {
      if (++snapshots != 3) return;
      // Snapshot 1 is the original one-key-page lock stream and snapshot 2 is
      // its validation reader. Snapshot 3 is the local-primary decision read,
      // after the complete original scan but before any candidate page write.
      manager->SetGcFlagAndSafePointTs({{region_->Definition().tenant_id(), kReadTs}}, false);
      safe_point_advanced = true;
    };
    const auto old_limit = FLAGS_stream_message_max_limit_size;
    FLAGS_stream_message_max_limit_size = 1;
    auto response = BatchResolve(0);
    FLAGS_stream_message_max_limit_size = old_limit;
    raw_engine_->before_snapshot = nullptr;

    ASSERT_TRUE(safe_point_advanced);
    EXPECT_GE(snapshots, 3);
    EXPECT_EQ(response.error().errcode(), pb::error::EILLEGAL_PARAMTETERS) << response.ShortDebugString();
    EXPECT_EQ(response.error().errmsg(), "rollback decision may have been reclaimed by GC");
    EXPECT_EQ(mono_engine_->writes.load(), writes_before);
    EXPECT_EQ(DumpCfContent(Dump()), DumpCfContent(before));
    std::string primary_decision;
    EXPECT_EQ(raw_engine_->Reader()
                  ->KvGet(Constant::kTxnWriteCF, mvcc::Codec::EncodeKey(keys_[0], kStartTs), primary_decision)
                  .error_code(),
              pb::error::EKEY_NOT_FOUND);
  }
}

TEST_F(TxnOrphanLockBugTest, CommittedDecisionRescanRewindsOriginalCandidates) {
  ResizeKeys(3);
  const std::vector<std::string> original_keys{keys_[0], keys_[1]};
  auto prewrite = MakeOptimisticRemotePrewrite(original_keys);
  auto prewritten = Call(&StoreServiceImpl::TxnPrewrite, prewrite);
  ASSERT_EQ(prewritten.error().errcode(), pb::error::OK) << prewritten.ShortDebugString();
  ASSERT_EQ(prewritten.txn_result_size(), 0) << prewritten.ShortDebugString();

  // Keep exact committed records and stale locks for both original candidates.
  pb::common::KeyValue committed_lock;
  committed_lock.set_key(mvcc::Codec::EncodeKey(keys_[1], Constant::kLockVer));
  ASSERT_TRUE(
      raw_engine_->Reader()->KvGet(Constant::kTxnLockCF, committed_lock.key(), *committed_lock.mutable_value()).ok());
  pb::common::KeyValue first_lock;
  first_lock.set_key(mvcc::Codec::EncodeKey(keys_[0], Constant::kLockVer));
  ASSERT_TRUE(raw_engine_->Reader()->KvGet(Constant::kTxnLockCF, first_lock.key(), *first_lock.mutable_value()).ok());
  pb::store::TxnCommitRequest commit;
  commit.set_start_ts(kStartTs);
  commit.set_commit_ts(kCommitTs);
  commit.add_keys(keys_[0]);
  commit.add_keys(keys_[1]);
  auto committed = Call(&StoreServiceImpl::TxnCommit, commit);
  ASSERT_EQ(committed.error().errcode(), pb::error::OK) << committed.ShortDebugString();
  ASSERT_EQ(committed.txn_result().ByteSizeLong(), 0);
  ASSERT_TRUE(raw_engine_->Writer()->KvPut(Constant::kTxnLockCF, committed_lock).ok());
  ASSERT_TRUE(raw_engine_->Writer()->KvPut(Constant::kTxnLockCF, first_lock).ok());

  // The first original candidate needs the O(page) committed-decision rescan:
  // its own Put decision was reclaimed, but its newer write proves reclamation.
  ASSERT_NO_FATAL_FAILURE(OverwriteAndGc(keys_[0]));
  const auto before = Dump();
  ASSERT_EQ(before.lock_keys_size(), 2);
  ASSERT_EQ(before.write_keys_size(), 2);
  const auto writes_before = mono_engine_->writes.load();

  pb::store::LockInfo unrelated_lock;
  unrelated_lock.set_key(keys_[2]);
  unrelated_lock.set_primary_lock(keys_[2]);  // Different from the original remote primary.
  unrelated_lock.set_lock_ts(kStartTs);
  unrelated_lock.set_lock_ttl(kLockTtlMs);
  unrelated_lock.set_lock_type(pb::store::Op::Lock);
  pb::common::KeyValue unrelated_lock_kv;
  unrelated_lock_kv.set_key(mvcc::Codec::EncodeKey(keys_[2], Constant::kLockVer));
  unrelated_lock_kv.set_value(unrelated_lock.SerializeAsString());

  int snapshots = 0;
  bool unrelated_lock_inserted = false;
  raw_engine_->before_snapshot = [&] {
    if (++snapshots != 3) return;
    // The original stream and validation reader are snapshots 1 and 2. A fresh
    // rescan stream would take snapshot 3 and incorrectly include this pure
    // lock; the fixed rewind reaches snapshot 3 only when applying page one.
    EXPECT_TRUE(raw_engine_->Writer()->KvPut(Constant::kTxnLockCF, unrelated_lock_kv).ok());
    unrelated_lock_inserted = true;
  };
  const auto old_limit = FLAGS_stream_message_max_limit_size;
  FLAGS_stream_message_max_limit_size = 1;
  auto response = BatchResolve(0);
  FLAGS_stream_message_max_limit_size = old_limit;
  raw_engine_->before_snapshot = nullptr;

  ASSERT_TRUE(unrelated_lock_inserted);
  EXPECT_EQ(response.error().errcode(), pb::error::OK) << response.ShortDebugString();
  EXPECT_FALSE(response.txn_result().has_locked()) << response.ShortDebugString();
  EXPECT_EQ(response.txn_result().ByteSizeLong(), 0) << response.ShortDebugString();
  EXPECT_EQ(mono_engine_->writes.load(), writes_before + 2);

  const auto after = Dump();
  ASSERT_EQ(after.lock_keys_size(), 1) << after.ShortDebugString();
  EXPECT_EQ(after.lock_keys(0).key(), keys_[2]);
  EXPECT_EQ(after.lock_values(0).lock_info().SerializeAsString(), unrelated_lock.SerializeAsString());
  std::string preserved_lock;
  ASSERT_TRUE(raw_engine_->Reader()->KvGet(Constant::kTxnLockCF, unrelated_lock_kv.key(), preserved_lock).ok());
  EXPECT_EQ(preserved_lock, unrelated_lock_kv.value());

  // Both original pages completed their committed cleanup; data and write CFs
  // are untouched, and no partial-write locked result leaves a mixed state.
  ASSERT_EQ(after.data_keys_size(), before.data_keys_size());
  ASSERT_EQ(after.write_keys_size(), before.write_keys_size());
  for (int i = 0; i < before.data_keys_size(); ++i) {
    EXPECT_EQ(after.data_keys(i).SerializeAsString(), before.data_keys(i).SerializeAsString());
    EXPECT_EQ(after.data_values(i).SerializeAsString(), before.data_values(i).SerializeAsString());
  }
  for (int i = 0; i < before.write_keys_size(); ++i) {
    EXPECT_EQ(after.write_keys(i).SerializeAsString(), before.write_keys(i).SerializeAsString());
    EXPECT_EQ(after.write_values(i).SerializeAsString(), before.write_values(i).SerializeAsString());
    EXPECT_NE(after.write_values(i).write_info().op(), pb::store::Op::Rollback);
  }
  for (const auto& key : original_keys) {
    std::string lock;
    EXPECT_EQ(raw_engine_->Reader()
                  ->KvGet(Constant::kTxnLockCF, mvcc::Codec::EncodeKey(key, Constant::kLockVer), lock)
                  .error_code(),
              pb::error::EKEY_NOT_FOUND);
  }
}

TEST_F(TxnOrphanLockBugTest, ReclaimedOrphanCleanupSupportsDirectCommitAndRemoteResolve) {
  ResizeKeys(2);
  auto prepare = [&](pb::store::TxnCommitRequest& commit) {
    CleanRegionCFs();
    ASSERT_NO_FATAL_FAILURE(Prewrite(false, false, /*remote_primary=*/true));
    pb::common::KeyValue stale_lock;
    stale_lock.set_key(mvcc::Codec::EncodeKey(keys_[0], Constant::kLockVer));
    ASSERT_TRUE(raw_engine_->Reader()->KvGet(Constant::kTxnLockCF, stale_lock.key(), *stale_lock.mutable_value()).ok());
    commit.Clear();
    commit.set_start_ts(kStartTs);
    commit.set_commit_ts(kCommitTs);
    for (const auto& key : keys_) commit.add_keys(key);
    auto committed = Call(&StoreServiceImpl::TxnCommit, commit);
    ASSERT_EQ(committed.error().errcode(), pb::error::OK) << committed.ShortDebugString();
    ASSERT_EQ(committed.txn_result().ByteSizeLong(), 0);
    ASSERT_TRUE(raw_engine_->Writer()->KvPut(Constant::kTxnLockCF, stale_lock).ok());
    ASSERT_NO_FATAL_FAILURE(OverwriteAndGc(keys_[0]));
  };

  pb::store::TxnCommitRequest commit;
  ASSERT_NO_FATAL_FAILURE(prepare(commit));
  auto recommitted = Call(&StoreServiceImpl::TxnCommit, commit);
  ASSERT_EQ(recommitted.error().errcode(), pb::error::OK) << recommitted.ShortDebugString();
  ASSERT_EQ(recommitted.txn_result().ByteSizeLong(), 0);
  ASSERT_NO_FATAL_FAILURE(CheckCommittedRows(0));

  ASSERT_NO_FATAL_FAILURE(prepare(commit));
  pb::store::TxnResolveLockRequest resolve;
  resolve.set_start_ts(kStartTs);
  resolve.set_commit_ts(kCommitTs);
  for (const auto& key : keys_) resolve.add_keys(key);
  auto resolved = Call(&StoreServiceImpl::TxnResolveLock, resolve);
  ASSERT_EQ(resolved.error().errcode(), pb::error::OK) << resolved.ShortDebugString();
  ASSERT_EQ(resolved.txn_result().ByteSizeLong(), 0);
  ASSERT_NO_FATAL_FAILURE(CheckCommittedRows(0));
}

TEST_F(TxnOrphanLockBugTest, ExactPrimaryRollbackOverridesPossibleGcInEveryEntrypointAndKeyOrder) {
  auto prepare = [&](bool primary_last, bool restore_secondary_lock) {
    CleanRegionCFs();
    ResizeKeys(2);
    const auto& primary = primary_last ? keys_[1] : keys_[0];
    const auto& secondary = primary_last ? keys_[0] : keys_[1];
    pb::store::TxnPrewriteRequest prewrite;
    prewrite.set_primary_lock(primary);
    prewrite.set_start_ts(kStartTs);
    prewrite.set_lock_ttl(kLockTtlMs);
    prewrite.set_txn_size(keys_.size());
    prewrite.set_try_one_pc(false);
    for (const auto& key : keys_) {
      auto* mutation = prewrite.add_mutations();
      mutation->set_op(pb::store::Op::Put);
      mutation->set_key(key);
      mutation->set_value(std::string(512, key.back()));
    }
    auto prewritten = Call(&StoreServiceImpl::TxnPrewrite, prewrite);
    ASSERT_EQ(prewritten.error().errcode(), pb::error::OK) << prewritten.ShortDebugString();
    ASSERT_EQ(prewritten.txn_result_size(), 0);

    pb::common::KeyValue stale_lock;
    stale_lock.set_key(mvcc::Codec::EncodeKey(secondary, Constant::kLockVer));
    ASSERT_TRUE(raw_engine_->Reader()->KvGet(Constant::kTxnLockCF, stale_lock.key(), *stale_lock.mutable_value()).ok());
    pb::store::TxnCommitRequest commit;
    commit.set_start_ts(kStartTs);
    commit.set_commit_ts(kCommitTs);
    commit.add_keys(secondary);
    auto committed = Call(&StoreServiceImpl::TxnCommit, commit);
    ASSERT_EQ(committed.error().errcode(), pb::error::OK) << committed.ShortDebugString();
    if (restore_secondary_lock) {
      ASSERT_TRUE(raw_engine_->Writer()->KvPut(Constant::kTxnLockCF, stale_lock).ok());
    }

    pb::store::WriteInfo rollback;
    rollback.set_start_ts(kStartTs);
    rollback.set_op(pb::store::Op::Rollback);
    pb::common::KeyValue rollback_kv;
    rollback_kv.set_key(mvcc::Codec::EncodeKey(primary, kStartTs));
    rollback_kv.set_value(rollback.SerializeAsString());
    ASSERT_NO_FATAL_FAILURE(OverwriteAndGc(secondary));
    // Keep the authoritative primary rollback after GC has run.
    ASSERT_TRUE(raw_engine_->Writer()->KvPut(Constant::kTxnWriteCF, rollback_kv).ok());
  };
  auto check_success = [&](int expected_writes) {
    auto dump = Dump();
    EXPECT_EQ(dump.lock_keys_size(), 0);
    ASSERT_EQ(dump.data_keys_size(), 1);
    ASSERT_EQ(dump.write_keys_size(), expected_writes);
    int rollbacks = 0;
    int successors = 0;
    for (int i = 0; i < dump.write_keys_size(); ++i) {
      if (dump.write_keys(i).commit_ts() == kStartTs) {
        ++rollbacks;
        EXPECT_EQ(dump.write_values(i).write_info().start_ts(), kStartTs);
        EXPECT_EQ(dump.write_values(i).write_info().op(), pb::store::Op::Rollback);
      } else {
        ++successors;
        EXPECT_EQ(dump.write_keys(i).commit_ts(), kNewCommitTs);
        EXPECT_EQ(dump.write_values(i).write_info().op(), pb::store::Op::Put);
      }
    }
    EXPECT_EQ(rollbacks, expected_writes - 1);
    EXPECT_EQ(successors, 1);
    auto scan = Scan();
    ASSERT_EQ(scan.error().errcode(), pb::error::OK);
    ASSERT_EQ(scan.kvs_size(), 1);
    EXPECT_EQ(scan.kvs(0).value(), std::string(512, 'Z'));
  };

  const RollbackEntrypoint entrypoints[] = {
      RollbackEntrypoint::kResolve, RollbackEntrypoint::kBatchRollback,
      RollbackEntrypoint::kBatchSinglePage, RollbackEntrypoint::kBatchMultiPage};
  for (auto entrypoint : entrypoints) {
    for (bool primary_last : {false, true}) {
      SCOPED_TRACE(::testing::Message() << "entrypoint=" << static_cast<int>(entrypoint)
                                        << " primary_last=" << primary_last);
      ASSERT_NO_FATAL_FAILURE(prepare(primary_last, /*restore_secondary_lock=*/true));
      ASSERT_EQ(RollbackThrough(entrypoint), pb::error::OK) << last_rollback_error;
      ASSERT_NO_FATAL_FAILURE(check_success(3));
    }
  }

  // A missing Resolve key supplies read-only ambiguity evidence. Exact primary
  // rollback authorizes cleanup, but must not manufacture a marker on that key.
  for (bool primary_last : {false, true}) {
    ASSERT_NO_FATAL_FAILURE(prepare(primary_last, /*restore_secondary_lock=*/false));
    ASSERT_EQ(RollbackThrough(RollbackEntrypoint::kResolve), pb::error::OK);
    ASSERT_NO_FATAL_FAILURE(check_success(2));
  }
}

TEST_F(TxnOrphanLockBugTest, SecondaryRollbackCannotOverridePossibleGcInAnyEntrypointOrKeyOrder) {
  const RollbackEntrypoint entrypoints[] = {
      RollbackEntrypoint::kResolve, RollbackEntrypoint::kBatchRollback,
      RollbackEntrypoint::kBatchSinglePage, RollbackEntrypoint::kBatchMultiPage};
  for (auto entrypoint : entrypoints) {
    for (bool rollback_last : {false, true}) {
      CleanRegionCFs();
      ResizeKeys(2);
      ASSERT_NO_FATAL_FAILURE(Prewrite(false, false, /*remote_primary=*/true));
      const auto& rollback_key = rollback_last ? keys_[1] : keys_[0];
      const auto& ambiguous_key = rollback_last ? keys_[0] : keys_[1];
      pb::store::WriteInfo rollback;
      rollback.set_start_ts(kStartTs);
      rollback.set_op(pb::store::Op::Rollback);
      pb::common::KeyValue rollback_kv;
      rollback_kv.set_key(mvcc::Codec::EncodeKey(rollback_key, kStartTs));
      rollback_kv.set_value(rollback.SerializeAsString());
      ASSERT_TRUE(raw_engine_->Writer()->KvPut(Constant::kTxnWriteCF, rollback_kv).ok());
      pb::store::WriteInfo newer;
      newer.set_start_ts(kNewStartTs);
      newer.set_op(pb::store::Op::Put);
      newer.set_short_value("newer");
      pb::common::KeyValue newer_kv;
      newer_kv.set_key(mvcc::Codec::EncodeKey(ambiguous_key, kNewCommitTs));
      newer_kv.set_value(newer.SerializeAsString());
      ASSERT_TRUE(raw_engine_->Writer()->KvPut(Constant::kTxnWriteCF, newer_kv).ok());
      auto manager = Server::GetInstance().GetStoreMetaManager()->GetGCSafePointManager();
      manager->SetGcFlagAndSafePointTs({{region_->Definition().tenant_id(), kReadTs}}, false);

      const auto before = Dump();
      const auto writes_before = mono_engine_->writes.load();
      EXPECT_EQ(RollbackThrough(entrypoint), pb::error::EILLEGAL_PARAMTETERS);
      EXPECT_EQ(mono_engine_->writes.load(), writes_before);
      EXPECT_EQ(DumpCfContent(Dump()), DumpCfContent(before));
    }
  }
}

TEST_F(TxnOrphanLockBugTest, RemotePrimaryCompletedCommitBeforeExclusiveRejectsSingleAndMultiPageRollback) {
  for (bool paged : {false, true}) {
    CleanRegionCFs();
    ResizeKeys(paged ? 3 : 1);
    ASSERT_NO_FATAL_FAILURE(Prewrite(false, false, /*remote_primary=*/true));
    const auto writes_before = mono_engine_->writes.load();
    std::atomic<int> snapshots{0};
    pb::store::TxnCommitResponse committed;
    raw_engine_->after_snapshot = [&] {
      // Multi-page old code is in prevalidation; single-page old code has
      // already skipped it. In both cases the opposite decision fully finishes
      // before the resolver can become exclusive.
      if (++snapshots != (paged ? 2 : 1)) return;
      pb::store::TxnCommitRequest commit;
      commit.set_start_ts(kStartTs);
      commit.set_commit_ts(kCommitTs);
      for (const auto& key : keys_) commit.add_keys(key);
      committed = Call(&StoreServiceImpl::TxnCommit, commit);
      EXPECT_EQ(committed.error().errcode(), pb::error::OK) << commit.ShortDebugString();
    };
    const auto old_limit = FLAGS_stream_message_max_limit_size;
    FLAGS_stream_message_max_limit_size = paged ? 2 : 100;
    auto resolved = BatchResolve(0);
    FLAGS_stream_message_max_limit_size = old_limit;
    raw_engine_->after_snapshot = nullptr;

    ASSERT_EQ(committed.error().errcode(), pb::error::OK) << committed.ShortDebugString();
    EXPECT_EQ(resolved.error().errcode(), pb::error::EILLEGAL_PARAMTETERS);
    EXPECT_EQ(mono_engine_->writes.load(), writes_before + 1);  // Only the completed commit.
    auto dump = Dump();
    EXPECT_EQ(dump.lock_keys_size(), 0);
    ASSERT_EQ(dump.write_keys_size(), keys_.size());
    ASSERT_EQ(dump.data_keys_size(), keys_.size());
    for (const auto& write : dump.write_values()) {
      EXPECT_EQ(write.write_info().op(), pb::store::Op::Put);
      EXPECT_EQ(write.write_info().start_ts(), kStartTs);
    }
  }
}

TEST_F(TxnOrphanLockBugTest, RemotePrimaryCompletedOppositeDecisionOnNewKeyRejectsSingleAndMultiPageResolve) {
  for (int64_t resolver_commit_ts : {int64_t{0}, kCommitTs}) {
    for (bool paged : {false, true}) {
      SCOPED_TRACE(::testing::Message() << "resolver_commit_ts=" << resolver_commit_ts << " paged=" << paged);
      CleanRegionCFs();
      ResizeKeys(paged ? 3 : 2);
      const std::string new_key = keys_.back();
      const std::vector<std::string> pending(keys_.begin(), keys_.end() - 1);
      auto initial = MakeOptimisticRemotePrewrite(pending);
      ASSERT_EQ(Call(&StoreServiceImpl::TxnPrewrite, initial).error().errcode(), pb::error::OK);
      const auto writes_before = mono_engine_->writes.load();

      std::atomic<int> snapshots{0};
      pb::store::TxnPrewriteResponse new_prewrite;
      pb::store::TxnCommitResponse new_commit;
      pb::store::TxnBatchRollbackResponse new_rollback;
      raw_engine_->after_snapshot = [&] {
        if (++snapshots != 2) return;
        // The new key is absent from both the original candidates and this
        // validation snapshot, and its final operation exits before TryMakeExclusive.
        raw_engine_->after_snapshot = nullptr;
        auto request = MakeOptimisticRemotePrewrite({new_key});
        EXPECT_FALSE(new_key.empty());
        EXPECT_EQ(request.start_ts(), kStartTs);
        ASSERT_EQ(request.mutations_size(), 1);
        EXPECT_FALSE(request.mutations(0).key().empty());
        EXPECT_EQ(request.primary_lock(), region_->Range(false).end_key());
        new_prewrite = Call(&StoreServiceImpl::TxnPrewrite, request);
        EXPECT_EQ(request.start_ts(), kStartTs);
        EXPECT_EQ(new_prewrite.error().errcode(), pb::error::OK) << request.ShortDebugString();
        if (resolver_commit_ts == 0) {
          pb::store::TxnCommitRequest commit;
          commit.set_start_ts(kStartTs);
          commit.set_commit_ts(kCommitTs);
          commit.add_keys(new_key);
          new_commit = Call(&StoreServiceImpl::TxnCommit, commit);
        } else {
          pb::store::TxnBatchRollbackRequest rollback;
          rollback.set_start_ts(kStartTs);
          rollback.add_keys(new_key);
          new_rollback = Call(&StoreServiceImpl::TxnBatchRollback, rollback);
        }
      };
      const auto old_limit = FLAGS_stream_message_max_limit_size;
      FLAGS_stream_message_max_limit_size = paged ? 1 : 100;
      auto resolved = BatchResolve(resolver_commit_ts);
      FLAGS_stream_message_max_limit_size = old_limit;
      raw_engine_->after_snapshot = nullptr;

      ASSERT_EQ(new_prewrite.error().errcode(), pb::error::OK) << new_prewrite.ShortDebugString();
      if (resolver_commit_ts == 0) {
        ASSERT_EQ(new_commit.error().errcode(), pb::error::OK) << new_commit.ShortDebugString();
      } else {
        ASSERT_EQ(new_rollback.error().errcode(), pb::error::OK) << new_rollback.ShortDebugString();
      }
      EXPECT_EQ(resolved.error().errcode(), pb::error::EILLEGAL_PARAMTETERS) << resolved.ShortDebugString();
      EXPECT_EQ(mono_engine_->writes.load(), writes_before + 2);  // New prewrite + its final operation only.
      auto dump = Dump();
      ASSERT_EQ(dump.lock_keys_size(), pending.size());
      ASSERT_EQ(dump.write_keys_size(), 1);
      EXPECT_EQ(dump.write_keys(0).key(), new_key);
      EXPECT_EQ(dump.write_values(0).write_info().op(),
                resolver_commit_ts == 0 ? pb::store::Op::Put : pb::store::Op::Rollback);
      ASSERT_EQ(dump.data_keys_size(), resolver_commit_ts == 0 ? keys_.size() : pending.size());
      for (size_t i = 0; i < pending.size(); ++i) {
        EXPECT_EQ(dump.lock_keys(i).key(), pending[i]);
        EXPECT_EQ(dump.data_values(i).value(), std::string(512, pending[i].back()));
      }

      // The failed resolver was the last active operation. Its completion
      // flags must not block the matching retry after the conflict is known.
      const int64_t completed_decision = resolver_commit_ts == 0 ? kCommitTs : 0;
      ASSERT_EQ(BatchResolve(completed_decision).error().errcode(), pb::error::OK);
      dump = Dump();
      EXPECT_EQ(dump.lock_keys_size(), 0);
      ASSERT_EQ(dump.write_keys_size(), keys_.size());
      EXPECT_EQ(dump.data_keys_size(), completed_decision == 0 ? 0 : keys_.size());
      for (const auto& write : dump.write_values()) {
        EXPECT_EQ(write.write_info().op(), completed_decision == 0 ? pb::store::Op::Rollback : pb::store::Op::Put);
      }
    }
  }
}

TEST_F(TxnOrphanLockBugTest, RemotePrimaryCompletedSameDecisionOnNewKeyRevalidatesAndResolves) {
  for (int64_t decision : {int64_t{0}, kCommitTs}) {
    for (bool paged : {false, true}) {
      SCOPED_TRACE(::testing::Message() << "decision=" << decision << " paged=" << paged);
      CleanRegionCFs();
      ResizeKeys(paged ? 3 : 2);
      const std::string new_key = keys_.back();
      const std::vector<std::string> pending(keys_.begin(), keys_.end() - 1);
      auto initial = MakeOptimisticRemotePrewrite(pending);
      ASSERT_EQ(Call(&StoreServiceImpl::TxnPrewrite, initial).error().errcode(), pb::error::OK);

      std::atomic<int> snapshots{0};
      pb::store::TxnCommitResponse new_commit;
      pb::store::TxnBatchRollbackResponse new_rollback;
      raw_engine_->after_snapshot = [&] {
        if (++snapshots != 2) return;
        raw_engine_->after_snapshot = nullptr;
        auto request = MakeOptimisticRemotePrewrite({new_key});
        ASSERT_EQ(Call(&StoreServiceImpl::TxnPrewrite, request).error().errcode(), pb::error::OK);
        if (decision == 0) {
          pb::store::TxnBatchRollbackRequest rollback;
          rollback.set_start_ts(kStartTs);
          rollback.add_keys(new_key);
          new_rollback = Call(&StoreServiceImpl::TxnBatchRollback, rollback);
        } else {
          pb::store::TxnCommitRequest commit;
          commit.set_start_ts(kStartTs);
          commit.set_commit_ts(kCommitTs);
          commit.add_keys(new_key);
          new_commit = Call(&StoreServiceImpl::TxnCommit, commit);
        }
      };
      const auto old_limit = FLAGS_stream_message_max_limit_size;
      FLAGS_stream_message_max_limit_size = paged ? 1 : 100;
      auto resolved = BatchResolve(decision);
      FLAGS_stream_message_max_limit_size = old_limit;
      raw_engine_->after_snapshot = nullptr;

      ASSERT_EQ(resolved.error().errcode(), pb::error::OK) << resolved.ShortDebugString();
      if (decision == 0) {
        ASSERT_EQ(new_rollback.error().errcode(), pb::error::OK) << new_rollback.ShortDebugString();
      } else {
        ASSERT_EQ(new_commit.error().errcode(), pb::error::OK) << new_commit.ShortDebugString();
      }
      auto dump = Dump();
      EXPECT_EQ(dump.lock_keys_size(), 0);
      ASSERT_EQ(dump.write_keys_size(), keys_.size());
      EXPECT_EQ(dump.data_keys_size(), decision == 0 ? 0 : keys_.size());
      for (const auto& write : dump.write_values()) {
        EXPECT_EQ(write.write_info().op(), decision == 0 ? pb::store::Op::Rollback : pb::store::Op::Put);
      }
      ASSERT_EQ(BatchResolve(decision).error().errcode(), pb::error::OK);
    }
  }
}

TEST_F(TxnOrphanLockBugTest, LocalPrimaryCompletedCommitOnNewSecondaryRejectsSingleAndMultiPageRollback) {
  for (bool paged : {false, true}) {
    SCOPED_TRACE(::testing::Message() << "paged=" << paged);
    CleanRegionCFs();
    ResizeKeys(paged ? 3 : 2);
    const std::string new_key = keys_.back();
    const std::vector<std::string> pending(keys_.begin(), keys_.end() - 1);
    auto initial = MakeOptimisticRemotePrewrite(pending);
    initial.set_primary_lock(pending.front());
    initial.set_txn_size(keys_.size());
    ASSERT_EQ(Call(&StoreServiceImpl::TxnPrewrite, initial).error().errcode(), pb::error::OK);
    const auto writes_before = mono_engine_->writes.load();

    std::atomic<int> snapshots{0};
    pb::store::TxnPrewriteResponse new_prewrite;
    pb::store::TxnCommitResponse new_commit;
    raw_engine_->after_snapshot = [&] {
      if (++snapshots != 1) return;
      // Complete the new secondary after the original local-primary scan but
      // before the resolver acquires the primary latch or becomes exclusive.
      raw_engine_->after_snapshot = nullptr;
      auto request = MakeOptimisticRemotePrewrite({new_key});
      request.set_primary_lock(pending.front());
      request.set_txn_size(keys_.size());
      new_prewrite = Call(&StoreServiceImpl::TxnPrewrite, request);
      pb::store::TxnCommitRequest commit;
      commit.set_start_ts(kStartTs);
      commit.set_commit_ts(kCommitTs);
      commit.add_keys(new_key);
      new_commit = Call(&StoreServiceImpl::TxnCommit, commit);
    };
    const auto old_limit = FLAGS_stream_message_max_limit_size;
    FLAGS_stream_message_max_limit_size = paged ? 1 : 100;
    auto resolved = BatchResolve(0);
    FLAGS_stream_message_max_limit_size = old_limit;
    raw_engine_->after_snapshot = nullptr;

    ASSERT_EQ(new_prewrite.error().errcode(), pb::error::OK) << new_prewrite.ShortDebugString();
    ASSERT_EQ(new_commit.error().errcode(), pb::error::OK) << new_commit.ShortDebugString();
    EXPECT_EQ(resolved.error().errcode(), pb::error::EILLEGAL_PARAMTETERS) << resolved.ShortDebugString();
    EXPECT_EQ(mono_engine_->writes.load(), writes_before + 2);  // Only the new prewrite and commit.
    auto dump = Dump();
    ASSERT_EQ(dump.lock_keys_size(), pending.size());
    ASSERT_EQ(dump.write_keys_size(), 1);
    EXPECT_EQ(dump.write_keys(0).key(), new_key);
    EXPECT_EQ(dump.write_keys(0).commit_ts(), kCommitTs);
    EXPECT_EQ(dump.write_values(0).write_info().op(), pb::store::Op::Put);
    ASSERT_EQ(dump.data_keys_size(), keys_.size());
    for (size_t i = 0; i < pending.size(); ++i) {
      EXPECT_EQ(dump.lock_keys(i).key(), pending[i]);
      EXPECT_EQ(dump.data_values(i).value(), std::string(512, pending[i].back()));
    }

    ASSERT_EQ(BatchResolve(kCommitTs).error().errcode(), pb::error::OK);
    dump = Dump();
    EXPECT_EQ(dump.lock_keys_size(), 0);
    ASSERT_EQ(dump.write_keys_size(), keys_.size());
    ASSERT_EQ(dump.data_keys_size(), keys_.size());
    for (const auto& write : dump.write_values()) {
      EXPECT_EQ(write.write_info().op(), pb::store::Op::Put);
      EXPECT_EQ(write.write_info().start_ts(), kStartTs);
    }
  }
}

TEST_F(TxnOrphanLockBugTest, LocalPrimarySameDirectionAdditionsRevalidateSingleAndMultiPage) {
  for (int64_t decision : {int64_t{0}, kCommitTs}) {
    for (bool paged : {false, true}) {
      SCOPED_TRACE(::testing::Message() << "decision=" << decision << " paged=" << paged);
      CleanRegionCFs();
      ResizeKeys(paged ? 3 : 2);
      const std::string new_key = keys_.back();
      const std::vector<std::string> pending(keys_.begin(), keys_.end() - 1);
      auto initial = MakeOptimisticRemotePrewrite(pending);
      initial.set_primary_lock(pending.front());
      initial.set_txn_size(keys_.size());
      ASSERT_EQ(Call(&StoreServiceImpl::TxnPrewrite, initial).error().errcode(), pb::error::OK);

      std::atomic<int> snapshots{0};
      pb::store::TxnPrewriteResponse new_prewrite;
      pb::store::TxnCommitResponse new_commit;
      raw_engine_->after_snapshot = [&] {
        if (++snapshots != 1) return;
        raw_engine_->after_snapshot = nullptr;
        auto request = MakeOptimisticRemotePrewrite({new_key});
        request.set_primary_lock(pending.front());
        request.set_txn_size(keys_.size());
        new_prewrite = Call(&StoreServiceImpl::TxnPrewrite, request);
        if (decision != 0) {
          pb::store::TxnCommitRequest commit;
          commit.set_start_ts(kStartTs);
          commit.set_commit_ts(kCommitTs);
          commit.add_keys(new_key);
          new_commit = Call(&StoreServiceImpl::TxnCommit, commit);
        }
      };
      const auto old_limit = FLAGS_stream_message_max_limit_size;
      FLAGS_stream_message_max_limit_size = paged ? 1 : 100;
      auto resolved = BatchResolve(decision);
      FLAGS_stream_message_max_limit_size = old_limit;
      raw_engine_->after_snapshot = nullptr;

      ASSERT_EQ(new_prewrite.error().errcode(), pb::error::OK) << new_prewrite.ShortDebugString();
      if (decision != 0) {
        ASSERT_EQ(new_commit.error().errcode(), pb::error::OK) << new_commit.ShortDebugString();
      }
      ASSERT_EQ(resolved.error().errcode(), pb::error::OK) << resolved.ShortDebugString();
      auto dump = Dump();
      EXPECT_EQ(dump.lock_keys_size(), 0);
      ASSERT_EQ(dump.write_keys_size(), keys_.size());
      EXPECT_EQ(dump.data_keys_size(), decision == 0 ? 0 : keys_.size());
      for (const auto& write : dump.write_values()) {
        EXPECT_EQ(write.write_info().op(), decision == 0 ? pb::store::Op::Rollback : pb::store::Op::Put);
        EXPECT_EQ(write.write_info().start_ts(), kStartTs);
      }
      ASSERT_EQ(BatchResolve(decision).error().errcode(), pb::error::OK);
    }
  }
}

TEST_F(TxnOrphanLockBugTest, LocalPrimaryFreshPassRejectsNewAsyncSecondaryBeforePrimaryWrite) {
  constexpr int64_t resolver_commit_ts = kCommitTs;
  for (bool paged : {false, true}) {
    SCOPED_TRACE(::testing::Message() << "paged=" << paged);
    CleanRegionCFs();
    ResizeKeys(paged ? 4 : 2);
    const std::string new_key = keys_.back();
    const std::vector<std::string> pending(keys_.begin(), keys_.end() - 1);
    auto initial = MakeAsyncPrewrite(pending);
    initial.set_txn_size(keys_.size());
    auto initial_prewrite = Call(&StoreServiceImpl::TxnPrewrite, initial);
    ASSERT_EQ(initial_prewrite.error().errcode(), pb::error::OK) << initial_prewrite.ShortDebugString();
    ASSERT_LT(initial_prewrite.min_commit_ts(), resolver_commit_ts);
    const auto writes_before = mono_engine_->writes.load();

    std::atomic<int> snapshots{0};
    pb::store::TxnPrewriteResponse new_prewrite;
    int writes_after_new_prewrite = -1;
    raw_engine_->after_snapshot = [&] {
      if (++snapshots != 1) return;
      // The original stream cannot contain this key. Its completed prewrite
      // forces Pass 1 to recheck the original candidates; only the fresh Pass 2
      // can discover the new secondary and veto the resolver commit timestamp.
      raw_engine_->after_snapshot = nullptr;
      auto request = MakeAsyncPrewrite({new_key});
      request.set_use_async_commit(false);
      request.set_primary_lock(pending.front());
      request.set_txn_size(keys_.size());
      request.set_min_commit_ts(resolver_commit_ts + 1);
      new_prewrite = Call(&StoreServiceImpl::TxnPrewrite, request);
      writes_after_new_prewrite = mono_engine_->writes.load();
    };
    const auto old_limit = FLAGS_stream_message_max_limit_size;
    FLAGS_stream_message_max_limit_size = paged ? 1 : 100;
    auto resolved = BatchResolve(resolver_commit_ts);
    FLAGS_stream_message_max_limit_size = old_limit;
    raw_engine_->after_snapshot = nullptr;

    ASSERT_EQ(new_prewrite.error().errcode(), pb::error::OK) << new_prewrite.ShortDebugString();
    std::string new_lock_value;
    ASSERT_TRUE(raw_engine_->Reader()
                    ->KvGet(Constant::kTxnLockCF, mvcc::Codec::EncodeKey(new_key, Constant::kLockVer), new_lock_value)
                    .ok());
    pb::store::LockInfo new_lock;
    ASSERT_TRUE(new_lock.ParseFromString(new_lock_value));
    ASSERT_GT(new_lock.min_commit_ts(), resolver_commit_ts);
    ASSERT_EQ(writes_after_new_prewrite, writes_before + 1);
    EXPECT_EQ(resolved.error().errcode(), pb::error::EILLEGAL_PARAMTETERS) << resolved.ShortDebugString();
    EXPECT_EQ(resolved.error().errmsg(), "resolve commit_ts < lock.min_commit_ts");
    EXPECT_EQ(mono_engine_->writes.load(), writes_after_new_prewrite);

    auto dump = Dump();
    ASSERT_EQ(dump.lock_keys_size(), keys_.size());
    ASSERT_EQ(dump.data_keys_size(), keys_.size());
    ASSERT_EQ(dump.write_keys_size(), 0);
    for (size_t i = 0; i < keys_.size(); ++i) {
      EXPECT_EQ(dump.lock_keys(i).key(), keys_[i]);
      EXPECT_EQ(dump.lock_values(i).lock_info().lock_ts(), kStartTs);
      EXPECT_EQ(dump.lock_values(i).lock_info().primary_lock(), pending.front());
      EXPECT_EQ(dump.data_keys(i).key(), keys_[i]);
      EXPECT_EQ(dump.data_values(i).value(), std::string(512, keys_[i].back()));
    }
    EXPECT_EQ(dump.lock_values(keys_.size() - 1).lock_info().min_commit_ts(), new_lock.min_commit_ts());
  }
}

TEST_F(TxnOrphanLockBugTest, RemotePrimaryMoreThan64CompletedSameDecisionsRevalidateWithoutBusy) {
  constexpr int kOperationCount = 65;
  std::vector<std::string> operation_keys;
  for (int i = 0; i < kOperationCount; ++i) {
    operation_keys.push_back(prefix_ + "bulk-" + std::to_string(i));
  }
  auto initial = MakeOptimisticRemotePrewrite(operation_keys);
  ASSERT_EQ(Call(&StoreServiceImpl::TxnPrewrite, initial).error().errcode(), pb::error::OK);

  const auto writes_before = mono_engine_->writes.load();
  std::atomic<int> snapshots{0};
  int completed = 0;
  raw_engine_->after_snapshot = [&] {
    if (++snapshots != 2) return;
    raw_engine_->after_snapshot = nullptr;
    for (const auto& key : operation_keys) {
      pb::store::TxnCommitRequest commit;
      commit.set_start_ts(kStartTs);
      commit.set_commit_ts(kCommitTs);
      commit.add_keys(key);
      auto response = Call(&StoreServiceImpl::TxnCommit, commit);
      EXPECT_EQ(response.error().errcode(), pb::error::OK) << response.ShortDebugString();
      completed += response.error().errcode() == pb::error::OK ? 1 : 0;
    }
  };
  auto resolved = BatchResolve(kCommitTs);
  raw_engine_->after_snapshot = nullptr;

  ASSERT_EQ(completed, kOperationCount);
  EXPECT_EQ(resolved.error().errcode(), pb::error::OK) << resolved.ShortDebugString();
  EXPECT_EQ(mono_engine_->writes.load(), writes_before + kOperationCount);
  auto dump = Dump();
  EXPECT_EQ(dump.lock_keys_size(), 0);
  ASSERT_EQ(dump.write_keys_size(), kOperationCount);
  EXPECT_EQ(dump.data_keys_size(), kOperationCount);
  for (const auto& write : dump.write_values()) {
    EXPECT_EQ(write.write_info().start_ts(), kStartTs);
    EXPECT_EQ(write.write_info().op(), pb::store::Op::Put);
  }
}

TEST_F(TxnOrphanLockBugTest, RemotePrimaryOppositeDecisionAfterMoreThan64CompletionsIsIllegalNotBusy) {
  constexpr int kSameDecisionCount = 65;
  std::vector<std::string> operation_keys;
  for (int i = 0; i < kSameDecisionCount + 1; ++i) {
    operation_keys.push_back(prefix_ + "bulk-" + std::to_string(i));
  }
  auto initial = MakeOptimisticRemotePrewrite(operation_keys);
  ASSERT_EQ(Call(&StoreServiceImpl::TxnPrewrite, initial).error().errcode(), pb::error::OK);

  const auto writes_before = mono_engine_->writes.load();
  std::atomic<int> snapshots{0};
  int completed = 0;
  raw_engine_->after_snapshot = [&] {
    if (++snapshots != 2) return;
    raw_engine_->after_snapshot = nullptr;
    for (int i = 0; i < kSameDecisionCount; ++i) {
      pb::store::TxnBatchRollbackRequest rollback;
      rollback.set_start_ts(kStartTs);
      rollback.add_keys(operation_keys[i]);
      auto response = Call(&StoreServiceImpl::TxnBatchRollback, rollback);
      EXPECT_EQ(response.error().errcode(), pb::error::OK) << response.ShortDebugString();
      completed += response.error().errcode() == pb::error::OK ? 1 : 0;
    }
    pb::store::TxnCommitRequest commit;
    commit.set_start_ts(kStartTs);
    commit.set_commit_ts(kCommitTs);
    commit.add_keys(operation_keys.back());
    auto response = Call(&StoreServiceImpl::TxnCommit, commit);
    EXPECT_EQ(response.error().errcode(), pb::error::OK) << response.ShortDebugString();
    completed += response.error().errcode() == pb::error::OK ? 1 : 0;
  };
  auto resolved = BatchResolve(0);
  raw_engine_->after_snapshot = nullptr;

  ASSERT_EQ(completed, kSameDecisionCount + 1);
  EXPECT_EQ(resolved.error().errcode(), pb::error::EILLEGAL_PARAMTETERS) << resolved.ShortDebugString();
  EXPECT_NE(resolved.error().errcode(), pb::error::EREGION_UNAVAILABLE);
  EXPECT_EQ(mono_engine_->writes.load(), writes_before + kSameDecisionCount + 1);
  auto dump = Dump();
  EXPECT_EQ(dump.lock_keys_size(), 0);
  ASSERT_EQ(dump.write_keys_size(), kSameDecisionCount + 1);
  EXPECT_EQ(dump.data_keys_size(), 1);
  int rollbacks = 0;
  int commits = 0;
  for (const auto& write : dump.write_values()) {
    rollbacks += write.write_info().op() == pb::store::Op::Rollback ? 1 : 0;
    commits += write.write_info().op() == pb::store::Op::Put ? 1 : 0;
  }
  EXPECT_EQ(rollbacks, kSameDecisionCount);
  EXPECT_EQ(commits, 1);
}

TEST_F(TxnOrphanLockBugTest, RemotePrimaryFreshPassUnionsOriginalExactDecisionEvidence) {
  for (bool paged : {false, true}) {
    SCOPED_TRACE(::testing::Message() << "paged=" << paged);
    CleanRegionCFs();
    ResizeKeys(2);
    auto initial = MakeOptimisticRemotePrewrite(keys_);
    ASSERT_EQ(Call(&StoreServiceImpl::TxnPrewrite, initial).error().errcode(), pb::error::OK);
    const auto writes_before = mono_engine_->writes.load();

    std::atomic<int> snapshots{0};
    pb::store::TxnBatchRollbackResponse original_rollback;
    std::function<void()> on_snapshot;
    on_snapshot = [&] {
      const int snapshot = ++snapshots;
      if (snapshot == 2) {
        raw_engine_->after_snapshot = nullptr;
        pb::store::TxnBatchRollbackRequest rollback;
        rollback.set_start_ts(kStartTs);
        rollback.add_keys(keys_[0]);
        original_rollback = Call(&StoreServiceImpl::TxnBatchRollback, rollback);
        raw_engine_->after_snapshot = on_snapshot;
      } else if (snapshot == 3) {
        // Original revalidation still sees keys_[1] as pending. The fresh scan
        // sees this exact Commit, while keys_[0]'s exact Rollback exists only
        // in the evidence carried over from the original revalidation.
        raw_engine_->after_snapshot = nullptr;
        pb::store::WriteInfo committed;
        committed.set_start_ts(kStartTs);
        committed.set_op(pb::store::Op::Put);
        pb::common::KeyValue kv;
        kv.set_key(mvcc::Codec::EncodeKey(keys_[1], kCommitTs));
        kv.set_value(committed.SerializeAsString());
        ASSERT_TRUE(raw_engine_->Writer()->KvPut(Constant::kTxnWriteCF, kv).ok());
      }
    };
    raw_engine_->after_snapshot = on_snapshot;
    const auto old_limit = FLAGS_stream_message_max_limit_size;
    FLAGS_stream_message_max_limit_size = paged ? 1 : 100;
    auto resolved = BatchResolve(0);
    FLAGS_stream_message_max_limit_size = old_limit;
    raw_engine_->after_snapshot = nullptr;

    ASSERT_EQ(original_rollback.error().errcode(), pb::error::OK) << original_rollback.ShortDebugString();
    EXPECT_EQ(resolved.error().errcode(), pb::error::EILLEGAL_PARAMTETERS) << resolved.ShortDebugString();
    EXPECT_EQ(mono_engine_->writes.load(), writes_before + 1);  // Only the original key's completed rollback.
    auto dump = Dump();
    ASSERT_EQ(dump.lock_keys_size(), 1);
    EXPECT_EQ(dump.lock_keys(0).key(), keys_[1]);
    ASSERT_EQ(dump.data_keys_size(), 1);
    EXPECT_EQ(dump.data_keys(0).key(), keys_[1]);
    ASSERT_EQ(dump.write_keys_size(), 2);
    for (int i = 0; i < dump.write_keys_size(); ++i) {
      if (dump.write_keys(i).key() == keys_[0]) {
        EXPECT_EQ(dump.write_values(i).write_info().op(), pb::store::Op::Rollback);
      } else {
        EXPECT_EQ(dump.write_keys(i).key(), keys_[1]);
        EXPECT_EQ(dump.write_values(i).write_info().op(), pb::store::Op::Put);
        EXPECT_EQ(dump.write_keys(i).commit_ts(), kCommitTs);
      }
    }
  }
}

TEST_F(TxnOrphanLockBugTest, RemotePrimaryFreshValidationPassRefreshesSafePointBeforeAnyPageWrite) {
  ResizeKeys(2);
  ASSERT_NO_FATAL_FAILURE(Prewrite(false, false, /*remote_primary=*/true));
  const std::string delete_key = prefix_ + "3";
  auto manager = Server::GetInstance().GetStoreMetaManager()->GetGCSafePointManager();
  manager->SetGcFlagAndSafePointTs({{region_->Definition().tenant_id(), kStartTs}}, false);
  const auto writes_before = mono_engine_->writes.load();

  std::atomic<int> snapshots{0};
  pb::store::TxnBatchRollbackResponse concurrent_rollback;
  pb::store::TxnPrewriteResponse delete_prewrite;
  std::function<void()> on_snapshot;
  on_snapshot = [&] {
    const int snapshot = ++snapshots;
    if (snapshot == 2) {
      raw_engine_->after_snapshot = nullptr;
      manager->SetGcFlagAndSafePointTs({{region_->Definition().tenant_id(), kReadTs}}, false);
      pb::store::TxnPrewriteRequest request;
      request.set_primary_lock(region_->Range(false).end_key());
      request.set_start_ts(kStartTs);
      request.set_lock_ttl(kLockTtlMs);
      request.set_txn_size(4);
      request.set_try_one_pc(false);
      auto* mutation = request.add_mutations();
      mutation->set_op(pb::store::Op::Delete);
      mutation->set_key(delete_key);
      delete_prewrite = Call(&StoreServiceImpl::TxnPrewrite, request);
      pb::store::TxnBatchRollbackRequest rollback;
      rollback.set_start_ts(kStartTs);
      rollback.add_keys(keys_[1]);
      concurrent_rollback = Call(&StoreServiceImpl::TxnBatchRollback, rollback);
      raw_engine_->after_snapshot = on_snapshot;
    }
  };
  raw_engine_->after_snapshot = on_snapshot;
  const auto old_limit = FLAGS_stream_message_max_limit_size;
  FLAGS_stream_message_max_limit_size = 1;
  auto resolved = BatchResolve(0);
  FLAGS_stream_message_max_limit_size = old_limit;
  raw_engine_->after_snapshot = nullptr;

  ASSERT_EQ(concurrent_rollback.error().errcode(), pb::error::OK) << concurrent_rollback.ShortDebugString();
  ASSERT_EQ(delete_prewrite.error().errcode(), pb::error::OK) << delete_prewrite.ShortDebugString();
  EXPECT_GE(snapshots.load(), 5);
  EXPECT_EQ(resolved.error().errcode(), pb::error::EILLEGAL_PARAMTETERS) << resolved.ShortDebugString();
  EXPECT_EQ(mono_engine_->writes.load(), writes_before + 2);
  auto dump = Dump();
  ASSERT_EQ(dump.lock_keys_size(), 2);
  EXPECT_EQ(dump.lock_keys(0).key(), keys_[0]);
  EXPECT_EQ(dump.lock_keys(1).key(), delete_key);
  ASSERT_EQ(dump.data_keys_size(), 1);
  EXPECT_EQ(dump.data_keys(0).key(), keys_[0]);
  ASSERT_EQ(dump.write_keys_size(), 1);
  EXPECT_EQ(dump.write_keys(0).key(), keys_[1]);
  EXPECT_EQ(dump.write_values(0).write_info().op(), pb::store::Op::Rollback);
}

TEST_F(TxnOrphanLockBugTest, ReclaimedDeleteCleansOnlyStaleLockAndPreservesSuccessor) {
  ResizeKeys(2);
  for (int mode = 0; mode < 3; ++mode) {
    SCOPED_TRACE(::testing::Message() << "mode=" << mode);
    CleanRegionCFs();
    ASSERT_NO_FATAL_FAILURE(
        PrepareReclaimedDelete(/*remote_primary=*/mode != 0, /*with_committed_sibling=*/true));
    int errcode = pb::error::OK;
    if (mode == 0) {
      pb::store::TxnCommitRequest commit;
      commit.set_start_ts(kStartTs);
      commit.set_commit_ts(kCommitTs);
      for (const auto& key : keys_) commit.add_keys(key);
      errcode = Call(&StoreServiceImpl::TxnCommit, commit).error().errcode();
    } else if (mode == 1) {
      pb::store::TxnResolveLockRequest resolve;
      resolve.set_start_ts(kStartTs);
      resolve.set_commit_ts(kCommitTs);
      for (const auto& key : keys_) resolve.add_keys(key);
      errcode = Call(&StoreServiceImpl::TxnResolveLock, resolve).error().errcode();
    } else {
      errcode = BatchResolve(kCommitTs).error().errcode();
    }
    ASSERT_EQ(errcode, pb::error::OK);
    ASSERT_NO_FATAL_FAILURE(CheckCommittedRows(0));
  }
}

TEST_F(TxnOrphanLockBugTest, FirstDeleteCommitProceedsWhenReclamationCannotBeVerified) {
  for (int mode = 0; mode < 3; ++mode) {
    CleanRegionCFs();
    ResizeKeys(1);
    auto manager = Server::GetInstance().GetStoreMetaManager()->GetGCSafePointManager();
    manager->SetGcFlagAndSafePointTs({{region_->Definition().tenant_id(), kReadTs}}, false);
    ASSERT_NO_FATAL_FAILURE(PrewriteDelete(/*remote_primary=*/mode != 0));
    int errcode = pb::error::OK;
    if (mode == 0) {
      pb::store::TxnCommitRequest commit;
      commit.set_start_ts(kStartTs);
      commit.set_commit_ts(kCommitTs);
      commit.add_keys(keys_.front());
      errcode = Call(&StoreServiceImpl::TxnCommit, commit).error().errcode();
    } else if (mode == 1) {
      pb::store::TxnResolveLockRequest resolve;
      resolve.set_start_ts(kStartTs);
      resolve.set_commit_ts(kCommitTs);
      resolve.add_keys(keys_.front());
      errcode = Call(&StoreServiceImpl::TxnResolveLock, resolve).error().errcode();
    } else {
      errcode = BatchResolve(kCommitTs).error().errcode();
    }
    ASSERT_EQ(errcode, pb::error::OK);
    auto dump = Dump();
    EXPECT_EQ(dump.lock_keys_size(), 0);
    EXPECT_EQ(dump.data_keys_size(), 0);
    ASSERT_EQ(dump.write_keys_size(), 1);
    EXPECT_EQ(dump.write_keys(0).commit_ts(), kCommitTs);
    EXPECT_EQ(dump.write_values(0).write_info().op(), pb::store::Op::Delete);
  }
}

TEST_F(TxnOrphanLockBugTest, RemotePrimaryRejectsUnprovenReclaimedDeleteWithoutWriting) {
  for (int scenario = 0; scenario < 3; ++scenario) {
    SCOPED_TRACE(::testing::Message() << "scenario=" << scenario);
    CleanRegionCFs();
    ResizeKeys(1);
    auto manager = Server::GetInstance().GetStoreMetaManager()->GetGCSafePointManager();
    if (scenario == 0) {
      ASSERT_NO_FATAL_FAILURE(PrewriteDelete(/*remote_primary=*/true));
      pb::common::KeyValue stale_lock;
      stale_lock.set_key(mvcc::Codec::EncodeKey(keys_.front(), Constant::kLockVer));
      ASSERT_TRUE(raw_engine_->Reader()->KvGet(Constant::kTxnLockCF, stale_lock.key(), *stale_lock.mutable_value()).ok());
      pb::store::TxnBatchRollbackRequest rollback;
      rollback.set_start_ts(kStartTs);
      rollback.add_keys(keys_.front());
      ASSERT_EQ(Call(&StoreServiceImpl::TxnBatchRollback, rollback).error().errcode(), pb::error::OK);
      ASSERT_TRUE(raw_engine_->Writer()->KvPut(Constant::kTxnLockCF, stale_lock).ok());
      ASSERT_NO_FATAL_FAILURE(OverwriteAndGc(keys_.front()));
      std::string reclaimed;
      ASSERT_EQ(raw_engine_->Reader()
                    ->KvGet(Constant::kTxnWriteCF, mvcc::Codec::EncodeKey(keys_.front(), kStartTs), reclaimed)
                    .error_code(),
                pb::error::EKEY_NOT_FOUND);
    } else {
      ASSERT_NO_FATAL_FAILURE(PrepareReclaimedDelete(/*remote_primary=*/true));
      if (scenario == 1) {
        pb::common::KeyValue original_data;
        original_data.set_key(mvcc::Codec::EncodeKey(keys_.front(), kStartTs));
        original_data.set_value("original data survives");
        ASSERT_TRUE(raw_engine_->Writer()->KvPut(Constant::kTxnDataCF, original_data).ok());
      } else {
        manager->SetGcFlagAndSafePointTs({{region_->Definition().tenant_id(), kNewCommitTs - 1}}, false);
      }
    }
    const auto before = Dump();
    const auto writes_before = mono_engine_->writes.load();
    auto resolved = BatchResolve(kCommitTs);
    EXPECT_EQ(resolved.error().errcode(), scenario == 0 ? pb::error::EILLEGAL_PARAMTETERS : pb::error::EINTERNAL);
    EXPECT_EQ(mono_engine_->writes.load(), writes_before);
    auto after = Dump();
    EXPECT_EQ(DumpCfContent(after), DumpCfContent(before));
    ASSERT_EQ(after.lock_keys_size(), 1);
    for (const auto& write : after.write_values()) {
      EXPECT_NE(write.write_info().op(), pb::store::Op::Delete);
    }
  }
}

TEST_F(TxnOrphanLockBugTest, RolledBackReclaimedPrimaryCannotAuthorizePendingSibling) {
  ResizeKeys(2);
  for (auto op : {pb::store::Op::Put, pb::store::Op::Delete}) {
    for (bool resolve : {false, true}) {
      for (bool candidate_last : {false, true}) {
        SCOPED_TRACE(::testing::Message() << "op=" << pb::store::Op_Name(op) << " resolve=" << resolve
                                          << " candidate_last=" << candidate_last);
        CleanRegionCFs();
        pb::store::TxnPrewriteRequest prewrite;
        prewrite.set_primary_lock(keys_[0]);
        prewrite.set_start_ts(kStartTs);
        prewrite.set_lock_ttl(kLockTtlMs);
        prewrite.set_txn_size(keys_.size());
        prewrite.set_try_one_pc(false);
        for (const auto& key : keys_) {
          auto* mutation = prewrite.add_mutations();
          mutation->set_op(op);
          mutation->set_key(key);
          if (op == pb::store::Op::Put) mutation->set_value(std::string(512, key.back()));
        }
        auto prewritten = Call(&StoreServiceImpl::TxnPrewrite, prewrite);
        ASSERT_EQ(prewritten.error().errcode(), pb::error::OK) << prewritten.ShortDebugString();
        ASSERT_EQ(prewritten.txn_result_size(), 0) << prewritten.ShortDebugString();

        pb::common::KeyValue stale_primary;
        stale_primary.set_key(mvcc::Codec::EncodeKey(keys_[0], Constant::kLockVer));
        ASSERT_TRUE(
            raw_engine_->Reader()->KvGet(Constant::kTxnLockCF, stale_primary.key(), *stale_primary.mutable_value()).ok());
        pb::store::TxnBatchRollbackRequest rollback;
        rollback.set_start_ts(kStartTs);
        rollback.add_keys(keys_[0]);
        ASSERT_EQ(Call(&StoreServiceImpl::TxnBatchRollback, rollback).error().errcode(), pb::error::OK);
        ASSERT_TRUE(raw_engine_->Writer()->KvPut(Constant::kTxnLockCF, stale_primary).ok());
        ASSERT_NO_FATAL_FAILURE(OverwriteAndGc(keys_[0]));
        std::string reclaimed;
        ASSERT_EQ(raw_engine_->Reader()
                      ->KvGet(Constant::kTxnWriteCF, mvcc::Codec::EncodeKey(keys_[0], kStartTs), reclaimed)
                      .error_code(),
                  pb::error::EKEY_NOT_FOUND);

        const auto before = Dump();
        const auto writes_before = mono_engine_->writes.load();
        const auto& first = candidate_last ? keys_[1] : keys_[0];
        const auto& second = candidate_last ? keys_[0] : keys_[1];
        int errcode = pb::error::OK;
        if (resolve) {
          pb::store::TxnResolveLockRequest request;
          request.set_start_ts(kStartTs);
          request.set_commit_ts(kCommitTs);
          request.add_keys(first);
          request.add_keys(second);
          auto response = Call(&StoreServiceImpl::TxnResolveLock, request);
          errcode = response.error().errcode();
          EXPECT_EQ(response.error().errmsg(), "reclaimed commit lacks exact commit evidence");
        } else {
          pb::store::TxnCommitRequest request;
          request.set_start_ts(kStartTs);
          request.set_commit_ts(kCommitTs);
          request.add_keys(first);
          request.add_keys(second);
          auto response = Call(&StoreServiceImpl::TxnCommit, request);
          errcode = response.error().errcode();
          EXPECT_EQ(response.error().errmsg(), "reclaimed commit lacks exact commit evidence");
        }
        EXPECT_EQ(errcode, pb::error::EILLEGAL_PARAMTETERS);
        EXPECT_EQ(mono_engine_->writes.load(), writes_before);
        EXPECT_EQ(DumpCfContent(Dump()), DumpCfContent(before));
      }
    }
  }
}

TEST_F(TxnOrphanLockBugTest, ResolveMissingDecisionWithoutSuccessorVetoesPendingSibling) {
  ResizeKeys(2);
  ASSERT_NO_FATAL_FAILURE(Prewrite());
  ASSERT_TRUE(raw_engine_->Writer()
                  ->KvDelete(Constant::kTxnLockCF, mvcc::Codec::EncodeKey(keys_[0], Constant::kLockVer))
                  .ok());
  ASSERT_TRUE(
      raw_engine_->Writer()->KvDelete(Constant::kTxnDataCF, mvcc::Codec::EncodeKey(keys_[0], kStartTs)).ok());
  auto manager = Server::GetInstance().GetStoreMetaManager()->GetGCSafePointManager();
  manager->SetGcFlagAndSafePointTs({{region_->Definition().tenant_id(), kReadTs}}, false);
  const auto before = Dump();
  const auto writes_before = mono_engine_->writes.load();

  for (bool missing_last : {false, true}) {
    SCOPED_TRACE(::testing::Message() << "missing_last=" << missing_last);
    pb::store::TxnResolveLockRequest resolve;
    resolve.set_start_ts(kStartTs);
    resolve.set_commit_ts(0);
    resolve.add_keys(keys_[missing_last ? 1 : 0]);
    resolve.add_keys(keys_[missing_last ? 0 : 1]);
    auto response = Call(&StoreServiceImpl::TxnResolveLock, resolve);
    EXPECT_EQ(response.error().errcode(), pb::error::EILLEGAL_PARAMTETERS) << response.ShortDebugString();
    EXPECT_EQ(response.error().errmsg(), "rollback decision may have been reclaimed by GC");
    EXPECT_EQ(mono_engine_->writes.load(), writes_before);
    EXPECT_EQ(DumpCfContent(Dump()), DumpCfContent(before));
  }

  pb::store::WriteInfo rollback;
  rollback.set_start_ts(kStartTs);
  rollback.set_op(pb::store::Op::Rollback);
  pb::common::KeyValue rollback_kv;
  rollback_kv.set_key(mvcc::Codec::EncodeKey(keys_[0], kStartTs));
  rollback_kv.set_value(rollback.SerializeAsString());
  ASSERT_TRUE(raw_engine_->Writer()->KvPut(Constant::kTxnWriteCF, rollback_kv).ok());
  pb::store::TxnResolveLockRequest resolve;
  resolve.set_start_ts(kStartTs);
  resolve.set_commit_ts(0);
  resolve.add_keys(keys_[1]);
  resolve.add_keys(keys_[0]);
  auto resolved = Call(&StoreServiceImpl::TxnResolveLock, resolve);
  ASSERT_EQ(resolved.error().errcode(), pb::error::OK) << resolved.ShortDebugString();
  auto dump = Dump();
  EXPECT_EQ(dump.lock_keys_size(), 0);
  EXPECT_EQ(dump.data_keys_size(), 0);
  ASSERT_EQ(dump.write_keys_size(), 2);
  for (const auto& write : dump.write_values()) EXPECT_EQ(write.write_info().op(), pb::store::Op::Rollback);
}

TEST_F(TxnOrphanLockBugTest, SecondaryRollbackMissingPrimaryBelowSafePointDoesNotManufactureRollback) {
  ResizeKeys(2);
  ASSERT_NO_FATAL_FAILURE(Prewrite());
  ASSERT_TRUE(raw_engine_->Writer()
                  ->KvDelete(Constant::kTxnLockCF, mvcc::Codec::EncodeKey(keys_[0], Constant::kLockVer))
                  .ok());
  ASSERT_TRUE(
      raw_engine_->Writer()->KvDelete(Constant::kTxnDataCF, mvcc::Codec::EncodeKey(keys_[0], kStartTs)).ok());
  auto manager = Server::GetInstance().GetStoreMetaManager()->GetGCSafePointManager();
  manager->SetGcFlagAndSafePointTs({{region_->Definition().tenant_id(), kReadTs}}, false);
  const auto before = Dump();
  const auto writes_before = mono_engine_->writes.load();
  pb::store::TxnBatchRollbackRequest rollback;
  rollback.set_start_ts(kStartTs);
  rollback.add_keys(keys_[1]);
  auto response = Call(&StoreServiceImpl::TxnBatchRollback, rollback);
  EXPECT_EQ(response.error().errcode(), pb::error::EILLEGAL_PARAMTETERS) << response.ShortDebugString();
  EXPECT_EQ(response.error().errmsg(), "rollback decision may have been reclaimed by GC");
  EXPECT_EQ(mono_engine_->writes.load(), writes_before);
  EXPECT_EQ(DumpCfContent(Dump()), DumpCfContent(before));
}

TEST_F(TxnOrphanLockBugTest, BatchRollbackPrevalidationSeesCandidateLockDisappear) {
  ResizeKeys(2);
  ASSERT_NO_FATAL_FAILURE(Prewrite(false, false, /*remote_primary=*/true));
  auto manager = Server::GetInstance().GetStoreMetaManager()->GetGCSafePointManager();
  manager->SetGcFlagAndSafePointTs({{region_->Definition().tenant_id(), kReadTs}}, false);
  std::atomic<int> snapshots{0};
  raw_engine_->after_snapshot = [&] {
    if (++snapshots != 1) return;
    ASSERT_TRUE(raw_engine_->Writer()
                    ->KvDelete(Constant::kTxnLockCF, mvcc::Codec::EncodeKey(keys_[0], Constant::kLockVer))
                    .ok());
    ASSERT_TRUE(
        raw_engine_->Writer()->KvDelete(Constant::kTxnDataCF, mvcc::Codec::EncodeKey(keys_[0], kStartTs)).ok());
  };
  const auto writes_before = mono_engine_->writes.load();
  auto response = BatchResolve(0);
  raw_engine_->after_snapshot = nullptr;
  EXPECT_EQ(response.error().errcode(), pb::error::EILLEGAL_PARAMTETERS) << response.ShortDebugString();
  EXPECT_EQ(mono_engine_->writes.load(), writes_before);
  auto dump = Dump();
  ASSERT_EQ(dump.lock_keys_size(), 1);
  EXPECT_EQ(dump.lock_keys(0).key(), keys_[1]);
  ASSERT_EQ(dump.data_keys_size(), 1);
  EXPECT_EQ(dump.data_keys(0).key(), keys_[1]);
  EXPECT_EQ(dump.write_keys_size(), 0);
}

TEST_F(TxnOrphanLockBugTest, CommittedDeleteGcStalePrimaryLockFailsExpiredRollback) {
  ResizeKeys(2);
  pb::store::TxnPrewriteRequest prewrite;
  prewrite.set_primary_lock(keys_[0]);
  prewrite.set_start_ts(kStartTs);
  prewrite.set_lock_ttl(kLockTtlMs);
  prewrite.set_txn_size(keys_.size());
  prewrite.set_try_one_pc(false);
  auto* primary = prewrite.add_mutations();
  primary->set_op(pb::store::Op::Delete);
  primary->set_key(keys_[0]);
  auto* secondary = prewrite.add_mutations();
  secondary->set_op(pb::store::Op::Put);
  secondary->set_key(keys_[1]);
  secondary->set_value(std::string(512, keys_[1].back()));
  auto prewritten = Call(&StoreServiceImpl::TxnPrewrite, prewrite);
  ASSERT_EQ(prewritten.error().errcode(), pb::error::OK) << prewritten.ShortDebugString();
  ASSERT_EQ(prewritten.txn_result_size(), 0) << prewritten.ShortDebugString();

  pb::common::KeyValue stale_primary;
  stale_primary.set_key(mvcc::Codec::EncodeKey(keys_[0], Constant::kLockVer));
  ASSERT_TRUE(
      raw_engine_->Reader()->KvGet(Constant::kTxnLockCF, stale_primary.key(), *stale_primary.mutable_value()).ok());
  pb::store::TxnCommitRequest commit;
  commit.set_start_ts(kStartTs);
  commit.set_commit_ts(kCommitTs);
  commit.add_keys(keys_[0]);
  auto committed = Call(&StoreServiceImpl::TxnCommit, commit);
  ASSERT_EQ(committed.error().errcode(), pb::error::OK) << committed.ShortDebugString();
  ASSERT_TRUE(raw_engine_->Writer()->KvPut(Constant::kTxnLockCF, stale_primary).ok());
  ASSERT_NO_FATAL_FAILURE(RunGc());
  std::string reclaimed;
  ASSERT_EQ(raw_engine_->Reader()
                ->KvGet(Constant::kTxnWriteCF, mvcc::Codec::EncodeKey(keys_[0], kCommitTs), reclaimed)
                .error_code(),
            pb::error::EKEY_NOT_FOUND);

  const auto before = Dump();
  const auto writes_before = mono_engine_->writes.load();
  auto status = CheckExpiredPrimary();
  EXPECT_EQ(status.error().errcode(), pb::error::EILLEGAL_PARAMTETERS) << status.ShortDebugString();
  EXPECT_EQ(status.error().errmsg(), "rollback decision may have been reclaimed by GC");
  EXPECT_EQ(mono_engine_->writes.load(), writes_before);
  const auto after = Dump();
  EXPECT_EQ(DumpCfContent(after), DumpCfContent(before));
  ASSERT_EQ(after.lock_keys_size(), 2);
  ASSERT_EQ(after.data_keys_size(), 1);
  EXPECT_EQ(after.data_values(0).value(), std::string(512, keys_[1].back()));
  for (const auto& write : after.write_values()) EXPECT_NE(write.write_info().op(), pb::store::Op::Rollback);
}

TEST_F(TxnOrphanLockBugTest, AsyncSecondaryDeleteGcVetoesExpiredPrimaryRollback) {
  ResizeKeys(2);
  pb::store::TxnPrewriteRequest prewrite;
  prewrite.set_primary_lock(keys_[0]);
  prewrite.set_start_ts(kStartTs);
  prewrite.set_lock_ttl(kLockTtlMs);
  prewrite.set_txn_size(keys_.size());
  prewrite.set_use_async_commit(true);
  prewrite.set_min_commit_ts(kStartTs + 10);
  prewrite.add_secondaries(keys_[1]);
  auto* primary = prewrite.add_mutations();
  primary->set_op(pb::store::Op::Put);
  primary->set_key(keys_[0]);
  primary->set_value(std::string(512, keys_[0].back()));
  auto* secondary = prewrite.add_mutations();
  secondary->set_op(pb::store::Op::Delete);
  secondary->set_key(keys_[1]);
  auto prewritten = Call(&StoreServiceImpl::TxnPrewrite, prewrite);
  ASSERT_EQ(prewritten.error().errcode(), pb::error::OK) << prewritten.ShortDebugString();
  ASSERT_EQ(prewritten.txn_result_size(), 0) << prewritten.ShortDebugString();

  pb::store::TxnCommitRequest commit;
  commit.set_start_ts(kStartTs);
  commit.set_commit_ts(kCommitTs);
  commit.add_keys(keys_[1]);
  auto committed = Call(&StoreServiceImpl::TxnCommit, commit);
  ASSERT_EQ(committed.error().errcode(), pb::error::OK) << committed.ShortDebugString();
  ASSERT_NO_FATAL_FAILURE(RunGc());
  std::string reclaimed;
  ASSERT_EQ(raw_engine_->Reader()
                ->KvGet(Constant::kTxnWriteCF, mvcc::Codec::EncodeKey(keys_[1], kCommitTs), reclaimed)
                .error_code(),
            pb::error::EKEY_NOT_FOUND);

  const auto before = Dump();
  const auto writes_before = mono_engine_->writes.load();
  pb::store::TxnCheckTxnStatusRequest check;
  check.set_primary_key(keys_[0]);
  check.set_lock_ts(kStartTs);
  check.set_caller_start_ts(kReadTs);
  check.set_current_ts(kReadTs);
  check.set_force_sync_commit(true);
  check.set_rollback_if_not_exist(true);
  auto status = Call(&StoreServiceImpl::TxnCheckTxnStatus, check);
  EXPECT_EQ(status.error().errcode(), pb::error::EILLEGAL_PARAMTETERS) << status.ShortDebugString();
  EXPECT_EQ(status.error().errmsg(), "rollback decision may have been reclaimed by GC");
  EXPECT_EQ(mono_engine_->writes.load(), writes_before);
  EXPECT_EQ(DumpCfContent(Dump()), DumpCfContent(before));
}

TEST_F(TxnOrphanLockBugTest, AsyncSecondaryDeleteGcReplacedByMatchingLockVetoesEveryRollback) {
  ResizeKeys(2);
  pb::store::TxnPrewriteRequest prewrite;
  prewrite.set_primary_lock(keys_[0]);
  prewrite.set_start_ts(kStartTs);
  prewrite.set_lock_ttl(kLockTtlMs);
  prewrite.set_txn_size(keys_.size());
  prewrite.set_use_async_commit(true);
  prewrite.set_min_commit_ts(kStartTs + 10);
  prewrite.add_secondaries(keys_[1]);
  auto* primary = prewrite.add_mutations();
  primary->set_op(pb::store::Op::Put);
  primary->set_key(keys_[0]);
  primary->set_value(std::string(512, keys_[0].back()));
  auto* secondary = prewrite.add_mutations();
  secondary->set_op(pb::store::Op::Delete);
  secondary->set_key(keys_[1]);
  auto prewritten = Call(&StoreServiceImpl::TxnPrewrite, prewrite);
  ASSERT_EQ(prewritten.error().errcode(), pb::error::OK) << prewritten.ShortDebugString();
  ASSERT_EQ(prewritten.txn_result_size(), 0) << prewritten.ShortDebugString();

  pb::store::TxnCommitRequest commit;
  commit.set_start_ts(kStartTs);
  commit.set_commit_ts(kCommitTs);
  commit.add_keys(keys_[1]);
  auto committed = Call(&StoreServiceImpl::TxnCommit, commit);
  ASSERT_EQ(committed.error().errcode(), pb::error::OK) << committed.ShortDebugString();
  ASSERT_NO_FATAL_FAILURE(RunGc());
  std::string reclaimed;
  ASSERT_EQ(raw_engine_->Reader()
                ->KvGet(Constant::kTxnWriteCF, mvcc::Codec::EncodeKey(keys_[1], kCommitTs), reclaimed)
                .error_code(),
            pb::error::EKEY_NOT_FOUND);

  // A same-start pure lock is not the missing mutation lock and cannot prove
  // that the reclaimed Delete was rolled back rather than committed.
  pb::store::LockInfo replacement;
  replacement.set_key(keys_[1]);
  replacement.set_primary_lock(keys_[0]);
  replacement.set_lock_ts(kStartTs);
  replacement.set_lock_type(pb::store::Op::Lock);
  replacement.set_lock_ttl(kLockTtlMs);
  pb::common::KeyValue replacement_kv;
  replacement_kv.set_key(mvcc::Codec::EncodeKey(keys_[1], Constant::kLockVer));
  replacement_kv.set_value(replacement.SerializeAsString());
  ASSERT_TRUE(raw_engine_->Writer()->KvPut(Constant::kTxnLockCF, replacement_kv).ok());

  const auto before = Dump();
  ASSERT_EQ(before.lock_keys_size(), 2);
  ASSERT_EQ(before.data_keys_size(), 1);
  ASSERT_EQ(before.write_keys_size(), 0);
  const auto writes_before = mono_engine_->writes.load();
  auto expect_rejected = [&](const auto& response) {
    EXPECT_EQ(response.error().errcode(), pb::error::EILLEGAL_PARAMTETERS) << response.ShortDebugString();
    EXPECT_EQ(mono_engine_->writes.load(), writes_before);
    EXPECT_EQ(DumpCfContent(Dump()), DumpCfContent(before));
  };

  pb::store::TxnResolveLockRequest resolve;
  resolve.set_start_ts(kStartTs);
  resolve.set_commit_ts(0);
  resolve.add_keys(keys_[0]);
  expect_rejected(Call(&StoreServiceImpl::TxnResolveLock, resolve));

  pb::store::TxnBatchRollbackRequest rollback;
  rollback.set_start_ts(kStartTs);
  rollback.add_keys(keys_[0]);
  expect_rejected(Call(&StoreServiceImpl::TxnBatchRollback, rollback));

  for (bool paged : {false, true}) {
    SCOPED_TRACE(::testing::Message() << "paged=" << paged);
    const auto old_limit = FLAGS_stream_message_max_limit_size;
    FLAGS_stream_message_max_limit_size = paged ? 1 : 100;
    auto response = BatchResolve(0);
    FLAGS_stream_message_max_limit_size = old_limit;
    expect_rejected(response);
  }

  pb::store::TxnCheckTxnStatusRequest check;
  check.set_primary_key(keys_[0]);
  check.set_lock_ts(kStartTs);
  check.set_caller_start_ts(kReadTs);
  check.set_current_ts(kReadTs);
  check.set_force_sync_commit(true);
  check.set_rollback_if_not_exist(true);
  expect_rejected(Call(&StoreServiceImpl::TxnCheckTxnStatus, check));
}

TEST_F(TxnOrphanLockBugTest, ExpiredReclaimedAsyncPrimaryReturnsSecondaryCommitEvidence) {
  ResizeKeys(2);
  auto prewrite = MakeAsyncPrewrite(keys_);
  auto prewritten = Call(&StoreServiceImpl::TxnPrewrite, prewrite);
  ASSERT_EQ(prewritten.error().errcode(), pb::error::OK) << prewritten.ShortDebugString();
  ASSERT_EQ(prewritten.txn_result_size(), 0);

  pb::store::TxnCommitRequest commit;
  commit.set_start_ts(kStartTs);
  commit.set_commit_ts(kCommitTs);
  commit.add_keys(keys_[1]);
  auto committed = Call(&StoreServiceImpl::TxnCommit, commit);
  ASSERT_EQ(committed.error().errcode(), pb::error::OK) << committed.ShortDebugString();
  ASSERT_EQ(committed.txn_result().ByteSizeLong(), 0);

  // The primary's decision and prewrite data have been reclaimed, while its
  // stale lock and an exact committed secondary still survive.
  ASSERT_TRUE(
      raw_engine_->Writer()->KvDelete(Constant::kTxnDataCF, mvcc::Codec::EncodeKey(keys_[0], kStartTs)).ok());
  ASSERT_NO_FATAL_FAILURE(OverwriteAndGc(keys_[0]));
  ASSERT_EQ(Dump().lock_keys_size(), 1);

  pb::store::TxnCheckTxnStatusRequest check;
  check.set_primary_key(keys_[0]);
  check.set_lock_ts(kStartTs);
  check.set_caller_start_ts(kReadTs);
  check.set_current_ts(kReadTs);
  check.set_force_sync_commit(true);
  check.set_rollback_if_not_exist(true);
  auto status = Call(&StoreServiceImpl::TxnCheckTxnStatus, check);
  ASSERT_EQ(status.error().errcode(), pb::error::OK) << status.ShortDebugString();
  EXPECT_EQ(status.commit_ts(), kCommitTs);
  EXPECT_EQ(status.action(), pb::store::Action::LockNotExistDoNothing);
  EXPECT_EQ(status.lock_ttl(), 0);
  EXPECT_FALSE(status.txn_result().has_locked());

  auto dump = Dump();
  EXPECT_EQ(dump.lock_keys_size(), 0);
  ASSERT_EQ(dump.write_keys_size(), 2);
  for (const auto& write : dump.write_values()) {
    EXPECT_NE(write.write_info().op(), pb::store::Op::Rollback);
  }
  bool found_secondary_commit = false;
  bool found_primary_successor = false;
  for (int i = 0; i < dump.write_keys_size(); ++i) {
    if (dump.write_keys(i).key() == keys_[1]) {
      found_secondary_commit = true;
      EXPECT_EQ(dump.write_keys(i).commit_ts(), kCommitTs);
      EXPECT_EQ(dump.write_values(i).write_info().start_ts(), kStartTs);
      EXPECT_EQ(dump.write_values(i).write_info().op(), pb::store::Op::Put);
    } else {
      ASSERT_EQ(dump.write_keys(i).key(), keys_[0]);
      found_primary_successor = true;
      EXPECT_EQ(dump.write_keys(i).commit_ts(), kNewCommitTs);
      EXPECT_EQ(dump.write_values(i).write_info().start_ts(), kNewStartTs);
    }
  }
  EXPECT_TRUE(found_secondary_commit);
  EXPECT_TRUE(found_primary_successor);
}

TEST_F(TxnOrphanLockBugTest, ExpiredPendingNonInlinePutBelowSafePointStillRollsBack) {
  ResizeKeys(1);
  ASSERT_NO_FATAL_FAILURE(Prewrite());
  auto manager = Server::GetInstance().GetStoreMetaManager()->GetGCSafePointManager();
  manager->SetGcFlagAndSafePointTs({{region_->Definition().tenant_id(), kReadTs}}, false);
  auto status = CheckExpiredPrimary();
  ASSERT_EQ(status.error().errcode(), pb::error::OK) << status.ShortDebugString();
  EXPECT_EQ(status.action(), pb::store::Action::TTLExpireRollback);
  auto dump = Dump();
  EXPECT_EQ(dump.lock_keys_size(), 0);
  EXPECT_EQ(dump.data_keys_size(), 0);
  ASSERT_EQ(dump.write_keys_size(), 1);
  EXPECT_EQ(dump.write_values(0).write_info().op(), pb::store::Op::Rollback);
}

TEST_F(TxnOrphanLockBugTest, HotReplacementLockCannotHideCommittedOrAmbiguousRollback) {
  ResizeKeys(1);
  for (bool committed : {false, true}) {
    SCOPED_TRACE(::testing::Message() << "committed=" << committed);
    CleanRegionCFs();
    pb::store::LockInfo replacement;
    replacement.set_key(keys_[0]);
    replacement.set_primary_lock(keys_[0]);
    replacement.set_lock_ts(kNewStartTs);
    replacement.set_lock_type(pb::store::Op::Lock);
    pb::common::KeyValue lock_kv;
    lock_kv.set_key(mvcc::Codec::EncodeKey(keys_[0], Constant::kLockVer));
    lock_kv.set_value(replacement.SerializeAsString());
    ASSERT_TRUE(raw_engine_->Writer()->KvPut(Constant::kTxnLockCF, lock_kv).ok());
    if (committed) {
      pb::store::WriteInfo write;
      write.set_start_ts(kStartTs);
      write.set_op(pb::store::Op::Put);
      write.set_short_value("committed");
      pb::common::KeyValue write_kv;
      write_kv.set_key(mvcc::Codec::EncodeKey(keys_[0], kCommitTs));
      write_kv.set_value(write.SerializeAsString());
      ASSERT_TRUE(raw_engine_->Writer()->KvPut(Constant::kTxnWriteCF, write_kv).ok());
    }
    auto manager = Server::GetInstance().GetStoreMetaManager()->GetGCSafePointManager();
    manager->SetGcFlagAndSafePointTs({{region_->Definition().tenant_id(), kReadTs}}, false);
    const auto before = Dump();
    const auto writes_before = mono_engine_->writes.load();

    pb::store::TxnBatchRollbackRequest batch;
    batch.set_start_ts(kStartTs);
    batch.add_keys(keys_[0]);
    auto batch_response = Call(&StoreServiceImpl::TxnBatchRollback, batch);
    EXPECT_EQ(batch_response.error().errcode(), pb::error::EILLEGAL_PARAMTETERS) << batch_response.ShortDebugString();
    EXPECT_EQ(batch_response.error().errmsg(),
              committed ? "cannot rollback already committed transaction" : "rollback decision may have been reclaimed by GC");

    pb::store::TxnPessimisticRollbackRequest pessimistic;
    pessimistic.set_start_ts(kStartTs);
    pessimistic.set_for_update_ts(kStartTs + 1);
    pessimistic.add_keys(keys_[0]);
    auto pessimistic_response = Call(&StoreServiceImpl::TxnPessimisticRollback, pessimistic);
    EXPECT_EQ(pessimistic_response.error().errcode(), pb::error::EILLEGAL_PARAMTETERS)
        << pessimistic_response.ShortDebugString();
    EXPECT_EQ(pessimistic_response.error().errmsg(),
              committed ? "cannot rollback already committed transaction" : "rollback decision may have been reclaimed by GC");
    EXPECT_EQ(mono_engine_->writes.load(), writes_before);
    EXPECT_EQ(DumpCfContent(Dump()), DumpCfContent(before));
  }
}

TEST_F(TxnOrphanLockBugTest, PessimisticCommitIgnoresWriteOlderThanCommitTs) {
  ResizeKeys(1);
  for (auto op : {pb::store::Op::Put, pb::store::Op::Delete}) {
    for (bool resolve : {false, true}) {
      SCOPED_TRACE(::testing::Message() << "op=" << pb::store::Op_Name(op) << " resolve=" << resolve);
      CleanRegionCFs();
      constexpr int64_t kForUpdateTs = kStartTs + 20;
      pb::store::TxnPessimisticLockRequest acquire;
      acquire.set_primary_lock(keys_[0]);
      acquire.set_start_ts(kStartTs);
      acquire.set_lock_ttl(kLockTtlMs);
      acquire.set_for_update_ts(kForUpdateTs);
      auto* lock = acquire.add_mutations();
      lock->set_op(pb::store::Op::Lock);
      lock->set_key(keys_[0]);
      auto acquired = Call(&StoreServiceImpl::TxnPessimisticLock, acquire);
      ASSERT_EQ(acquired.error().errcode(), pb::error::OK) << acquired.ShortDebugString();
      ASSERT_EQ(acquired.txn_result_size(), 0) << acquired.ShortDebugString();

      pb::store::TxnPrewriteRequest prewrite;
      prewrite.set_primary_lock(keys_[0]);
      prewrite.set_start_ts(kStartTs);
      prewrite.set_lock_ttl(kLockTtlMs);
      prewrite.set_txn_size(1);
      prewrite.set_try_one_pc(false);
      prewrite.add_pessimistic_checks(pb::store::TxnPrewriteRequest::DO_PESSIMISTIC_CHECK);
      auto* check = prewrite.add_for_update_ts_checks();
      check->set_index(0);
      check->set_expected_for_update_ts(kForUpdateTs);
      auto* mutation = prewrite.add_mutations();
      mutation->set_op(op);
      mutation->set_key(keys_[0]);
      if (op == pb::store::Op::Put) mutation->set_value(std::string(512, keys_[0].back()));
      auto prewritten = Call(&StoreServiceImpl::TxnPrewrite, prewrite);
      ASSERT_EQ(prewritten.error().errcode(), pb::error::OK) << prewritten.ShortDebugString();
      ASSERT_EQ(prewritten.txn_result_size(), 0) << prewritten.ShortDebugString();

      // T2 started after T1 and committed before T1's requested commit_ts. It
      // is a write conflict for prewrite, but not a successor of this commit.
      pb::store::WriteInfo older;
      older.set_start_ts(kStartTs + 5);
      older.set_op(pb::store::Op::Put);
      older.set_short_value("older");
      pb::common::KeyValue older_kv;
      older_kv.set_key(mvcc::Codec::EncodeKey(keys_[0], kStartTs + 10));
      older_kv.set_value(older.SerializeAsString());
      ASSERT_TRUE(raw_engine_->Writer()->KvPut(Constant::kTxnWriteCF, older_kv).ok());
      auto manager = Server::GetInstance().GetStoreMetaManager()->GetGCSafePointManager();
      manager->SetGcFlagAndSafePointTs({{region_->Definition().tenant_id(), kReadTs}}, false);

      int errcode = pb::error::OK;
      if (resolve) {
        pb::store::TxnResolveLockRequest request;
        request.set_start_ts(kStartTs);
        request.set_commit_ts(kCommitTs);
        request.add_keys(keys_[0]);
        errcode = Call(&StoreServiceImpl::TxnResolveLock, request).error().errcode();
      } else {
        pb::store::TxnCommitRequest request;
        request.set_start_ts(kStartTs);
        request.set_commit_ts(kCommitTs);
        request.add_keys(keys_[0]);
        errcode = Call(&StoreServiceImpl::TxnCommit, request).error().errcode();
      }
      ASSERT_EQ(errcode, pb::error::OK);
      auto dump = Dump();
      EXPECT_EQ(dump.lock_keys_size(), 0);
      ASSERT_EQ(dump.write_keys_size(), 2);
      EXPECT_EQ(dump.write_keys(0).commit_ts(), kCommitTs);
      EXPECT_EQ(dump.write_keys(1).commit_ts(), kStartTs + 10);
      EXPECT_EQ(dump.write_values(0).write_info().op(), op);
      auto scan = Scan();
      ASSERT_EQ(scan.error().errcode(), pb::error::OK);
      ASSERT_EQ(scan.kvs_size(), op == pb::store::Op::Put ? 1 : 0);
      if (op == pb::store::Op::Put) EXPECT_EQ(scan.kvs(0).value(), std::string(512, keys_[0].back()));
    }
  }
}

TEST_F(TxnOrphanLockBugTest, RollbackResolveWithCommitEvidencePreservesPendingPessimisticWrites) {
  for (bool paged : {false, true}) {
    SCOPED_TRACE(::testing::Message() << "paged=" << paged);
    CleanRegionCFs();
    ResizeKeys(3);
    ASSERT_NO_FATAL_FAILURE(Prewrite(/*inline_secondaries=*/false, /*pessimistic=*/true));

    pb::common::KeyValue stale_primary;
    stale_primary.set_key(mvcc::Codec::EncodeKey(keys_[0], Constant::kLockVer));
    ASSERT_TRUE(
        raw_engine_->Reader()->KvGet(Constant::kTxnLockCF, stale_primary.key(), *stale_primary.mutable_value()).ok());
    pb::store::TxnCommitRequest commit;
    commit.set_start_ts(kStartTs);
    commit.set_commit_ts(kCommitTs);
    commit.add_keys(keys_[0]);
    auto committed = Call(&StoreServiceImpl::TxnCommit, commit);
    ASSERT_EQ(committed.error().errcode(), pb::error::OK) << committed.ShortDebugString();
    ASSERT_TRUE(raw_engine_->Writer()->KvPut(Constant::kTxnLockCF, stale_primary).ok());

    // These writes are newer than the pending transaction but older than its
    // final commit_ts. They do not prove that the pending values were reclaimed.
    for (int i = 1; i < 3; ++i) {
      pb::store::WriteInfo older;
      older.set_start_ts(kStartTs + 5);
      older.set_op(pb::store::Op::Put);
      older.set_short_value("older transaction");
      pb::common::KeyValue write;
      write.set_key(mvcc::Codec::EncodeKey(keys_[i], kStartTs + 10));
      write.set_value(older.SerializeAsString());
      ASSERT_TRUE(raw_engine_->Writer()->KvPut(Constant::kTxnWriteCF, write).ok());
    }
    auto manager = Server::GetInstance().GetStoreMetaManager()->GetGCSafePointManager();
    manager->SetGcFlagAndSafePointTs({{region_->Definition().tenant_id(), kReadTs}}, false);

    auto resolve = [&](int64_t commit_ts) {
      if (paged) {
        const auto old_limit = FLAGS_stream_message_max_limit_size;
        FLAGS_stream_message_max_limit_size = 1;
        auto response = BatchResolve(commit_ts);
        FLAGS_stream_message_max_limit_size = old_limit;
        return response;
      }
      pb::store::TxnResolveLockRequest request;
      request.set_start_ts(kStartTs);
      request.set_commit_ts(commit_ts);
      for (const auto& key : keys_) request.add_keys(key);
      return Call(&StoreServiceImpl::TxnResolveLock, request);
    };

    const auto before = Dump();
    const auto writes_before = mono_engine_->writes.load();
    auto rejected = resolve(0);
    EXPECT_EQ(rejected.error().errcode(), pb::error::EINTERNAL) << rejected.ShortDebugString();
    EXPECT_EQ(mono_engine_->writes.load(), writes_before);
    EXPECT_EQ(DumpCfContent(Dump()), DumpCfContent(before));

    // Failing closed must not turn the pending writes into an implicit rollback.
    // A later commit-style resolution can still commit them at the newer TSO.
    auto resolved = resolve(kCommitTs);
    ASSERT_EQ(resolved.error().errcode(), pb::error::OK) << resolved.ShortDebugString();
    ASSERT_EQ(resolved.txn_result().ByteSizeLong(), 0);
    auto dump = Dump();
    EXPECT_EQ(dump.lock_keys_size(), 0);
    EXPECT_EQ(dump.data_keys_size(), 3);
    ASSERT_EQ(dump.write_keys_size(), 5);
    int committed_writes = 0;
    int older_writes = 0;
    for (int i = 0; i < dump.write_keys_size(); ++i) {
      EXPECT_NE(dump.write_values(i).write_info().op(), pb::store::Op::Rollback);
      if (dump.write_keys(i).commit_ts() == kCommitTs) {
        ++committed_writes;
        EXPECT_EQ(dump.write_values(i).write_info().start_ts(), kStartTs);
      } else {
        ++older_writes;
        EXPECT_EQ(dump.write_keys(i).commit_ts(), kStartTs + 10);
        EXPECT_EQ(dump.write_values(i).write_info().short_value(), "older transaction");
      }
    }
    EXPECT_EQ(committed_writes, 3);
    EXPECT_EQ(older_writes, 2);
  }
}

TEST_F(TxnOrphanLockBugTest, RollbackResolveRejectsUnverifiedSuccessorWithoutMutation) {
  for (bool original_data_present : {false, true}) {
    SCOPED_TRACE(::testing::Message() << "original_data_present=" << original_data_present);
    CleanRegionCFs();
    ResizeKeys(2);
    ASSERT_NO_FATAL_FAILURE(Prewrite());
    pb::common::KeyValue stale_primary;
    stale_primary.set_key(mvcc::Codec::EncodeKey(keys_[0], Constant::kLockVer));
    ASSERT_TRUE(
        raw_engine_->Reader()->KvGet(Constant::kTxnLockCF, stale_primary.key(), *stale_primary.mutable_value()).ok());
    pb::store::TxnCommitRequest commit;
    commit.set_start_ts(kStartTs);
    commit.set_commit_ts(kCommitTs);
    commit.add_keys(keys_[0]);
    auto committed = Call(&StoreServiceImpl::TxnCommit, commit);
    ASSERT_EQ(committed.error().errcode(), pb::error::OK) << committed.ShortDebugString();
    ASSERT_TRUE(raw_engine_->Writer()->KvPut(Constant::kTxnLockCF, stale_primary).ok());

    pb::store::WriteInfo successor;
    successor.set_start_ts(kNewStartTs);
    successor.set_op(pb::store::Op::Put);
    successor.set_short_value("successor");
    pb::common::KeyValue successor_write;
    successor_write.set_key(mvcc::Codec::EncodeKey(keys_[1], kNewCommitTs));
    successor_write.set_value(successor.SerializeAsString());
    ASSERT_TRUE(raw_engine_->Writer()->KvPut(Constant::kTxnWriteCF, successor_write).ok());
    if (!original_data_present) {
      ASSERT_TRUE(raw_engine_->Writer()
                      ->KvDelete(Constant::kTxnDataCF, mvcc::Codec::EncodeKey(keys_[1], kStartTs))
                      .ok());
    }
    auto manager = Server::GetInstance().GetStoreMetaManager()->GetGCSafePointManager();
    manager->SetGcFlagAndSafePointTs(
        {{region_->Definition().tenant_id(), original_data_present ? kReadTs : kNewCommitTs - 1}}, false);

    const auto before = Dump();
    const auto writes_before = mono_engine_->writes.load();
    pb::store::TxnResolveLockRequest resolve;
    resolve.set_start_ts(kStartTs);
    resolve.set_commit_ts(0);
    for (const auto& key : keys_) resolve.add_keys(key);
    auto rejected = Call(&StoreServiceImpl::TxnResolveLock, resolve);
    EXPECT_EQ(rejected.error().errcode(), pb::error::EINTERNAL) << rejected.ShortDebugString();
    EXPECT_EQ(mono_engine_->writes.load(), writes_before);
    EXPECT_EQ(DumpCfContent(Dump()), DumpCfContent(before));

    const auto old_limit = FLAGS_stream_message_max_limit_size;
    FLAGS_stream_message_max_limit_size = 1;
    auto paged = BatchResolve(0);
    FLAGS_stream_message_max_limit_size = old_limit;
    EXPECT_EQ(paged.error().errcode(), pb::error::EINTERNAL) << paged.ShortDebugString();
    EXPECT_EQ(mono_engine_->writes.load(), writes_before);
    EXPECT_EQ(DumpCfContent(Dump()), DumpCfContent(before));
  }
}

TEST_F(TxnOrphanLockBugTest, DirectCommitAndResolveRejectDifferentStartAtSameCommitTs) {
  ResizeKeys(1);
  constexpr int64_t kBoundaryCommitTs = kStartTs + 1;
  constexpr int64_t kOtherStartTs = kStartTs - 1;
  for (auto op : {pb::store::Op::Put, pb::store::Op::Delete}) {
    for (bool use_resolve : {false, true}) {
      SCOPED_TRACE(::testing::Message() << "op=" << pb::store::Op_Name(op) << " use_resolve=" << use_resolve);
      CleanRegionCFs();
      if (op == pb::store::Op::Put) {
        ASSERT_NO_FATAL_FAILURE(Prewrite());
      } else {
        ASSERT_NO_FATAL_FAILURE(PrewriteDelete(/*remote_primary=*/false));
      }

      pb::store::WriteInfo other;
      other.set_start_ts(kOtherStartTs);
      other.set_op(pb::store::Op::Put);
      other.set_short_value("other transaction");
      pb::common::KeyValue other_write;
      other_write.set_key(mvcc::Codec::EncodeKey(keys_[0], kBoundaryCommitTs));
      other_write.set_value(other.SerializeAsString());
      ASSERT_TRUE(raw_engine_->Writer()->KvPut(Constant::kTxnWriteCF, other_write).ok());

      const auto before = Dump();
      const auto writes_before = mono_engine_->writes.load();
      int errcode = pb::error::OK;
      if (use_resolve) {
        pb::store::TxnResolveLockRequest resolve;
        resolve.set_start_ts(kStartTs);
        resolve.set_commit_ts(kBoundaryCommitTs);
        resolve.add_keys(keys_[0]);
        auto resolved = Call(&StoreServiceImpl::TxnResolveLock, resolve);
        errcode = resolved.error().errcode();
      } else {
        pb::store::TxnCommitRequest commit;
        commit.set_start_ts(kStartTs);
        commit.set_commit_ts(kBoundaryCommitTs);
        commit.add_keys(keys_[0]);
        auto committed = Call(&StoreServiceImpl::TxnCommit, commit);
        errcode = committed.error().errcode();
      }

      EXPECT_EQ(errcode, pb::error::EILLEGAL_PARAMTETERS);
      EXPECT_EQ(mono_engine_->writes.load(), writes_before);
      const auto after = Dump();
      EXPECT_EQ(DumpCfContent(after), DumpCfContent(before));
      ASSERT_EQ(after.write_keys_size(), 1);
      EXPECT_EQ(after.write_keys(0).commit_ts(), kBoundaryCommitTs);
      EXPECT_EQ(after.write_values(0).write_info().start_ts(), kOtherStartTs);
      EXPECT_EQ(after.write_values(0).write_info().short_value(), "other transaction");
      EXPECT_EQ(after.lock_keys_size(), 1);
      EXPECT_EQ(after.data_keys_size(), op == pb::store::Op::Put ? 1 : 0);
    }
  }
}

TEST_F(TxnOrphanLockBugTest, AsyncSecondaryCommitTsCollisionRejectsDirectCommitAndResolve) {
  ResizeKeys(2);
  constexpr int64_t kOtherStartTs = kStartTs + 1;
  for (bool exact_collision : {false, true}) {
    for (bool use_resolve : {false, true}) {
      SCOPED_TRACE(::testing::Message() << "exact_collision=" << exact_collision << " use_resolve=" << use_resolve);
      CleanRegionCFs();
      auto prewrite = MakeAsyncPrewrite(keys_);
      auto prewritten = Call(&StoreServiceImpl::TxnPrewrite, prewrite);
      ASSERT_EQ(prewritten.error().errcode(), pb::error::OK) << prewritten.ShortDebugString();
      ASSERT_EQ(prewritten.txn_result_size(), 0) << prewritten.ShortDebugString();
      ASSERT_GT(prewritten.min_commit_ts(), kStartTs);
      const int64_t commit_ts = prewritten.min_commit_ts();

      const int64_t other_commit_ts = exact_collision ? commit_ts : commit_ts - 1;
      pb::store::WriteInfo other;
      other.set_start_ts(kOtherStartTs);
      other.set_op(pb::store::Op::Put);
      other.set_short_value("other transaction");
      pb::common::KeyValue other_write;
      other_write.set_key(mvcc::Codec::EncodeKey(keys_[1], other_commit_ts));
      other_write.set_value(other.SerializeAsString());
      ASSERT_TRUE(raw_engine_->Writer()->KvPut(Constant::kTxnWriteCF, other_write).ok());

      const auto before = Dump();
      const auto writes_before = mono_engine_->writes.load();
      int errcode = pb::error::OK;
      std::string error_detail;
      if (use_resolve) {
        pb::store::TxnResolveLockRequest resolve;
        resolve.set_start_ts(kStartTs);
        resolve.set_commit_ts(commit_ts);
        resolve.add_keys(keys_[0]);
        auto resolved = Call(&StoreServiceImpl::TxnResolveLock, resolve);
        errcode = resolved.error().errcode();
        error_detail = resolved.ShortDebugString();
      } else {
        pb::store::TxnCommitRequest commit;
        commit.set_start_ts(kStartTs);
        commit.set_commit_ts(commit_ts);
        commit.add_keys(keys_[0]);
        auto committed = Call(&StoreServiceImpl::TxnCommit, commit);
        errcode = committed.error().errcode();
        error_detail = committed.ShortDebugString();
      }

      if (exact_collision) {
        EXPECT_EQ(errcode, pb::error::EILLEGAL_PARAMTETERS);
        EXPECT_EQ(mono_engine_->writes.load(), writes_before);
        const auto after = Dump();
        EXPECT_EQ(DumpCfContent(after), DumpCfContent(before));
        ASSERT_EQ(after.write_keys_size(), 1);
        EXPECT_EQ(after.write_keys(0).key(), keys_[1]);
        EXPECT_EQ(after.write_keys(0).commit_ts(), commit_ts);
        EXPECT_EQ(after.write_values(0).write_info().start_ts(), kOtherStartTs);
        EXPECT_EQ(after.write_values(0).write_info().short_value(), "other transaction");
        EXPECT_EQ(after.lock_keys_size(), 2);
        EXPECT_EQ(after.data_keys_size(), 2);
        continue;
      }

      // An older secondary write does not collide with the requested commit_ts.
      ASSERT_EQ(errcode, pb::error::OK) << error_detail;
      EXPECT_EQ(mono_engine_->writes.load(), writes_before + 1);
      auto dump = Dump();
      ASSERT_EQ(dump.lock_keys_size(), 1);
      EXPECT_EQ(dump.lock_keys(0).key(), keys_[1]);
      ASSERT_EQ(dump.data_keys_size(), 2);
      ASSERT_EQ(dump.write_keys_size(), 2);
      bool found_primary = false;
      bool found_other = false;
      for (int i = 0; i < dump.write_keys_size(); ++i) {
        if (dump.write_keys(i).key() == keys_[0]) {
          found_primary = true;
          EXPECT_EQ(dump.write_keys(i).commit_ts(), commit_ts);
          EXPECT_EQ(dump.write_values(i).write_info().start_ts(), kStartTs);
          EXPECT_EQ(dump.write_values(i).write_info().op(), pb::store::Op::Put);
        } else {
          ASSERT_EQ(dump.write_keys(i).key(), keys_[1]);
          found_other = true;
          EXPECT_EQ(dump.write_keys(i).commit_ts(), other_commit_ts);
          EXPECT_EQ(dump.write_values(i).write_info().start_ts(), kOtherStartTs);
          EXPECT_EQ(dump.write_values(i).write_info().short_value(), "other transaction");
        }
      }
      EXPECT_TRUE(found_primary);
      EXPECT_TRUE(found_other);
    }
  }
}

TEST_F(TxnOrphanLockBugTest, LaterWriteFailsClosedDespiteOriginalDataAndLaggingSafePoint) {
  ResizeKeys(1);
  for (auto op : {pb::store::Op::Put, pb::store::Op::Delete}) {
    for (bool resolve : {false, true}) {
      SCOPED_TRACE(::testing::Message() << "op=" << pb::store::Op_Name(op) << " resolve=" << resolve);
      CleanRegionCFs();
      if (op == pb::store::Op::Put) {
        ASSERT_NO_FATAL_FAILURE(Prewrite());
      } else {
        ASSERT_NO_FATAL_FAILURE(PrewriteDelete(/*remote_primary=*/false));
      }
      pb::store::WriteInfo newer;
      newer.set_start_ts(kNewStartTs);
      newer.set_op(pb::store::Op::Put);
      newer.set_short_value("newer");
      pb::common::KeyValue newer_kv;
      newer_kv.set_key(mvcc::Codec::EncodeKey(keys_[0], kNewCommitTs));
      newer_kv.set_value(newer.SerializeAsString());
      ASSERT_TRUE(raw_engine_->Writer()->KvPut(Constant::kTxnWriteCF, newer_kv).ok());
      auto manager = Server::GetInstance().GetStoreMetaManager()->GetGCSafePointManager();
      manager->SetGcFlagAndSafePointTs({{region_->Definition().tenant_id(), kNewCommitTs - 1}}, false);
      const auto before = Dump();
      const auto writes_before = mono_engine_->writes.load();

      int errcode = pb::error::OK;
      if (resolve) {
        pb::store::TxnResolveLockRequest request;
        request.set_start_ts(kStartTs);
        request.set_commit_ts(kCommitTs);
        request.add_keys(keys_[0]);
        errcode = Call(&StoreServiceImpl::TxnResolveLock, request).error().errcode();
      } else {
        pb::store::TxnCommitRequest request;
        request.set_start_ts(kStartTs);
        request.set_commit_ts(kCommitTs);
        request.add_keys(keys_[0]);
        errcode = Call(&StoreServiceImpl::TxnCommit, request).error().errcode();
      }
      EXPECT_EQ(errcode, pb::error::EINTERNAL);
      EXPECT_EQ(mono_engine_->writes.load(), writes_before);
      EXPECT_EQ(DumpCfContent(Dump()), DumpCfContent(before));
    }
  }
}

TEST_F(TxnOrphanLockBugTest, MergingRegionReleasesInRegionPrimaryLatches) {
  ResizeKeys(1);
  ASSERT_NO_FATAL_FAILURE(Prewrite());
  region_->SetState(pb::common::StoreRegionState::MERGING);
  const auto writes_before = mono_engine_->writes.load();
  std::unique_ptr<LatchContext> latches;
  auto status = ServiceHelper::AcquireLatchesWithInRegionPrimaries(region_, region_->Epoch(), keys_, "", true,
                                                                   kStartTs, latches);
  EXPECT_EQ(status.error_code(), pb::error::EREGION_MERGEING);
  EXPECT_EQ(latches, nullptr);
  if (latches) ServiceHelper::LatchesRelease(*latches);
  region_->SetState(pb::common::StoreRegionState::NORMAL);
  status = ServiceHelper::AcquireLatchesWithInRegionPrimaries(region_, region_->Epoch(), keys_, "", true, kStartTs,
                                                              latches);
  ASSERT_TRUE(status.ok()) << status.error_str();
  ASSERT_NE(latches, nullptr);
  ServiceHelper::LatchesRelease(*latches);
  latches.reset();
  EXPECT_EQ(mono_engine_->writes.load(), writes_before);
  auto dump = Dump();
  EXPECT_EQ(dump.lock_keys_size(), 1);
  EXPECT_EQ(dump.data_keys_size(), 1);
  EXPECT_EQ(dump.write_keys_size(), 0);
}

TEST_F(TxnOrphanLockBugTest, BatchResolveRejectsRegionChangeBeforeAcceptingEmptyPage) {
  for (int scenario = 0; scenario < 3; ++scenario) {
    CleanRegionCFs();
    ResizeKeys(1);
    ASSERT_NO_FATAL_FAILURE(Prewrite());
    pb::store::TxnCommitRequest commit;
    commit.set_start_ts(kStartTs);
    commit.set_commit_ts(kCommitTs);
    commit.add_keys(keys_.front());
    auto committed = Call(&StoreServiceImpl::TxnCommit, commit);
    ASSERT_EQ(committed.error().errcode(), pb::error::OK) << committed.ShortDebugString();
    ASSERT_EQ(Dump().lock_keys_size(), 0);

    const auto original_epoch = region_->Epoch();
    const auto original_range = region_->Range(false);
    const auto writes_before = mono_engine_->writes.load();
    std::atomic<int> snapshots{0};
    raw_engine_->before_snapshot = [&] {
      if (++snapshots != 1) return;
      if (scenario == 0) {
        auto shrunk = original_range;
        shrunk.set_start_key(keys_.front() + '\0');
        region_->SetEpochVersionAndRange(original_epoch.version() + 1, shrunk);
      } else if (scenario == 1) {
        region_->SetState(pb::common::StoreRegionState::TOMBSTONE);
      } else {
        auto inverted = original_range;
        inverted.set_start_key(original_range.end_key());
        inverted.set_end_key(original_range.start_key());
        region_->SetEpochVersionAndRange(original_epoch.version(), inverted);
      }
    };
    auto resolved = BatchResolve(kCommitTs);  // A real, fully committed txn_info with an empty lock scan.
    raw_engine_->before_snapshot = nullptr;
    region_->SetState(pb::common::StoreRegionState::NORMAL);
    region_->SetEpochVersionAndRange(original_epoch.version(), original_range);

    const auto expected = scenario == 0   ? pb::error::EREGION_VERSION
                          : scenario == 1 ? pb::error::EREGION_TOMBSTONE
                                          : pb::error::ERANGE_INVALID;
    EXPECT_EQ(resolved.error().errcode(), expected);
    EXPECT_EQ(mono_engine_->writes.load(), writes_before);
    auto dump = Dump();
    EXPECT_EQ(dump.lock_keys_size(), 0);
    ASSERT_EQ(dump.write_keys_size(), 1);
    EXPECT_EQ(dump.write_values(0).write_info().op(), pb::store::Op::Put);
    EXPECT_EQ(dump.data_keys_size(), 1);
  }
}

TEST_F(TxnOrphanLockBugTest, EmptyResolveRejectsTombstoneRegionWithoutMutation) {
  ResizeKeys(1);
  ASSERT_NO_FATAL_FAILURE(Prewrite());
  region_->SetState(pb::common::StoreRegionState::TOMBSTONE);
  const auto writes_before = mono_engine_->writes.load();
  pb::store::TxnResolveLockRequest resolve;
  auto* info = resolve.add_txn_infos();
  info->set_start_ts(kStartTs);
  info->set_commit_ts(0);
  auto response = Call(&StoreServiceImpl::TxnResolveLock, resolve);
  EXPECT_EQ(response.error().errcode(), pb::error::EREGION_TOMBSTONE);
  region_->SetState(pb::common::StoreRegionState::NORMAL);
  EXPECT_EQ(mono_engine_->writes.load(), writes_before);
  auto dump = Dump();
  EXPECT_EQ(dump.lock_keys_size(), 1);
  EXPECT_EQ(dump.data_keys_size(), 1);
  EXPECT_EQ(dump.write_keys_size(), 0);
}

TEST_F(TxnOrphanLockBugTest, CommitReadOnlyResponsesRejectRegionChangeAfterAdmission) {
  for (bool already_committed : {false, true}) {
    for (auto change : {RegionChange::kNone, RegionChange::kEpoch, RegionChange::kState}) {
      CleanRegionCFs();
      ResizeKeys(1);
      pb::store::TxnCommitRequest request;
      request.set_start_ts(kStartTs);
      request.set_commit_ts(kCommitTs);
      request.add_keys(keys_.front());
      if (already_committed) {
        ASSERT_NO_FATAL_FAILURE(Prewrite());
        auto committed = Call(&StoreServiceImpl::TxnCommit, request);
        ASSERT_EQ(committed.error().errcode(), pb::error::OK) << committed.ShortDebugString();
      }

      auto response = CallReadOnlyWithRegionChange(change, mono_engine_->before_commit, [&] {
        return Call(&StoreServiceImpl::TxnCommit, request);
      });
      if (already_committed) {
        EXPECT_EQ(response.txn_result().ByteSizeLong(), 0);
      } else {
        EXPECT_TRUE(response.txn_result().has_txn_not_found()) << response.ShortDebugString();
      }
    }
  }
}

TEST_F(TxnOrphanLockBugTest, AlreadyCommittedPrewriteRejectsRegionChangeAfterAdmission) {
  for (auto change : {RegionChange::kNone, RegionChange::kEpoch, RegionChange::kState}) {
    CleanRegionCFs();
    ResizeKeys(1);
    pb::store::TxnPrewriteRequest request;
    request.set_primary_lock(keys_.front());
    request.set_start_ts(kStartTs);
    request.set_lock_ttl(kLockTtlMs);
    request.set_txn_size(1);
    auto* mutation = request.add_mutations();
    mutation->set_op(pb::store::Op::Put);
    mutation->set_key(keys_.front());
    mutation->set_value(std::string(512, keys_.front().back()));
    auto prewrite = Call(&StoreServiceImpl::TxnPrewrite, request);
    ASSERT_EQ(prewrite.error().errcode(), pb::error::OK) << prewrite.ShortDebugString();
    pb::store::TxnCommitRequest commit;
    commit.set_start_ts(kStartTs);
    commit.set_commit_ts(kCommitTs);
    commit.add_keys(keys_.front());
    auto committed = Call(&StoreServiceImpl::TxnCommit, commit);
    ASSERT_EQ(committed.error().errcode(), pb::error::OK) << committed.ShortDebugString();

    auto replay = CallReadOnlyWithRegionChange(change, mono_engine_->before_prewrite, [&] {
      return Call(&StoreServiceImpl::TxnPrewrite, request);
    });
    EXPECT_EQ(replay.txn_result_size(), 0);
  }
}

TEST_F(TxnOrphanLockBugTest, CheckTxnStatusReadOnlyResponsesRejectRegionChangeAfterAdmission) {
  for (bool committed : {false, true}) {
    for (auto change : {RegionChange::kNone, RegionChange::kEpoch, RegionChange::kState}) {
      CleanRegionCFs();
      ResizeKeys(1);
      if (committed) {
        ASSERT_NO_FATAL_FAILURE(Prewrite());
      } else {
        pb::store::TxnPrewriteRequest prewrite;
        prewrite.set_primary_lock(keys_.front());
        prewrite.set_start_ts(kStartTs);
        prewrite.set_lock_ttl(kLockTtlMs);
        prewrite.set_txn_size(1);
        prewrite.set_min_commit_ts(kReadTs);  // Larger than caller_start_ts, so CheckTxnStatus stays read-only.
        auto* mutation = prewrite.add_mutations();
        mutation->set_op(pb::store::Op::Put);
        mutation->set_key(keys_.front());
        mutation->set_value(std::string(512, keys_.front().back()));
        auto result = Call(&StoreServiceImpl::TxnPrewrite, prewrite);
        ASSERT_EQ(result.error().errcode(), pb::error::OK) << result.ShortDebugString();
      }
      pb::store::TxnCheckTxnStatusRequest request;
      request.set_primary_key(keys_.front());
      request.set_lock_ts(kStartTs);
      request.set_caller_start_ts(kStartTs);
      request.set_current_ts(committed ? kReadTs : kStartTs);
      request.set_rollback_if_not_exist(false);
      if (committed) {
        pb::store::TxnCommitRequest commit;
        commit.set_start_ts(kStartTs);
        commit.set_commit_ts(kCommitTs);
        commit.add_keys(keys_.front());
        auto result = Call(&StoreServiceImpl::TxnCommit, commit);
        ASSERT_EQ(result.error().errcode(), pb::error::OK) << result.ShortDebugString();
      }

      auto response = CallReadOnlyWithRegionChange(change, mono_engine_->before_check_txn_status, [&] {
        return Call(&StoreServiceImpl::TxnCheckTxnStatus, request);
      });
      EXPECT_EQ(response.commit_ts(), committed ? kCommitTs : 0);
      EXPECT_EQ(response.action(), committed ? pb::store::Action::LockNotExistDoNothing : pb::store::Action::NoAction);
      if (!committed) EXPECT_EQ(response.lock_ttl(), kLockTtlMs);
    }
  }
}

TEST_F(TxnOrphanLockBugTest, CheckSecondaryLocksResponseRejectsRegionChangeAfterAdmission) {
  for (auto change : {RegionChange::kNone, RegionChange::kEpoch, RegionChange::kState}) {
    CleanRegionCFs();
    ResizeKeys(1);
    ASSERT_NO_FATAL_FAILURE(Prewrite());
    pb::store::TxnCheckSecondaryLocksRequest request;
    request.set_start_ts(kStartTs);
    request.add_keys(keys_.front());

    auto response = CallReadOnlyWithRegionChange(change, mono_engine_->before_check_secondary_locks, [&] {
      return Call(&StoreServiceImpl::TxnCheckSecondaryLocks, request);
    });
    ASSERT_EQ(response.locks_size(), 1);
    EXPECT_EQ(response.locks(0).key(), keys_.front());
    EXPECT_EQ(response.commit_ts(), 0);
  }
}

TEST_F(TxnOrphanLockBugTest, ResolveLockedResponseRejectsRegionChangeAfterAdmission) {
  for (auto change : {RegionChange::kNone, RegionChange::kEpoch, RegionChange::kState}) {
    CleanRegionCFs();
    ResizeKeys(1);
    pb::store::TxnPessimisticLockRequest acquire;
    acquire.set_primary_lock(keys_.front());
    acquire.set_start_ts(kStartTs);
    acquire.set_lock_ttl(kLockTtlMs);
    acquire.set_for_update_ts(kStartTs + 1);
    auto* mutation = acquire.add_mutations();
    mutation->set_op(pb::store::Op::Lock);
    mutation->set_key(keys_.front());
    auto locked = Call(&StoreServiceImpl::TxnPessimisticLock, acquire);
    ASSERT_EQ(locked.error().errcode(), pb::error::OK) << locked.ShortDebugString();
    pb::store::TxnResolveLockRequest request;
    request.set_start_ts(kStartTs);
    request.set_commit_ts(kCommitTs);
    request.add_keys(keys_.front());

    auto response = CallReadOnlyWithRegionChange(change, mono_engine_->before_resolve_lock, [&] {
      return Call(&StoreServiceImpl::TxnResolveLock, request);
    });
    ASSERT_TRUE(response.txn_result().has_locked()) << response.ShortDebugString();
    EXPECT_EQ(response.txn_result().locked().lock_type(), pb::store::Op::Lock);
  }
}

TEST_F(TxnOrphanLockBugTest, ValidateOnlyResolveRejectsRegionChangeBeforeReadOnlySuccess) {
  for (auto change : {RegionChange::kNone, RegionChange::kEpoch, RegionChange::kState}) {
    CleanRegionCFs();
    ResizeKeys(2);
    ASSERT_NO_FATAL_FAILURE(Prewrite());
    const auto before = Dump();
    const auto original_epoch = region_->Epoch();
    const auto original_range = region_->Range(false);
    const auto writes_before = mono_engine_->writes.load();
    std::atomic<int> snapshots{0};
    raw_engine_->before_snapshot = [&] {
      if (++snapshots != 2) return;  // Snapshot 1 is the admitted scan; snapshot 2 is validate_only ResolveLockKeys.
      if (change == RegionChange::kEpoch) {
        region_->SetEpochVersionAndRange(original_epoch.version() + 1, original_range);
      } else if (change == RegionChange::kState) {
        region_->SetState(pb::common::StoreRegionState::TOMBSTONE);
      }
    };
    const auto old_limit = FLAGS_stream_message_max_limit_size;
    FLAGS_stream_message_max_limit_size = 1;
    auto response = BatchResolve(kCommitTs);
    FLAGS_stream_message_max_limit_size = old_limit;
    raw_engine_->before_snapshot = nullptr;
    region_->SetState(pb::common::StoreRegionState::NORMAL);
    region_->SetEpochVersionAndRange(original_epoch.version(), original_range);

    EXPECT_GE(snapshots.load(), 2);
    const auto expected = change == RegionChange::kNone    ? pb::error::OK
                          : change == RegionChange::kEpoch ? pb::error::EREGION_VERSION
                                                           : pb::error::EREGION_TOMBSTONE;
    EXPECT_EQ(response.error().errcode(), expected) << response.ShortDebugString();
    const auto after = Dump();
    if (change == RegionChange::kNone) {
      EXPECT_GT(mono_engine_->writes.load(), writes_before);
      EXPECT_EQ(after.lock_keys_size(), 0);
      EXPECT_EQ(after.write_keys_size(), 2);
    } else {
      EXPECT_EQ(mono_engine_->writes.load(), writes_before);
      EXPECT_EQ(DumpCfContent(after), DumpCfContent(before));
    }
  }
}

TEST_F(TxnOrphanLockBugTest, PessimisticRollbackReadOnlyResponsesRejectRegionChangeAfterAdmission) {
  enum class Branch { kExactRollback, kNoop, kLocked };
  for (auto branch : {Branch::kExactRollback, Branch::kNoop, Branch::kLocked}) {
    for (auto change : {RegionChange::kNone, RegionChange::kEpoch, RegionChange::kState}) {
      SCOPED_TRACE(::testing::Message() << "branch=" << static_cast<int>(branch)
                                        << " change=" << static_cast<int>(change));
      CleanRegionCFs();
      ResizeKeys(1);
      if (branch == Branch::kExactRollback) {
        pb::store::WriteInfo rollback;
        rollback.set_start_ts(kStartTs);
        rollback.set_op(pb::store::Op::Rollback);
        pb::common::KeyValue kv;
        kv.set_key(mvcc::Codec::EncodeKey(keys_.front(), kStartTs));
        kv.set_value(rollback.SerializeAsString());
        ASSERT_TRUE(raw_engine_->Writer()->KvPut(Constant::kTxnWriteCF, kv).ok());
      } else if (branch == Branch::kLocked) {
        ASSERT_NO_FATAL_FAILURE(Prewrite());
      }

      pb::store::TxnPessimisticRollbackRequest request;
      request.set_start_ts(kStartTs);
      request.set_for_update_ts(kStartTs + 1);
      request.add_keys(keys_.front());
      auto response = CallReadOnlyWithRegionChange(change, mono_engine_->before_pessimistic_rollback, [&] {
        return Call(&StoreServiceImpl::TxnPessimisticRollback, request);
      });
      if (branch == Branch::kLocked) {
        ASSERT_EQ(response.txn_result_size(), 1) << response.ShortDebugString();
        EXPECT_TRUE(response.txn_result(0).has_locked());
        EXPECT_EQ(response.txn_result(0).locked().key(), keys_.front());
      } else {
        EXPECT_EQ(response.txn_result_size(), 0) << response.ShortDebugString();
      }
    }
  }
}

TEST_F(TxnOrphanLockBugTest, BatchRollbackReadOnlyResponsesRejectRegionChangeAfterAdmission) {
  for (bool locked_branch : {false, true}) {
    for (auto change : {RegionChange::kNone, RegionChange::kEpoch, RegionChange::kState}) {
      SCOPED_TRACE(::testing::Message() << "locked_branch=" << locked_branch
                                        << " change=" << static_cast<int>(change));
      CleanRegionCFs();
      ResizeKeys(1);
      if (locked_branch) {
        pb::store::TxnPessimisticLockRequest acquire;
        acquire.set_primary_lock(keys_.front());
        acquire.set_start_ts(kStartTs);
        acquire.set_lock_ttl(kLockTtlMs);
        acquire.set_for_update_ts(kStartTs + 1);
        auto* mutation = acquire.add_mutations();
        mutation->set_op(pb::store::Op::Lock);
        mutation->set_key(keys_.front());
        auto locked = Call(&StoreServiceImpl::TxnPessimisticLock, acquire);
        ASSERT_EQ(locked.error().errcode(), pb::error::OK) << locked.ShortDebugString();
      } else {
        pb::store::WriteInfo rollback;
        rollback.set_start_ts(kStartTs);
        rollback.set_op(pb::store::Op::Rollback);
        pb::common::KeyValue kv;
        kv.set_key(mvcc::Codec::EncodeKey(keys_.front(), kStartTs));
        kv.set_value(rollback.SerializeAsString());
        ASSERT_TRUE(raw_engine_->Writer()->KvPut(Constant::kTxnWriteCF, kv).ok());
      }

      pb::store::TxnBatchRollbackRequest request;
      request.set_start_ts(kStartTs);
      request.add_keys(keys_.front());
      auto response = CallReadOnlyWithRegionChange(change, mono_engine_->before_batch_rollback, [&] {
        return Call(&StoreServiceImpl::TxnBatchRollback, request);
      });
      if (locked_branch) {
        EXPECT_TRUE(response.txn_result().has_locked()) << response.ShortDebugString();
        EXPECT_EQ(response.txn_result().locked().key(), keys_.front());
      } else {
        EXPECT_EQ(response.txn_result().ByteSizeLong(), 0) << response.ShortDebugString();
      }
    }
  }
}

TEST_F(TxnOrphanLockBugTest, EmptyBatchResolveRejectsRegionChangeAfterAdmission) {
  for (auto change : {RegionChange::kNone, RegionChange::kEpoch, RegionChange::kState}) {
    pb::store::TxnResolveLockRequest request;
    auto response = CallReadOnlyWithRegionChange(change, mono_engine_->before_resolve_lock, [&] {
      return Call(&StoreServiceImpl::TxnResolveLock, request);
    });
    EXPECT_EQ(response.txn_result().ByteSizeLong(), 0) << response.ShortDebugString();
  }
}

TEST_F(TxnOrphanLockBugTest, CheckNotExistsOnePcReadOnlySuccessReturnsCommitTsAndValidatesRegion) {
  for (auto change : {RegionChange::kNone, RegionChange::kEpoch, RegionChange::kState}) {
    CleanRegionCFs();
    ResizeKeys(1);
    pb::store::TxnPrewriteRequest request;
    request.set_primary_lock(keys_.front());
    request.set_start_ts(kStartTs);
    request.set_lock_ttl(kLockTtlMs);
    request.set_txn_size(1);
    request.set_try_one_pc(true);
    auto* mutation = request.add_mutations();
    mutation->set_op(pb::store::Op::CheckNotExists);
    mutation->set_key(keys_.front());

    auto response = CallReadOnlyWithRegionChange(change, mono_engine_->before_prewrite, [&] {
      return Call(&StoreServiceImpl::TxnPrewrite, request);
    });
    EXPECT_EQ(response.one_pc_commit_ts(), kStartTs + 1) << response.ShortDebugString();
    EXPECT_EQ(response.txn_result_size(), 0);
    EXPECT_EQ(response.keys_already_exist_size(), 0);
  }
}

TEST_F(TxnOrphanLockBugTest, CheckTxnStatusWritesIgnoreRegionChangeAfterWrite) {
  enum class WritePath { kPushMinCommitTs, kExpire, kMissing, kCommittedOrphan, kRolledBackOrphan };
  for (auto path : {WritePath::kPushMinCommitTs, WritePath::kExpire, WritePath::kMissing,
                    WritePath::kCommittedOrphan, WritePath::kRolledBackOrphan}) {
    for (auto change : {RegionChange::kEpoch, RegionChange::kState}) {
      SCOPED_TRACE(::testing::Message() << "path=" << static_cast<int>(path)
                                        << " change=" << static_cast<int>(change));
      CleanRegionCFs();
      ResizeKeys(1);
      if (path == WritePath::kPushMinCommitTs || path == WritePath::kExpire) {
        ASSERT_NO_FATAL_FAILURE(Prewrite());
      } else if (path == WritePath::kCommittedOrphan) {
        ASSERT_NO_FATAL_FAILURE(CommitWithStaleLocks(keys_));
      } else if (path == WritePath::kRolledBackOrphan) {
        ASSERT_NO_FATAL_FAILURE(Prewrite());
        pb::common::KeyValue stale_lock;
        stale_lock.set_key(mvcc::Codec::EncodeKey(keys_.front(), Constant::kLockVer));
        ASSERT_TRUE(
            raw_engine_->Reader()->KvGet(Constant::kTxnLockCF, stale_lock.key(), *stale_lock.mutable_value()).ok());
        pb::store::TxnBatchRollbackRequest rollback;
        rollback.set_start_ts(kStartTs);
        rollback.add_keys(keys_.front());
        auto rolled_back = Call(&StoreServiceImpl::TxnBatchRollback, rollback);
        ASSERT_EQ(rolled_back.error().errcode(), pb::error::OK) << rolled_back.ShortDebugString();
        ASSERT_TRUE(raw_engine_->Writer()->KvPut(Constant::kTxnLockCF, stale_lock).ok());
      }

      pb::store::TxnCheckTxnStatusRequest request;
      request.set_primary_key(keys_.front());
      request.set_lock_ts(kStartTs);
      request.set_caller_start_ts(kReadTs);
      request.set_current_ts(path == WritePath::kPushMinCommitTs ? kStartTs : kReadTs);
      request.set_rollback_if_not_exist(true);
      auto response = CallAfterWriteWithRegionChange(change, [&] {
        return Call(&StoreServiceImpl::TxnCheckTxnStatus, request);
      });

      auto dump = Dump();
      if (path == WritePath::kPushMinCommitTs) {
        EXPECT_EQ(response.action(), pb::store::Action::MinCommitTSPushed);
        EXPECT_EQ(response.lock_ttl(), kLockTtlMs);
        std::string value;
        ASSERT_TRUE(raw_engine_->Reader()
                        ->KvGet(Constant::kTxnLockCF, mvcc::Codec::EncodeKey(keys_.front(), Constant::kLockVer), value)
                        .ok());
        pb::store::LockInfo lock;
        ASSERT_TRUE(lock.ParseFromString(value));
        EXPECT_EQ(lock.min_commit_ts(), kReadTs);
        EXPECT_EQ(dump.lock_keys_size(), 1);
        EXPECT_EQ(dump.data_keys_size(), 1);
        EXPECT_EQ(dump.write_keys_size(), 0);
      } else if (path == WritePath::kCommittedOrphan) {
        EXPECT_EQ(response.action(), pb::store::Action::LockNotExistDoNothing);
        EXPECT_EQ(response.commit_ts(), kCommitTs);
        EXPECT_EQ(dump.lock_keys_size(), 0);
        EXPECT_EQ(dump.data_keys_size(), 1);
        ASSERT_EQ(dump.write_keys_size(), 1);
        EXPECT_EQ(dump.write_values(0).write_info().op(), pb::store::Op::Put);
      } else {
        EXPECT_EQ(response.action(), path == WritePath::kExpire ? pb::store::Action::TTLExpireRollback
                                                                : pb::store::Action::LockNotExistRollback);
        EXPECT_EQ(response.commit_ts(), 0);
        EXPECT_EQ(dump.lock_keys_size(), 0);
        EXPECT_EQ(dump.data_keys_size(), 0);
        ASSERT_EQ(dump.write_keys_size(), 1);
        EXPECT_EQ(dump.write_values(0).write_info().op(), pb::store::Op::Rollback);
      }
    }
  }
}

}  // namespace dingodb
