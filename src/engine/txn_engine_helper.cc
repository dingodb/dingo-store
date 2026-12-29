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

#include "engine/txn_engine_helper.h"

#include <openssl/sha.h>

#include <algorithm>
#include <array>
#include <cerrno>
#include <cstddef>
#include <cstdint>
#include <filesystem>
#include <map>
#include <memory>
#include <optional>
#include <string>
#include <string_view>
#include <unordered_set>
#include <utility>
#include <vector>

#include "bthread/mutex.h"
#include "butil/compiler_specific.h"
#include "butil/scoped_lock.h"
#include "butil/status.h"
#include "bvar/latency_recorder.h"
#include "common/constant.h"
#include "common/gflag_validator.h"
#include "common/helper.h"
#include "common/logging.h"
#include "common/stream.h"
#include "common/uuid.h"
#include "coprocessor/coprocessor_v2.h"
#include "document/codec.h"
#include "engine/gc_safe_point.h"
#include "engine/rocks_raw_engine.h"
#include "fmt/core.h"
#include "fmt/format.h"
#include "glog/logging.h"
#include "meta/store_meta_manager.h"
#include "mvcc/codec.h"
#include "proto/common.pb.h"
#include "proto/error.pb.h"
#include "proto/raft.pb.h"
#include "proto/store.pb.h"
#include "rocksdb/sst_file_reader.h"
#include "server/server.h"
#include "server/service_helper.h"
#include "vector/codec.h"

namespace dingodb {

DEFINE_int64(max_short_value_in_write_cf, 256, "max short value in write cf");
DEFINE_int64(max_batch_get_count, 4096, "max batch get count");
DEFINE_int64(max_batch_get_memory_size, 60 * 1024 * 1024, "max batch get memory size");
DEFINE_int64(max_prewrite_count, 4096, "max prewrite count");
DEFINE_int64(max_commit_count, 4096, "max commit count");
DEFINE_int64(max_rollback_count, 4096, "max rollback count");
DEFINE_int64(max_resolve_count, 4096, "max rollback count");
DEFINE_int64(max_pessimistic_count, 4096, "max pessimistic count");
DEFINE_int64(gc_delete_batch_count, 32768, "gc delete batch count");

DEFINE_bool(dingo_log_switch_txn_detail, false, "txn detail log");
DEFINE_bool(dingo_log_switch_txn_gc_detail, false, "txn gc detail log");
DEFINE_bool(dingo_log_switch_backup_detail, false, "backup detail log");

DEFINE_int64(max_restore_data_memory_size, 10 * 1024 * 1024, "max restore data memory size");
BRPC_VALIDATE_GFLAG(max_restore_data_memory_size, brpc::PositiveInteger);
DEFINE_int64(max_restore_count, 32768, "max restore count");
BRPC_VALIDATE_GFLAG(max_restore_count, brpc::PositiveInteger);

DECLARE_int64(stream_message_max_bytes);
DECLARE_int64(stream_message_max_limit_size);

DEFINE_validator(dingo_log_switch_txn_detail, &PassBool);
DEFINE_validator(dingo_log_switch_txn_gc_detail, &PassBool);
DEFINE_validator(dingo_log_switch_backup_detail, &PassBool);

butil::Status TxnReader::Init() {
  if (is_initialized_) {
    return butil::Status::OK();
  }

  if (snapshot_ == nullptr) {
    snapshot_ = raw_engine_->GetSnapshot();
    if (snapshot_ == nullptr) {
      DINGO_LOG(ERROR) << "[txn]Scan GetSnapshot failed";
      return butil::Status(pb::error::Errno::EINTERNAL, "get snapshot failed");
    }
  }

  if (reader_ == nullptr) {
    reader_ = raw_engine_->Reader();
    if (reader_ == nullptr) {
      DINGO_LOG(ERROR) << "[txn]Scan Reader failed";
      return butil::Status(pb::error::Errno::EINTERNAL, "get reader failed");
    }
  }

  // construct write iter
  IteratorOptions write_iter_options;
  write_iter_ = reader_->NewIterator(Constant::kTxnWriteCF, snapshot_, write_iter_options);
  if (write_iter_ == nullptr) {
    DINGO_LOG(ERROR) << "[txn]Scan NewIterator write failed";
    return butil::Status(pb::error::Errno::EINTERNAL, "new iterator failed");
  }

  is_initialized_ = true;

  return butil::Status::OK();
}

butil::Status TxnReader::GetLockInfo(const std::string &key, pb::store::LockInfo &lock_info) {
  if (!is_initialized_) {
    return butil::Status(pb::error::Errno::EINTERNAL, "txn reader is not initialized");
  }

  std::string lock_value;
  auto status =
      reader_->KvGet(Constant::kTxnLockCF, snapshot_, mvcc::Codec::EncodeKey(key, Constant::kLockVer), lock_value);
  // if lock_value is not found or it is empty, then the key is not locked
  // else the key is locked, return WriteConflict
  if (status.error_code() == pb::error::Errno::EKEY_NOT_FOUND) {
    // key is not exists, the key is not locked
    DINGO_LOG_IF(INFO, FLAGS_dingo_log_switch_txn_detail)
        << "[txn]GetLockInfo key: " << Helper::StringToHex(key) << " is not locked, lock_key is not exist";
    return butil::Status::OK();
  }

  if (!status.ok()) {
    // other error, return error
    DINGO_LOG(ERROR) << "[txn]GetLockInfo read lock_key failed, lock_key: " << Helper::StringToHex(key)
                     << ", status: " << status.error_str();
    return butil::Status(status.error_code(), status.error_str());
  }

  if (lock_value.empty()) {
    // lock_value is empty, the key is not locked
    DINGO_LOG_IF(INFO, FLAGS_dingo_log_switch_txn_detail)
        << "[txn]GetLockInfo key: " << Helper::StringToHex(key) << " is not locked, lock_value is null";
    return butil::Status::OK();
  }

  if (!lock_info.ParseFromString(lock_value)) {
    DINGO_LOG(ERROR) << "[txn]Invalid lock for key: " << Helper::StringToHex(key);
    return butil::Status(pb::error::Errno::EINTERNAL, "invalid transaction lock");
  }
  return butil::Status::OK();
}

butil::Status TxnReader::GetDataValue(const std::string &key, std::string &value) {
  if (!is_initialized_) {
    return butil::Status(pb::error::Errno::EINTERNAL, "txn reader is not initialized");
  }

  // data_iter_->Seek(key);
  // if (!data_iter_->Valid() || data_iter_->Key() != key) {
  //   // key is not exists, the key is not locked
  //   DINGO_LOG_IF(INFO, FLAGS_dingo_log_switch_txn_detail)
  //       << "[txn]GetDataValue key: " << Helper::StringToHex(key) << " key is not exist";
  //   return butil::Status(pb::error::Errno::EKEY_NOT_FOUND, "key is not exist");
  // }

  // value = data_iter_->Value();

  auto ret = reader_->KvGet(Constant::kTxnDataCF, snapshot_, key, value);
  if (ret.error_code() == pb::error::Errno::EKEY_NOT_FOUND) {
    // key is not exists, the key is not locked
    DINGO_LOG_IF(INFO, FLAGS_dingo_log_switch_txn_detail)
        << "[txn]GetDataValue key: " << Helper::StringToHex(key) << " key is not exist";
    return butil::Status(pb::error::Errno::EKEY_NOT_FOUND, "key is not exist");
  }

  if (value.empty()) {
    // value is empty, the key is not locked
    DINGO_LOG_IF(INFO, FLAGS_dingo_log_switch_txn_detail)
        << "[txn]GetDataValue key: " << Helper::StringToHex(key) << " value is null";
    return butil::Status::OK();
  }

  return butil::Status::OK();
}

butil::Status TxnReader::GetWriteInfo(int64_t min_commit_ts, int64_t max_commit_ts, int64_t start_ts,
                                      const std::string &key, bool include_rollback, bool include_delete,
                                      bool include_put, pb::store::WriteInfo &write_info, int64_t &commit_ts) {
  if (!is_initialized_) {
    return butil::Status(pb::error::Errno::EINTERNAL, "txn reader is not initialized");
  }

  IteratorOptions iter_options;
  iter_options.lower_bound = mvcc::Codec::EncodeKey(key, max_commit_ts);
  iter_options.upper_bound = mvcc::Codec::EncodeKey(key, min_commit_ts);

  // if the key is committed after start_ts, return WriteConflict
  pb::store::WriteInfo tmp_write_info;
  write_iter_->Seek(iter_options.lower_bound);
  while (write_iter_->Valid() && write_iter_->Key() < iter_options.upper_bound) {
    if (write_iter_->Key().length() <= 8) {
      DINGO_LOG(ERROR) << "invalid write_key, key: " << Helper::StringToHex(write_iter_->Key())
                       << ", write_key is less than 8 bytes: " << Helper::StringToHex(write_iter_->Key());
      return butil::Status(pb::error::Errno::EINTERNAL, "invalid write_key");
    }

    std::string write_key;
    int64_t write_ts;
    mvcc::Codec::DecodeKey(write_iter_->Key(), write_key, write_ts);

    if (write_ts < min_commit_ts) {
      break;
    }

    auto ret = tmp_write_info.ParseFromArray(write_iter_->Value().data(), write_iter_->Value().size());
    if (!ret) {
      DINGO_LOG(ERROR) << "cannot parse tmp_write_info, key: " << Helper::StringToHex(write_iter_->Key())
                       << ", write_ts: " << write_ts << ", write_key: " << Helper::StringToHex(write_iter_->Key())
                       << ", write_value(hex): " << Helper::StringToHex(write_iter_->Value());
      return butil::Status(pb::error::Errno::EINTERNAL, "cannot parse tmp_write_info");
    }

    if (start_ts > 0) {
      if (tmp_write_info.start_ts() != start_ts) {
        write_iter_->Next();
        continue;
      }
    }

    if (tmp_write_info.op() == pb::store::Op::Rollback) {
      if (!include_rollback) {
        write_iter_->Next();
        continue;
      }
    } else if (tmp_write_info.op() == pb::store::Op::Delete) {
      if (!include_delete) {
        write_iter_->Next();
        continue;
      }
    } else if (tmp_write_info.op() == pb::store::Op::Put) {
      if (!include_put) {
        write_iter_->Next();
        continue;
      }
    } else {
      DINGO_LOG(ERROR) << "invalid write op, key: " << Helper::StringToHex(write_iter_->Key())
                       << ", write_ts: " << write_ts << ", write_key: " << Helper::StringToHex(write_iter_->Key())
                       << ", write_value(hex): " << Helper::StringToHex(write_iter_->Value());
      write_iter_->Next();
      continue;
    }

    write_info = tmp_write_info;
    commit_ts = write_ts;
    break;
  }

  return butil::Status::OK();
}

butil::Status TxnReader::CheckCommittedRecord(int64_t start_ts, const std::string &key,
                                              pb::store::WriteInfo &write_info, int64_t &commit_ts, bool &find_record) {
  if (!is_initialized_) {
    return butil::Status(pb::error::Errno::EINTERNAL, "txn reader is not initialized");
  }

  IteratorOptions iter_options;
  iter_options.lower_bound = mvcc::Codec::EncodeKey(key, Constant::kMaxVer);
  iter_options.upper_bound = mvcc::Codec::EncodeKey(key, start_ts);

  pb::store::WriteInfo tmp_write_info;
  write_iter_->Seek(iter_options.lower_bound);
  while (write_iter_->Valid() && write_iter_->Key() <= iter_options.upper_bound) {
    if (write_iter_->Key().length() <= 8) {
      DINGO_LOG(ERROR) << "invalid write_key, key: " << Helper::StringToHex(write_iter_->Key())
                       << ", write_key is less than 8 bytes: " << Helper::StringToHex(write_iter_->Key());
      return butil::Status(pb::error::Errno::EINTERNAL, "invalid write_key");
    }

    std::string write_key;
    int64_t write_ts;
    mvcc::Codec::DecodeKey(write_iter_->Key(), write_key, write_ts);

    auto ret = tmp_write_info.ParseFromArray(write_iter_->Value().data(), write_iter_->Value().size());
    if (!ret) {
      DINGO_LOG(ERROR) << "cannot parse tmp_write_info, key: " << Helper::StringToHex(write_iter_->Key())
                       << ", write_ts: " << write_ts << ", write_key: " << Helper::StringToHex(write_iter_->Key())
                       << ", write_value(hex): " << Helper::StringToHex(write_iter_->Value());
      return butil::Status(pb::error::Errno::EINTERNAL, "cannot parse tmp_write_info");
    }

    if (tmp_write_info.start_ts() != start_ts) {
      write_iter_->Next();
      continue;
    }

    if (tmp_write_info.op() == pb::store::Op::Rollback) {
      break;
    }

    write_info = tmp_write_info;
    commit_ts = write_ts;
    find_record = true;
    break;
  }

  return butil::Status::OK();
}
butil::Status TxnReader::GetRollbackInfo(int64_t start_ts, const std::string &key, pb::store::WriteInfo &write_info) {
  if (!is_initialized_) {
    return butil::Status(pb::error::Errno::EINTERNAL, "txn reader is not initialized");
  }

  std::string write_value;
  auto ret = reader_->KvGet(Constant::kTxnWriteCF, snapshot_, mvcc::Codec::EncodeKey(key, start_ts), write_value);
  if (ret.error_code() == pb::error::Errno::EKEY_NOT_FOUND) {
    // no rollback
    DINGO_LOG_IF(INFO, FLAGS_dingo_log_switch_txn_detail)
        << "not find a rollback write line, key: " << Helper::StringToHex(key) << ", start_ts: " << start_ts;

    return butil::Status::OK();
  }

  if (!ret.ok()) {
    return ret;
  }
  if (write_value.empty()) {
    DINGO_LOG(ERROR) << "find a rollback write line, but write_value is empty, key: " << Helper::StringToHex(key)
                     << ", start_ts: " << start_ts;
    return butil::Status(pb::error::Errno::EINTERNAL, "write_value is empty");
  }

  pb::store::WriteInfo tmp_write_info;
  auto ret1 = tmp_write_info.ParseFromArray(write_value.data(), write_value.size());
  if (!ret1) {
    DINGO_LOG(ERROR) << "parse write info failed, key: " << Helper::StringToHex(key) << ", start_ts: " << start_ts
                     << ", tmp_write_info: " << tmp_write_info.ShortDebugString()
                     << ", write_value: " << Helper::StringToHex(write_value);
    return butil::Status(pb::error::Errno::EINTERNAL, "parse write info failed");
  }

  if (tmp_write_info.start_ts() != start_ts) {
    return butil::Status::OK();
  }

  if (tmp_write_info.op() == pb::store::Op::Rollback) {
    if (tmp_write_info.start_ts() == start_ts) {
      write_info = tmp_write_info;
      return butil::Status::OK();
    } else {
      DINGO_LOG(ERROR)
          << "find a rollback write line, but not the same start_ts, there my be FATAL error, write_info : "
          << tmp_write_info.ShortDebugString() << ", key: " << Helper::StringToHex(key) << ", start_ts: " << start_ts;
    }
  } else {
    DINGO_LOG(ERROR) << "find a rollback write line, but not rollback op, there may be FATAL error, write_info: "
                     << tmp_write_info.ShortDebugString() << ", key: " << Helper::StringToHex(key)
                     << ", start_ts: " << start_ts;
    return butil::Status(pb::error::Errno::EINTERNAL, "find a rollback write line, but not rollback op");
  }

  return butil::Status::OK();
}

butil::Status TxnReader::GetOldValue(const std::string &key, int64_t start_ts, bool prev_write_load,
                                     pb::store::WriteInfo &prev_write_info, std::vector<pb::common::KeyValue> &kvs) {
  pb::common::KeyValue kv;
  kv.set_key(key);
  if (prev_write_load) {
    if (prev_write_info.op() == pb::store::Op::Put) {
      if (!prev_write_info.short_value().empty()) {
        kv.set_value(prev_write_info.short_value());
        kvs.emplace_back(kv);
        return butil::Status::OK();
      }
      auto ret1 = GetDataValue(mvcc::Codec::EncodeKey(key, prev_write_info.start_ts()), *kv.mutable_value());
      if (!ret1.ok() && ret1.error_code() != pb::error::Errno::EKEY_NOT_FOUND) {
        DINGO_LOG(FATAL) << "[txn]GetOldValue read data failed, key: " << Helper::StringToHex(key)
                         << ", status: " << ret1.error_str();
      } else if (ret1.error_code() == pb::error::Errno::EKEY_NOT_FOUND) {
        DINGO_LOG(INFO) << "[txn]GetOldValue read data failed, data is illegally not found, key: "
                        << Helper::StringToHex(key) << ", status: " << ret1.error_str()
                        << ", ts: " << prev_write_info.start_ts();
        kv.set_value(std::string());
      }
    } else {
      DINGO_LOG(INFO) << "[txn]GetOldValue prev_write op: " << prev_write_info.op()
                      << ", value should be empty, key: " << Helper::StringToHex(key)
                      << ", ts: " << prev_write_info.start_ts();
    }
  } else {
    pb::store::WriteInfo write_info;
    int64_t commit_ts = 0;
    auto ret2 = GetWriteInfo(0, start_ts, 0, key, false, true, true, write_info, commit_ts);
    if (!ret2.ok()) {
      DINGO_LOG(ERROR) << "[txn]GetOldValue get write info failed, key: " << Helper::StringToHex(key)
                       << ", start_ts: " << start_ts << ", status: " << ret2.error_str();
      return ret2;
    }
    if (write_info.op() == pb::store::Op::Put) {
      if (!write_info.short_value().empty()) {
        kv.set_value(write_info.short_value());
        kvs.emplace_back(kv);
        return butil::Status::OK();
      }
      auto ret3 = GetDataValue(mvcc::Codec::EncodeKey(key, write_info.start_ts()), *kv.mutable_value());
      if (!ret3.ok() && ret3.error_code() != pb::error::Errno::EKEY_NOT_FOUND) {
        DINGO_LOG(FATAL) << "[txn]GetOldValue read data failed, key: " << Helper::StringToHex(key)
                         << ", status: " << ret3.error_str();
      } else if (ret3.error_code() == pb::error::Errno::EKEY_NOT_FOUND) {
        DINGO_LOG(INFO) << "[txn]GetOldValue read data failed, data is illegally not found, key: "
                        << Helper::StringToHex(key) << ", status: " << ret3.error_str()
                        << ", ts: " << write_info.start_ts();
        kv.set_value(std::string());
      }
    } else {
      DINGO_LOG(INFO) << "[txn]GetOldValue read data failed, data is illegally not found, key: "
                      << Helper::StringToHex(key) << ", ts: " << write_info.start_ts();
    }
  }
  kvs.emplace_back(kv);
  return butil::Status::OK();
}

butil::Status TxnIterator::Init() {
  snapshot_ = raw_engine_->GetSnapshot();
  if (snapshot_ == nullptr) {
    DINGO_LOG(ERROR) << "[txn]Scan GetSnapshot failed";
    return butil::Status(pb::error::Errno::EINTERNAL, "get snapshot failed");
  }
  reader_ = raw_engine_->Reader();
  if (reader_ == nullptr) {
    DINGO_LOG(ERROR) << "[txn]Scan Reader failed";
    return butil::Status(pb::error::Errno::EINTERNAL, "get reader failed");
  }

  // construct write iter
  IteratorOptions write_iter_options;
  write_iter_options.lower_bound = mvcc::Codec::EncodeKey(range_.start_key(), Constant::kMaxVer);
  write_iter_options.upper_bound = mvcc::Codec::EncodeKey(range_.end_key(), Constant::kMaxVer);

  write_iter_ = reader_->NewIterator(Constant::kTxnWriteCF, snapshot_, write_iter_options);
  if (write_iter_ == nullptr) {
    DINGO_LOG(ERROR) << "[txn]Scan NewIterator write failed, start_ts: " << start_ts_ << ", seek_ts: " << seek_ts_;
    return butil::Status(pb::error::Errno::EINTERNAL, "new iterator failed");
  }

  // construct lock iter
  IteratorOptions lock_iter_options;
  lock_iter_options.lower_bound = mvcc::Codec::EncodeKey(range_.start_key(), Constant::kLockVer);
  lock_iter_options.upper_bound = mvcc::Codec::EncodeKey(range_.end_key(), Constant::kLockVer);

  lock_iter_ = reader_->NewIterator(Constant::kTxnLockCF, snapshot_, lock_iter_options);
  if (lock_iter_ == nullptr) {
    DINGO_LOG(ERROR) << "[txn]Scan NewIterator lock failed, start_ts: " << start_ts_ << ", seek_ts: " << seek_ts_;
    return butil::Status(pb::error::Errno::EINTERNAL, "new iterator failed");
  }

  // iter write and lock iter, if lock_ts < start_ts, return LockInfo
  write_iter_->Seek(write_iter_options.lower_bound);
  lock_iter_->Seek(lock_iter_options.lower_bound);

  if ((!write_iter_->Valid()) && (!lock_iter_->Valid())) {
    DINGO_LOG_IF(INFO, FLAGS_dingo_log_switch_txn_detail)
        << "[txn]write_iter is not valid and lock_iter is not valid, start_ts: " << start_ts_
        << ", seek_ts: " << seek_ts_ << ", write_iter->Valid(): " << write_iter_->Valid()
        << ", lock_iter->Valid(): " << lock_iter_->Valid();
  }

  return butil::Status::OK();
}

butil::Status TxnIterator::Seek(const std::string &key) {
  auto ret = InnerSeek(key);
  if (!ret.ok()) {
    if (ret.error_code() == pb::error::Errno::ETXN_LOCK_CONFLICT) {
      DINGO_LOG(INFO) << "[txn]InnerSeek failed, errcode: " << ret.error_code() << ", errmsg: " << ret.error_str();
    } else {
      DINGO_LOG(ERROR) << "[txn]InnerSeek failed, errcode: " << ret.error_code() << ", errmsg: " << ret.error_str();
    }
    return ret;
  }

  while (value_.empty()) {
    ret = InnerNext();
    if (ret.error_code() == pb::error::Errno::ETXN_SCAN_FINISH) {
      DINGO_LOG_IF(INFO, FLAGS_dingo_log_switch_txn_detail)
          << "[txn]InnerNext stopped, errcode: " << ret.error_code() << ", errmsg: " << ret.error_str();
      return butil::Status::OK();
    } else if (!ret.ok()) {
      DINGO_LOG(ERROR) << "[txn]InnerNext failed, errcode: " << ret.error_code() << ", errmsg: " << ret.error_str();
      return ret;
    }

    if (!value_.empty()) {
      return butil::Status::OK();
    } else {
      DINGO_LOG_IF(INFO, FLAGS_dingo_log_switch_txn_detail)
          << "[txn]InnerNext value is empty, start_ts: " << start_ts_ << ", seek_ts: " << seek_ts_
          << ", key_: " << Helper::StringToHex(key_);
      continue;
    }
  }

  return butil::Status::OK();
}

butil::Status TxnIterator::InnerSeek(const std::string &key) {
  key_.clear();
  value_.clear();
  last_lock_key_.clear();
  last_write_key_.clear();

  lock_iter_->Seek(mvcc::Codec::EncodeKey(key, Constant::kLockVer));
  int64_t lock_ts = 0;
  if (lock_iter_->Valid()) {
    auto ret = mvcc::Codec::DecodeKey(lock_iter_->Key(), last_lock_key_, lock_ts);
    if (!ret) {
      DINGO_LOG(FATAL) << "[txn]Scan decode txn key failed, lock_iter->key: " << Helper::StringToHex(lock_iter_->Key())
                       << ", start_ts: " << start_ts_ << ", seek_ts: " << seek_ts_;
    }
  } else {
    DINGO_LOG_IF(INFO, FLAGS_dingo_log_switch_txn_detail)
        << "[txn]Scan lock_iter is invalid, start_ts: " << start_ts_ << ", seek_ts: " << seek_ts_
        << ", last_lock_key: " << Helper::StringToHex(last_lock_key_);
  }

  write_iter_->Seek(mvcc::Codec::EncodeKey(key, seek_ts_));
  int64_t write_ts = 0;
  if (write_iter_->Valid()) {
    auto ret = mvcc::Codec::DecodeKey(write_iter_->Key(), last_write_key_, write_ts);
    if (!ret) {
      DINGO_LOG(FATAL) << "[txn]Scan decode txn key failed, write_iter->key: "
                       << Helper::StringToHex(write_iter_->Key()) << ", start_ts: " << start_ts_
                       << ", seek_ts: " << seek_ts_;
    }
  } else {
    DINGO_LOG_IF(INFO, FLAGS_dingo_log_switch_txn_detail)
        << "[txn]Scan write_iter is invalid, start_ts: " << start_ts_ << ", seek_ts: " << seek_ts_
        << ", last_write_key: " << Helper::StringToHex(last_write_key_);
  }

  if (last_lock_key_.empty() && last_write_key_.empty()) {
    DINGO_LOG_IF(INFO, FLAGS_dingo_log_switch_txn_detail)
        << "[txn]Scan last_lock_key_ and last_write_key_ are empty, start_ts: " << start_ts_
        << ", seek_ts: " << seek_ts_ << ", key: " << Helper::StringToHex(key);
    return butil::Status::OK();
  }

  auto ret = GetCurrentValue();
  if (ret.ok()) {
    DINGO_LOG_IF(INFO, FLAGS_dingo_log_switch_txn_detail)
        << "[txn]GetCurrentValue OK, key_: " << Helper::StringToHex(key_) << ", value_: " << Helper::StringToHex(value_)
        << ", start_ts: " << start_ts_ << ", seek_ts: " << seek_ts_;
    return butil::Status::OK();
  } else if (ret.error_code() == pb::error::Errno::ETXN_LOCK_CONFLICT) {
    DINGO_LOG(INFO) << "[txn]GetCurrentValue failed, errcode: " << ret.error_code() << ", errmsg: " << ret.error_str();
    return ret;
  } else {
    DINGO_LOG(ERROR) << "[txn]GetCurrentValue failed, errcode: " << ret.error_code() << ", errmsg: " << ret.error_str();
    return ret;
  }
}

butil::Status TxnIterator::Next() {
  butil::Status ret;

  while (ret.ok()) {
    ret = InnerNext();
    if (ret.error_code() == pb::error::Errno::ETXN_SCAN_FINISH) {
      DINGO_LOG_IF(INFO, FLAGS_dingo_log_switch_txn_detail)
          << "[txn]InnerNext stopped, errcode: " << ret.error_code() << ", errmsg: " << ret.error_str();
      return butil::Status::OK();
    } else if (!ret.ok()) {
      DINGO_LOG_IF(INFO, FLAGS_dingo_log_switch_txn_detail)
          << "[txn]InnerNext stopped, errcode: " << ret.error_code() << ", errmsg: " << ret.error_str();
      return ret;
    }

    if (!value_.empty()) {
      return butil::Status::OK();
    } else {
      DINGO_LOG_IF(INFO, FLAGS_dingo_log_switch_txn_detail)
          << "[txn]InnerNext value is empty, start_ts: " << start_ts_ << ", seek_ts: " << seek_ts_
          << ", key_: " << Helper::StringToHex(key_);
      continue;
    }
  }

  return ret;
}

butil::Status TxnIterator::InnerNext() {
  if (key_.empty()) {
    DINGO_LOG_IF(INFO, FLAGS_dingo_log_switch_txn_detail)
        << "[txn]Scan Next key_ is empty, scan is finished, start_ts: " << start_ts_ << ", seek_ts: " << seek_ts_;
    return butil::Status(pb::error::Errno::ETXN_SCAN_FINISH, "key_ is empty");
  }

  if (txn_result_info_.ByteSizeLong() > 0) {
    DINGO_LOG(ERROR) << "[txn]Scan Next txn_result_info_ is not empty, start_ts: " << start_ts_
                     << ", seek_ts: " << seek_ts_;
    return butil::Status(pb::error::Errno::ETXN_RESULT_INFO_NOT_NULL, "key_ is empty");
  }

  value_.clear();

  if (lock_iter_->Valid() && key_ >= last_lock_key_) {
    while (lock_iter_->Valid()) {
      lock_iter_->Next();
      int64_t lock_ts = 0;
      if (lock_iter_->Valid()) {
        auto ret = mvcc::Codec::DecodeKey(lock_iter_->Key(), last_lock_key_, lock_ts);
        if (!ret) {
          DINGO_LOG(FATAL) << "[txn]Scan decode txn key failed, lock_iter->key: "
                           << Helper::StringToHex(lock_iter_->Key()) << ", start_ts: " << start_ts_
                           << ", seek_ts: " << seek_ts_;
        }
        if (last_lock_key_ > key_) {
          DINGO_LOG_IF(INFO, FLAGS_dingo_log_switch_txn_detail)
              << "[txn]Scan last_lock_key_ > key_, find next key, start_ts: " << start_ts_ << ", seek_ts: " << seek_ts_
              << ", last_lock_key: " << Helper::StringToHex(last_lock_key_) << ", key_: " << Helper::StringToHex(key_);
          break;
        }
      } else {
        DINGO_LOG_IF(INFO, FLAGS_dingo_log_switch_txn_detail)
            << "[txn]Scan lock_iter is invalid, start_ts: " << start_ts_ << ", seek_ts: " << seek_ts_
            << ", last_lock_key: " << Helper::StringToHex(last_lock_key_) << ", will set last_lock_key to empty";
        last_lock_key_ = std::string();
      }
    }
  }

  if (key_ >= last_write_key_ && write_iter_->Valid()) {
    DINGO_LOG(FATAL) << "[txn]Scan write_iter is valid, start_ts: " << start_ts_ << ", seek_ts: " << seek_ts_
                     << ", last_write_key: " << Helper::StringToHex(last_write_key_);
  }
  // // CAUTION: we do writer_iter_->Next() in GetCurrentValue(), so we don't need to do writer_iter_->Next() here
  // int64_t write_ts = 0;
  // if (write_iter_->Valid()) {
  //   auto ret = mvcc::Codec::DecodeKey(write_iter_->Key(), last_write_key_, write_ts);
  //   if (!ret) {
  //     DINGO_LOG(FATAL) << "[txn]Scan decode txn key failed, write_iter->key: "
  //                      << Helper::StringToHex(write_iter_->Key()) << ", start_ts: " << start_ts_
  //                      << ", seek_ts: " << seek_ts_;
  //   }
  //   CHECK(last_write_key_ > key_);
  // } else {
  //   DINGO_LOG_IF(INFO, FLAGS_dingo_log_switch_txn_detail) << "[txn]Scan write_iter is invalid, start_ts: " <<
  //   start_ts_ << ", seek_ts: " << seek_ts_
  //                   << ", last_write_key: " << Helper::StringToHex(last_write_key_);
  // }

  if (last_lock_key_.empty() && last_write_key_.empty()) {
    DINGO_LOG_IF(INFO, FLAGS_dingo_log_switch_txn_detail)
        << "[txn]Scan last_lock_key_ and last_write_key_ are empty, start_ts: " << start_ts_
        << ", seek_ts: " << seek_ts_ << ", key_: " << Helper::StringToHex(key_);

    if (!lock_iter_->Valid() && !write_iter_->Valid()) {
      DINGO_LOG_IF(INFO, FLAGS_dingo_log_switch_txn_detail)
          << "[txn]Scan lock_iter_ and write_iter_ are invalid, the iterator is finished, start_ts: " << start_ts_
          << ", seek_ts: " << seek_ts_ << ", key_: " << Helper::StringToHex(key_);
      key_.clear();
      return butil::Status::OK();
    }

    return butil::Status::OK();
  }

  if (last_lock_key_ <= key_ && last_write_key_ <= key_) {
    DINGO_LOG_IF(INFO, FLAGS_dingo_log_switch_txn_detail)
        << "[txn]Scan last_lock_key_ <= key_ && last_write_key_ <= key_, no key found, start_ts: " << start_ts_
        << ", seek_ts: " << seek_ts_ << ", last_lock_key: " << Helper::StringToHex(last_lock_key_)
        << ", last_write_key: " << Helper::StringToHex(last_write_key_) << ", key_: " << Helper::StringToHex(key_);
    key_.clear();
    return butil::Status::OK();
  }

  auto ret = GetCurrentValue();
  if (ret.ok()) {
    DINGO_LOG_IF(INFO, FLAGS_dingo_log_switch_txn_detail)
        << "[txn]GetCurrentValue OK, key_: " << Helper::StringToHex(key_) << ", value_: " << Helper::StringToHex(value_)
        << ", start_ts: " << start_ts_ << ", seek_ts: " << seek_ts_;
    return butil::Status::OK();
  } else if (ret.error_code() == pb::error::Errno::ETXN_LOCK_CONFLICT) {
    DINGO_LOG(INFO) << "[txn]GetCurrentValue failed, errcode: " << ret.error_code() << ", errmsg: " << ret.error_str();
    return ret;
  } else {
    DINGO_LOG(ERROR) << "[txn]GetCurrentValue failed, errcode: " << ret.error_code() << ", errmsg: " << ret.error_str();
    return ret;
  }
}

butil::Status TxnIterator::GotoNextUserKeyInWriteIter(std::shared_ptr<Iterator> write_iter, std::string prev_user_key,
                                                      std::string &last_write_key) {
  while (write_iter->Valid()) {
    write_iter->Next();
    if (write_iter->Valid()) {
      int64_t commit_ts;
      auto ret = mvcc::Codec::DecodeKey(write_iter->Key(), last_write_key, commit_ts);
      if (!ret) {
        DINGO_LOG(FATAL) << "[txn]Scan decode txn key failed, write_iter->key: "
                         << Helper::StringToHex(write_iter->Key());
      }

      if (last_write_key > prev_user_key) {
        break;
      }
    }
  }

  return butil::Status::OK();
}

std::string TxnIterator::GetUserKey(std::shared_ptr<Iterator> write_iter) {
  std::string user_key;
  if (write_iter->Valid()) {
    int64_t commit_ts;
    auto ret = mvcc::Codec::DecodeKey(write_iter->Key(), user_key, commit_ts);
    if (!ret) {
      DINGO_LOG(FATAL) << "[txn]GetUserKey failed, write_iter->key: " << Helper::StringToHex(write_iter->Key());
    }
  }

  return std::move(user_key);
}

butil::Status TxnIterator::GetUserValueInWriteIter(std::shared_ptr<Iterator> write_iter, RawEngine::ReaderPtr reader,
                                                   pb::store::IsolationLevel isolation_level, int64_t seek_ts,
                                                   int64_t start_ts, const std::string &user_key,
                                                   std::string &last_write_key, bool &is_value_found,
                                                   std::string &user_value) {
  is_value_found = false;
  while (write_iter->Valid()) {
    int64_t commit_ts;
    auto ret1 = mvcc::Codec::DecodeKey(write_iter->Key(), last_write_key, commit_ts);
    if (!ret1) {
      DINGO_LOG(FATAL) << "[txn]Scan decode txn key failed, write_iter->key: " << Helper::StringToHex(write_iter->Key())
                       << ", start_ts: " << start_ts << ", seek_ts: " << seek_ts;
    }

    if (last_write_key > user_key) {
      DINGO_LOG_IF(INFO, FLAGS_dingo_log_switch_txn_detail)
          << "[txn]Scan last_write_key > user_key, means no value, start_ts: " << start_ts << ", seek_ts: " << seek_ts
          << ", last_write_key: " << Helper::StringToHex(last_write_key)
          << ", user_key: " << Helper::StringToHex(user_key);
      return butil::Status::OK();
    }

    // check isolation_level
    if (isolation_level == pb::store::IsolationLevel::SnapshotIsolation) {
      if (commit_ts > start_ts) {
        DINGO_LOG_IF(INFO, FLAGS_dingo_log_switch_txn_detail)
            << "[txn]Scan commit_ts > start_ts, means this value is not accepted, will go to next, start_ts: "
            << start_ts << ", commit_ts: " << commit_ts << ", user_key: " << Helper::StringToHex(user_key);
        write_iter->Next();

        // we need to setup is_value_found to true, so that the caller can go to next user_key
        // is_value_found means the value is found, not means the value is valid
        // the user_value is not valid, so we need to go to next user_key
        is_value_found = true;
        user_value = std::string();
        continue;
      }
    } else if (isolation_level == pb::store::IsolationLevel::ReadCommitted) {
      DINGO_LOG_IF(INFO, FLAGS_dingo_log_switch_txn_detail)
          << "[txn]Scan RC, commit_ts: " << commit_ts << ", start_ts: " << start_ts << ", seek_ts: " << seek_ts
          << ", user_key: " << Helper::StringToHex(user_key);
    } else {
      DINGO_LOG(ERROR) << "[txn]BatchGet invalid isolation_level: " << isolation_level;
      return butil::Status(pb::error::Errno::EILLEGAL_PARAMTETERS, "invalid isolation_level");
    }

    pb::store::WriteInfo write_info;
    auto ret2 = write_info.ParseFromArray(write_iter->Value().data(), write_iter->Value().size());
    if (!ret2) {
      DINGO_LOG(FATAL) << "[txn]Scan parse write info failed, write_key: " << Helper::StringToHex(write_iter->Key())
                       << ", write_value(hex): " << Helper::StringToHex(write_iter->Value());
    }

    if (write_info.op() == pb::store::Op::Delete) {
      // if op is delete, value is null
      user_value = std::string();

      // before return, go to next user_key
      GotoNextUserKeyInWriteIter(write_iter, last_write_key, last_write_key);
      is_value_found = true;
      return butil::Status::OK();
    } else if (write_info.op() == pb::store::Op::Rollback) {
      // if op is rollback, go to next write
      write_iter->Next();

      // we need to setup is_value_found to true, so that the caller can go to next user_key
      // is_value_found means the value is found, not means the value is valid
      // the user_value is not valid, so we need to go to next user_key
      is_value_found = true;
      user_value = std::string();
    } else if (write_info.op() == pb::store::Op::Put) {
      // use write_ts to get data from data_cf
      if (!write_info.short_value().empty()) {
        user_value = write_info.short_value();

        // before return, go to next user_key
        GotoNextUserKeyInWriteIter(write_iter, last_write_key, last_write_key);
        is_value_found = true;
        return butil::Status::OK();
      } else {
        auto ret3 =
            reader->KvGet(Constant::kTxnDataCF, mvcc::Codec::EncodeKey(user_key, write_info.start_ts()), user_value);
        if (!ret3.ok() && ret3.error_code() != pb::error::Errno::EKEY_NOT_FOUND) {
          DINGO_LOG(FATAL) << "[txn]Scan read data failed, key: " << Helper::StringToHex(user_key)
                           << ", status: " << ret3.error_str();
          return butil::Status(pb::error::Errno::EINTERNAL, "read data failed");
        } else if (ret3.error_code() == pb::error::Errno::EKEY_NOT_FOUND) {
          DINGO_LOG(ERROR) << "[txn]Scan read data failed, data is illegally not found, key: "
                           << Helper::StringToHex(user_key) << ", status: " << ret3.error_str()
                           << ", ts: " << write_info.start_ts();
          return butil::Status(pb::error::Errno::EINTERNAL, "data is illegally not found");
        } else {
          // before return, go to next user_key
          GotoNextUserKeyInWriteIter(write_iter, last_write_key, last_write_key);
          is_value_found = true;
          return ret3;
        }
      }
    } else {
      DINGO_LOG_IF(INFO, FLAGS_dingo_log_switch_txn_detail)
          << "[txn]Scan write_iter meet illegal op, start_ts: " << start_ts << ", seek_ts: " << seek_ts
          << ", last_write_key: " << Helper::StringToHex(last_write_key)
          << ", tmp_key: " << Helper::StringToHex(user_key) << ", write_info.op: " << write_info.op();
      write_iter->Next();
    }
  }

  return butil::Status::OK();
}

butil::Status TxnIterator::GetCurrentValue() {
  bool check_lock_cf_first = false;

  CHECK(!(last_write_key_.empty() && last_lock_key_.empty()));

  if (last_write_key_.empty()) {
    check_lock_cf_first = true;
  } else if (!last_lock_key_.empty()) {
    if (last_lock_key_ <= last_write_key_) {
      check_lock_cf_first = true;
    } else if (!write_iter_->Valid()) {
      check_lock_cf_first = true;
    }
  }

  if (check_lock_cf_first) {
    key_ = last_lock_key_;

    // get lock info
    pb::store::LockInfo lock_info;
    auto lock_value = lock_iter_->Value();
    auto ret1 = lock_info.ParseFromArray(lock_value.data(), lock_value.size());
    if (!ret1) {
      DINGO_LOG(FATAL) << "[txn]Scan parse lock info failed, lock_key: " << Helper::StringToHex(lock_iter_->Key())
                       << ", lock_value(hex): " << Helper::StringToHex(lock_value);
    }

    auto is_lock_conflict =
        TxnEngineHelper::CheckLockConflict(lock_info, isolation_level_, start_ts_, resolved_locks_, txn_result_info_);
    if (is_lock_conflict) {
      DINGO_LOG(WARNING) << "[txn]Scan CheckLockConflict return conflict, key: " << Helper::StringToHex(lock_info.key())
                         << ", isolation_level: " << isolation_level_ << ", start_ts: " << start_ts_
                         << ", seek_ts: " << seek_ts_ << ", lock_info: " << lock_info.ShortDebugString()
                         << ", txn_result_info: " << txn_result_info_.ShortDebugString();
      key_.clear();
      value_.clear();
      return butil::Status(pb::error::Errno::ETXN_LOCK_CONFLICT, "lock conflict");
    }

    // if lock_key == write_key, then we can get data from write_cf
    if (last_lock_key_ == last_write_key_) {
      bool is_value_found = false;
      butil::Status status = GetUserValueInWriteIter(write_iter_, reader_, isolation_level_, seek_ts_, start_ts_, key_,
                                                     last_write_key_, is_value_found, value_);
      if (!status.ok()) {
        key_.clear();
        value_.clear();
        std::string s = fmt::format("[txn]Scan get user value in write_iter failed, key: {}, status: {}",
                                    Helper::StringToHex(key_), status.error_str());
        DINGO_LOG(ERROR) << s;
        return status;
      }

      if (is_value_found) {
        return butil::Status::OK();
      } else {
        // no valid value is found, so the txn iterator will be invalid
        // clear the key_ to make the txn iterator invalid
        key_.clear();
        return butil::Status::OK();
      }
    } else {
      // lock_key < write_key, there is no data
      return butil::Status::OK();
    }
  } else {
    key_ = last_write_key_;

    bool is_value_found = false;
    butil::Status status = GetUserValueInWriteIter(write_iter_, reader_, isolation_level_, seek_ts_, start_ts_, key_,
                                                   last_write_key_, is_value_found, value_);
    if (!status.ok()) {
      key_.clear();
      value_.clear();
      std::string s = fmt::format("[txn]Scan get user value in write_iter failed, key: {}, status: {}",
                                  Helper::StringToHex(key_), status.error_str());
      DINGO_LOG(ERROR) << s;
      return status;
    }

    if (is_value_found) {
      return butil::Status::OK();
    } else {
      // no valid value is found, so the txn iterator will be invalid
      // clear the key_ to make the txn iterator invalid
      key_.clear();
      return butil::Status::OK();
    }
  }

  return butil::Status::OK();
}

bool TxnIterator::Valid(pb::store::TxnResultInfo &txn_result_info) {
  if (txn_result_info_.ByteSizeLong() > 0) {
    txn_result_info = txn_result_info_;
    return false;
  }

  if (key_.empty()) {
    return false;
  }

  return true;
}

std::string TxnIterator::Key() { return key_; }

std::string TxnIterator::Value() { return value_; }

bool TxnEngineHelper::CheckLockConflict(const pb::store::LockInfo &lock_info, pb::store::IsolationLevel isolation_level,
                                        int64_t start_ts, const std::set<int64_t> &resolved_locks,
                                        pb::store::TxnResultInfo &txn_result_info) {
  DINGO_LOG_IF(INFO, FLAGS_dingo_log_switch_txn_detail)
      << "[txn]CheckLockConflict lock_info: " << lock_info.ShortDebugString()
      << ", isolation_level: " << isolation_level << ", start_ts: " << start_ts
      << ", resolved_locks size: " << resolved_locks.size();

  // if lock_info is resolved, return false, means the executor has used CheckTxnStatus to check the lock_info and
  // updated the min_commit_ts of the primary lock.
  if (!resolved_locks.empty() && resolved_locks.find(lock_info.lock_ts()) != resolved_locks.end()) {
    return false;
  }
  // Ignore lock when min_commit_ts > ts
  if (lock_info.min_commit_ts() > start_ts) {
    return false;
  }

  if (lock_info.lock_ts() > 0) {
    if (isolation_level == pb::store::IsolationLevel::SnapshotIsolation) {
      // for pessimistic, check for_update_ts
      if (lock_info.for_update_ts() > 0) {
        if (lock_info.for_update_ts() < start_ts) {
          // for_update_ts < start_ts, return lock_info
          *(txn_result_info.mutable_locked()) = lock_info;
          return true;
        }
      } else {
        if (lock_info.lock_ts() < start_ts) {
          // lock_ts < start_ts, return lock_info
          *(txn_result_info.mutable_locked()) = lock_info;
          return true;
        }
      }
      return false;

    } else if (isolation_level == pb::store::IsolationLevel::ReadCommitted) {
      // for pessimistic lock, if just on lock stage, there is no confict
      // if on prewrite stage, need to check the for_update_ts
      // for optimistic lock, need to check the lock_ts
      if (lock_info.for_update_ts() > 0) {
        if (lock_info.lock_type() == pb::store::Lock) {
          return false;
        }

        if (lock_info.for_update_ts() < start_ts) {
          // for_update_ts < start_ts, return lock_info
          *(txn_result_info.mutable_locked()) = lock_info;
          return true;
        }
        return false;
      }
    } else {
      DINGO_LOG(FATAL) << "[txn]CheckLockConflict invalid isolation_level: " << isolation_level;
    }
  }

  return false;
}

bvar::LatencyRecorder g_txn_scan_lock_latency("dingo_txn_scan_lock");

class TxnScanLockStreamState;
using TxnScanLockStreamStatePtr = std::shared_ptr<TxnScanLockStreamState>;

class TxnScanLockStreamState : public StreamState {
 public:
  TxnScanLockStreamState(IteratorPtr iter) : iter(iter) {}
  ~TxnScanLockStreamState() override = default;

  static TxnScanLockStreamStatePtr New(RawEnginePtr engine, const pb::common::Range &range) {
    IteratorOptions iter_options;
    iter_options.lower_bound = mvcc::Codec::EncodeKey(range.start_key(), Constant::kLockVer);
    iter_options.upper_bound = mvcc::Codec::EncodeKey(range.end_key(), Constant::kLockVer);

    auto iter = engine->Reader()->NewIterator(Constant::kTxnLockCF, iter_options);
    if (iter == nullptr) {
      return nullptr;
    }
    iter->Seek(iter_options.lower_bound);
    return std::make_shared<TxnScanLockStreamState>(iter);
  }

  IteratorPtr iter;
};

butil::Status TxnEngineHelper::ScanLockInfo(StreamPtr stream, RawEnginePtr engine, int64_t min_lock_ts,
                                            int64_t max_lock_ts, const pb::common::Range &range, int64_t limit,
                                            std::vector<pb::store::LockInfo> &lock_infos, bool &has_more,
                                            std::string &end_scan_key) {
  BvarLatencyGuard bvar_guard(&g_txn_scan_lock_latency);

  DINGO_LOG_IF(INFO, FLAGS_dingo_log_switch_txn_detail)
      << fmt::format("[txn][{}] ScanLockInfo lock_ts: [{},{}] range: {} limit: {}.", stream->StreamId(), min_lock_ts,
                     max_lock_ts, Helper::RangeToString(range), limit);

  auto stream_state = std::dynamic_pointer_cast<TxnScanLockStreamState>(
      stream->GetOrNewStreamState([&]() -> StreamStatePtr { return TxnScanLockStreamState::New(engine, range); }));
  if (stream_state == nullptr || stream_state->iter == nullptr) {
    return butil::Status(pb::error::Errno::EINTERNAL, "cannot create lock iterator");
  }
  IteratorPtr iter = stream_state->iter;

  auto stop_checker = [&stream](size_t size, size_t bytes) -> bool { return stream->Check(size, bytes); };
  size_t bytes = 0;
  while (iter->Valid()) {
    auto lock_value = iter->Value();
    pb::store::LockInfo lock_info;
    if (!lock_info.ParseFromArray(lock_value.data(), lock_value.size()) || lock_info.key().empty() ||
        iter->Key() != mvcc::Codec::EncodeKey(lock_info.key(), Constant::kLockVer)) {
      DINGO_LOG(ERROR) << "[txn]Invalid lock record: " << Helper::StringToHex(iter->Key());
      return butil::Status(pb::error::Errno::EINTERNAL, "invalid lock record");
    }

    end_scan_key = lock_info.key();

    DINGO_LOG_IF(INFO, FLAGS_dingo_log_switch_txn_detail)
        << fmt::format("[txn][{}] get lock_info lock_ts: {} lock_info: {} iter->key: {} lock_key: {}.",
                       stream->StreamId(), lock_info.lock_ts(), lock_info.ShortDebugString(),
                       Helper::StringToHex(iter->Key()), Helper::StringToHex(lock_info.key()));

    // if lock is not exist, nothing to do
    if (lock_info.lock_ts() == 0) {
      DINGO_LOG(WARNING) << fmt::format("[txn][{}] txn_not_found with lock_info empty, iter->key: {}.",
                                        stream->StreamId(), Helper::StringToHex(iter->Key()));
      iter->Next();
      continue;
    }

    if (lock_info.lock_ts() < min_lock_ts || lock_info.lock_ts() >= max_lock_ts) {
      DINGO_LOG(WARNING) << fmt::format(
          "[txn][{}] txn_not_found with lock_info.lock_ts not in range, iter->key:  lock_ts: [{},{}] lock_info: {}.",
          stream->StreamId(), Helper::StringToHex(iter->Key()), min_lock_ts, max_lock_ts, lock_info.ShortDebugString());
      iter->Next();
      continue;
    }

    DINGO_LOG_IF(INFO, FLAGS_dingo_log_switch_txn_detail)
        << fmt::format("[txn][{}] ScanLock push_back lock_info: {}.", stream->StreamId(), lock_info.ShortDebugString());

    bytes += lock_info.ByteSizeLong();
    lock_infos.push_back(std::move(lock_info));

    if (stop_checker(lock_infos.size(), bytes)) {
      has_more = true;

      DINGO_LOG_IF(INFO, FLAGS_dingo_log_switch_txn_detail) << fmt::format(
          "[txn][{}] ScanLockInfo has_more: {} lock_infos size: {} limit: {} max_scan_lock_limit: {} "
          "max_scan_memory_size: {}.",
          stream->StreamId(), has_more, lock_infos.size(), limit, FLAGS_stream_message_max_limit_size, bytes,
          FLAGS_stream_message_max_bytes);
      break;
    }

    iter->Next();
  }

  return iter->Status();
}

bvar::LatencyRecorder g_txn_batch_get_latency("dingo_txn_batch_get");

butil::Status TxnEngineHelper::BatchGet(RawEnginePtr engine, const pb::store::IsolationLevel &isolation_level,
                                        int64_t start_ts, const std::vector<std::string> &keys,
                                        const std::set<int64_t> &resolved_locks,
                                        pb::store::TxnResultInfo &txn_result_info,
                                        std::vector<pb::common::KeyValue> &kvs) {
  BvarLatencyGuard bvar_guard(&g_txn_batch_get_latency);

  DINGO_LOG_IF(INFO, FLAGS_dingo_log_switch_txn_detail)
      << "[txn]BatchGet keys_count: " << keys.size() << ", isolation_level: " << isolation_level
      << ", start_ts: " << start_ts << ", first_key: " << Helper::StringToHex(keys[0])
      << ", last_key: " << Helper::StringToHex(keys[keys.size() - 1]);

  if (keys.empty()) {
    return butil::Status::OK();
  }

  if (engine == nullptr) {
    DINGO_LOG(FATAL) << "[txn]BatchGet engine is null";
  }

  if (!kvs.empty()) {
    return butil::Status(pb::error::Errno::EILLEGAL_PARAMTETERS, "kvs is not empty");
  }

  if (keys.size() > FLAGS_max_batch_get_count) {
    DINGO_LOG(ERROR) << "[txn]BatchGet keys_count: " << keys.size()
                     << " is too large, max_batch_get_count: " << FLAGS_max_batch_get_count;
    return butil::Status(pb::error::Errno::EILLEGAL_PARAMTETERS, "keys_count is too large");
  }

  if (isolation_level != pb::store::SnapshotIsolation && isolation_level != pb::store::ReadCommitted) {
    DINGO_LOG(ERROR) << "[txn]BatchGet invalid isolation_level: " << isolation_level;
    return butil::Status(pb::error::Errno::EILLEGAL_PARAMTETERS, "invalid isolation_level");
  }

  if (txn_result_info.ByteSizeLong() > 0) {
    return butil::Status(pb::error::Errno::EILLEGAL_PARAMTETERS, "txn_result_info is not empty");
  }

  TxnReader txn_reader(engine);
  auto ret_init = txn_reader.Init();
  if (!ret_init.ok()) {
    DINGO_LOG(ERROR) << "[txn]BatchGet txn_reader.Init failed, status: " << ret_init.error_str();
    return butil::Status(pb::error::Errno::EINTERNAL, "txn_reader.Init failed");
  }

  int64_t response_memory_size = 0;

  auto write_iter = txn_reader.GetWriteIter();
  if (write_iter == nullptr) {
    DINGO_LOG(ERROR) << "[txn]BatchGet GetWriteIter failed, start_ts: " << start_ts;
    return butil::Status(pb::error::Errno::EINTERNAL, "GetWriteIter failed");
  }

  // for every key in keys, get lock info, if lock_ts < start_ts, return LockInfo
  // else find the latest write below our start_ts
  // then read data from data_cf
  for (const auto &key : keys) {
    pb::common::KeyValue kv;
    kv.set_key(key);

    pb::store::LockInfo lock_info;
    auto ret = txn_reader.GetLockInfo(key, lock_info);
    if (!ret.ok()) {
      DINGO_LOG(FATAL) << "[txn]BatchGet GetLockInfo failed, key: " << Helper::StringToHex(key)
                       << ", status: " << ret.error_str();
    }

    auto is_lock_conflict = CheckLockConflict(lock_info, isolation_level, start_ts, resolved_locks, txn_result_info);
    if (is_lock_conflict) {
      DINGO_LOG(WARNING) << "[txn]BatchGet CheckLockConflict return conflict, key: " << Helper::StringToHex(key)
                         << ", isolation_level: " << isolation_level << ", start_ts: " << start_ts
                         << ", lock_info: " << lock_info.ShortDebugString()
                         << ", txn_result_info: " << txn_result_info.ShortDebugString();
      return butil::Status::OK();
    }

    int64_t iter_start_ts;
    bool is_valid = false;
    if (isolation_level == pb::store::IsolationLevel::SnapshotIsolation) {
      iter_start_ts = start_ts;
    } else if (isolation_level == pb::store::IsolationLevel::ReadCommitted) {
      iter_start_ts = Constant::kMaxVer;
    } else {
      DINGO_LOG(ERROR) << "[txn]BatchGet invalid isolation_level: " << isolation_level;
      return butil::Status(pb::error::Errno::EILLEGAL_PARAMTETERS, "invalid isolation_level");
    }

    DINGO_LOG_IF(INFO, FLAGS_dingo_log_switch_txn_detail)
        << "key: " << Helper::StringToHex(key) << ", iter_start_ts: " << iter_start_ts;

    IteratorOptions iter_options;
    iter_options.lower_bound = mvcc::Codec::EncodeKey(key, iter_start_ts);
    iter_options.upper_bound = mvcc::Codec::EncodeKey(key, 0);

    DINGO_LOG_IF(INFO, FLAGS_dingo_log_switch_txn_detail)
        << "iter_options.lower_bound: " << Helper::StringToHex(iter_options.lower_bound)
        << ", iter_options.upper_bound: " << Helper::StringToHex(iter_options.upper_bound);

    // check isolation level and return value
    write_iter->Seek(iter_options.lower_bound);
    while (write_iter->Valid() && write_iter->Key() < iter_options.upper_bound) {
      if (write_iter->Key().length() <= 8) {
        DINGO_LOG(ERROR) << ", invalid write_key, key: " << Helper::StringToHex(write_iter->Key())
                         << ", start_ts: " << start_ts
                         << ", write_key is less than 8 bytes: " << Helper::StringToHex(write_iter->Key());
        return butil::Status(pb::error::Errno::EINTERNAL, "invalid write_key");
      }
      std::string write_key;
      int64_t write_ts;
      mvcc::Codec::DecodeKey(write_iter->Key(), write_key, write_ts);

      bool is_valid = false;
      if (isolation_level == pb::store::IsolationLevel::SnapshotIsolation) {
        if (write_ts <= start_ts) {
          is_valid = true;
        }
      } else if (isolation_level == pb::store::IsolationLevel::ReadCommitted) {
        is_valid = true;
      } else {
        DINGO_LOG(ERROR) << "[txn]BatchGet invalid isolation_level: " << isolation_level;
        return butil::Status(pb::error::Errno::EILLEGAL_PARAMTETERS, "invalid isolation_level");
      }

      if (is_valid) {
        // write_ts <= start_ts, return write_info
        pb::store::WriteInfo write_info;
        auto ret = write_info.ParseFromArray(write_iter->Value().data(), write_iter->Value().size());
        if (!ret) {
          DINGO_LOG(FATAL) << "[txn]BatchGet parse write info failed, key: " << Helper::StringToHex(key)
                           << ", write_key: " << Helper::StringToHex(write_iter->Key())
                           << ", write_value(hex): " << Helper::StringToHex(write_iter->Value());
        }

        // check the op type of write_info
        if (write_info.op() == pb::store::Op::Rollback) {
          DINGO_LOG_IF(INFO, FLAGS_dingo_log_switch_txn_detail)
              << "[txn]BatchGet write_info.op() == pb::store::Op::Rollback, go to next line, key: "
              << Helper::StringToHex(key) << ", write_key: " << Helper::StringToHex(write_iter->Key())
              << ", write_info: " << write_info.ShortDebugString();
          // goto next write line
          write_iter->Next();
          continue;
        } else if (write_info.op() == pb::store::Op::Delete) {
          // if op is delete, value is null
          DINGO_LOG_IF(INFO, FLAGS_dingo_log_switch_txn_detail)
              << "[txn]BatchGet write_info.op() == pb::store::Op::Delete, so value is null, key: "
              << Helper::StringToHex(key) << ", write_key: " << Helper::StringToHex(write_iter->Key())
              << ", write_info: " << write_info.ShortDebugString();
          kv.set_value(std::string());
          break;
        } else if (write_info.op() != pb::store::Op::Put) {
          DINGO_LOG(ERROR) << "[txn]BatchGet meet invalid write_info.op: " << write_info.op()
                           << ", key: " << Helper::StringToHex(key)
                           << ", write_info: " << write_info.ShortDebugString();
          return butil::Status(pb::error::Errno::EINTERNAL, "invalid write_info.op");
        }

        if (!write_info.short_value().empty()) {
          kv.set_value(write_info.short_value());
          break;
        }

        auto ret1 = txn_reader.GetDataValue(mvcc::Codec::EncodeKey(key, write_info.start_ts()), *kv.mutable_value());
        if (!ret1.ok() && ret1.error_code() != pb::error::Errno::EKEY_NOT_FOUND) {
          DINGO_LOG(FATAL) << "[txn]BatchGet read data failed, key: " << Helper::StringToHex(key)
                           << ", status: " << ret1.error_str();
        } else if (ret1.error_code() == pb::error::Errno::EKEY_NOT_FOUND) {
          DINGO_LOG(ERROR) << "[txn]BatchGet read data failed, data is illegally not found, key: "
                           << Helper::StringToHex(key) << ", status: " << ret1.error_str()
                           << ", ts: " << write_info.start_ts();
        }
        break;
      } else {
        DINGO_LOG_IF(INFO, FLAGS_dingo_log_switch_txn_detail)
            << "[txn]BatchGet is_valid = false, go to next line, write_ts: " << write_ts << " >= start_ts: " << start_ts
            << ", key: " << Helper::StringToHex(key) << ", write_key: " << Helper::StringToHex(write_iter->Key());
      }

      write_iter->Next();
    }

    kvs.emplace_back(kv);
    response_memory_size += kv.ByteSizeLong();

    if (response_memory_size >= FLAGS_max_batch_get_memory_size) {
      DINGO_LOG_IF(INFO, FLAGS_dingo_log_switch_txn_detail)
          << "[txn]BatchGet kvs.size: " << kvs.size() << ", response_memory_size: " << response_memory_size
          << ", max_batch_get_count: " << FLAGS_max_batch_get_count
          << ", max_batch_get_memory_size: " << FLAGS_max_batch_get_memory_size;
      break;
    }
  }

  return butil::Status::OK();
}

bvar::LatencyRecorder g_txn_scan_latency("dingo_txn_scan");

class TxnScanStreamState;
using TxnScanStreamStatePtr = std::shared_ptr<TxnScanStreamState>;

class TxnScanStreamState : public StreamState {
 public:
  TxnScanStreamState(TxnIteratorPtr iter) : iter(iter) {}
  ~TxnScanStreamState() override = default;

  static TxnScanStreamStatePtr New(TxnIteratorPtr iter) { return std::make_shared<TxnScanStreamState>(iter); }

  TxnIteratorPtr iter;
};

butil::Status TxnEngineHelper::Scan(StreamPtr stream, RawEnginePtr raw_engine,
                                    const pb::store::IsolationLevel &isolation_level, int64_t start_ts,
                                    const pb::common::Range &range, int64_t limit, bool key_only, bool is_reverse,
                                    const std::set<int64_t> &resolved_locks, bool disable_coprocessor,
                                    const pb::common::CoprocessorV2 &coprocessor,
                                    pb::store::TxnResultInfo &txn_result_info, std::vector<pb::common::KeyValue> &kvs,
                                    bool &has_more, std::string &end_scan_key) {
  BvarLatencyGuard bvar_guard(&g_txn_scan_latency);

  DINGO_LOG_IF(INFO, FLAGS_dingo_log_switch_txn_detail) << fmt::format(
      "[txn][{}] Scan start_ts: {} range: {} isolation_level: {} start_ts: {} limit: {} key_only: {} is_reverse: {} "
      "resolved_locks size: {} disable_coprocessor: {} coprocessor: {} txn_result_info: {}.",
      stream->StreamId(), start_ts, Helper::RangeToString(range), pb::store::IsolationLevel_Name(isolation_level),
      start_ts, limit, key_only, is_reverse, resolved_locks.size(), disable_coprocessor, coprocessor.ShortDebugString(),
      txn_result_info.ShortDebugString());

  if (isolation_level != pb::store::SnapshotIsolation && isolation_level != pb::store::ReadCommitted) {
    DINGO_LOG(ERROR) << fmt::format("[txn][{}] TxnScan invalid isolation_level: {}.", stream->StreamId(),
                                    pb::store::IsolationLevel_Name(isolation_level));
    return butil::Status(pb::error::Errno::EILLEGAL_PARAMTETERS, "invalid isolation_level");
  }

  if (!kvs.empty()) {
    return butil::Status(pb::error::Errno::EILLEGAL_PARAMTETERS, "kvs is not empty");
  }

  // get or new TxnIterator.
  StreamStatePtr current_stream_state = stream->StreamState();
  if (!current_stream_state) {
    DINGO_LOG_IF(INFO, FLAGS_dingo_log_switch_txn_detail) << fmt::format(
        "[txn][{}] Scan current_stream_state is null, need to create new TxnIterator.", stream->StreamId());

    auto iter = std::make_shared<TxnIterator>(raw_engine, range, start_ts, isolation_level, resolved_locks);
    butil::Status status = iter->Init();
    if (!status.ok()) {
      std::string s = fmt::format("[txn][{}] Scan init txn_iter failed, start_ts: {} range: {}  status: {}.",
                                  stream->StreamId(), start_ts, Helper::RangeToString(range), status.error_str());
      DINGO_LOG(ERROR) << s;
      return butil::Status(status.error_code(), s);
    }

    status = iter->Seek(range.start_key());
    if (!status.ok()) {
      if (status.error_code() == pb::error::Errno::ETXN_LOCK_CONFLICT) {
        DINGO_LOG(INFO) << fmt::format("[txn][{}] Scan seek meet lock conflict, start_ts: {} range: {}  status: {}.",
                                       stream->StreamId(), start_ts, Helper::RangeToString(range), status.error_str());

        CHECK(!iter->Valid(txn_result_info)) << fmt::format(
            "[txn][{}] Scan Seek meet pb::error::Errno::ETXN_LOCK_CONFLICT, but iter->Valid = true. txn_result_info: "
            "{}",
            stream->StreamId(), txn_result_info.DebugString());
        has_more = true;
        return butil::Status::OK();

      } else {
        std::string s = fmt::format("[txn][{}] Scan seek txn_iter failed, start_ts: {} range: {}  status: {}.",
                                    stream->StreamId(), start_ts, Helper::RangeToString(range), status.error_str());
        DINGO_LOG(ERROR) << s;
        return butil::Status(status.error_code(), s);
      }
    }

    StreamStatePtr new_stream_state = TxnScanStreamState::New(iter);
    stream->SetStreamState(new_stream_state);
  }  // if (!current_stream_state)

  TxnScanStreamStatePtr stream_state = std::dynamic_pointer_cast<TxnScanStreamState>(stream->StreamState());
  TxnIteratorPtr iter = stream_state->iter;
  CHECK(iter != nullptr) << fmt::format("[txn][{}] Scan stream_state->iter is nullptr.", stream->StreamId());

  RawCoprocessor::StopChecker stop_checker = [&stream](size_t size, size_t bytes) -> bool {
    return stream->Check(size, bytes);
  };

  if (!disable_coprocessor) {
    RawCoprocessorPtr txn_coprocessor = CoprocessorV2::New(Helper::GetKeyPrefix(range.start_key()));
    butil::Status status = txn_coprocessor->Open(CoprocessorPbWrapper{coprocessor});
    if (!status.ok()) {
      DINGO_LOG(ERROR) << fmt::format("[txn][{}] Scan coprocessor::Open failed, error: {}.", stream->StreamId(),
                                      status.error_cstr());
      return status;
    }

    status = txn_coprocessor->Execute(iter, key_only, is_reverse, stop_checker, txn_result_info, kvs, has_more);
    if (!status.ok()) {
      DINGO_LOG(ERROR) << fmt::format("[txn][{}] Scan coprocessor::Execute failed, error: {}.", stream->StreamId(),
                                      status.error_cstr());
      return status;
    }

    txn_coprocessor->Close();
    txn_coprocessor.reset();

  } else {
    size_t bytes = 0;
    while (iter->Valid(txn_result_info)) {
      auto key = iter->Key();
      auto value = iter->Value();

      pb::common::KeyValue kv;
      kv.set_key(key);
      if (!key_only) kv.set_value(value);
      bytes += kv.ByteSizeLong();
      kvs.push_back(std::move(kv));

      if (stop_checker(kvs.size(), bytes)) {
        has_more = true;

        DINGO_LOG_IF(INFO, FLAGS_dingo_log_switch_txn_detail) << fmt::format(
            "[txn][{}] ScanLockInfo has_more: {} kv size: {} limit: {} max_scan_lock_limit: {} response_memory_size: "
            "{} max_scan_memory_size: {}.",
            stream->StreamId(), has_more, kvs.size(), limit, FLAGS_stream_message_max_limit_size, bytes,
            FLAGS_stream_message_max_bytes);

        break;
      }

      butil::Status status = iter->Next();
      if (!status.ok()) {
        if (status.error_code() == pb::error::Errno::ETXN_LOCK_CONFLICT) {
          DINGO_LOG(INFO) << fmt::format("[txn][{}] Scan Next meet lock conflict, start_ts: {} range: {}  status: {}.",
                                         stream->StreamId(), start_ts, Helper::RangeToString(range),
                                         status.error_str());

          CHECK(!iter->Valid(txn_result_info)) << fmt::format(
              "[txn][{}] Scan Next meet pb::error::Errno::ETXN_LOCK_CONFLICT, but iter->Valid = true. txn_result_info: "
              "{}",
              stream->StreamId(), txn_result_info.DebugString());
          has_more = true;
          return butil::Status::OK();

        } else {
          std::string s = fmt::format("[txn][{}] Scan iter->Next() failed, start_ts: {} range: {}  status: {}.",
                                      stream->StreamId(), start_ts, Helper::RangeToString(range), status.error_str());
          DINGO_LOG(ERROR) << s;
          return butil::Status(status.error_code(), s);
        }
      }
    }
  }

  if (iter->Valid(txn_result_info)) {
    end_scan_key = iter->Key();
    butil::Status status = iter->Next();
    if (!status.ok()) {
      if (status.error_code() == pb::error::Errno::ETXN_LOCK_CONFLICT) {
        DINGO_LOG(INFO) << fmt::format("[txn][{}] Scan Next meet lock conflict, start_ts: {} range: {}  status: {}.",
                                       stream->StreamId(), start_ts, Helper::RangeToString(range), status.error_str());

        CHECK(!iter->Valid(txn_result_info)) << fmt::format(
            "[txn][{}] Scan Next meet pb::error::Errno::ETXN_LOCK_CONFLICT, but iter->Valid = true. txn_result_info: "
            "{}",
            stream->StreamId(), txn_result_info.DebugString());
        has_more = true;
        return butil::Status::OK();

      } else {
        std::string s = fmt::format("[txn][{}] Scan iter->Next() failed, start_ts: {} range: {}  status: {}.",
                                    stream->StreamId(), start_ts, Helper::RangeToString(range), status.error_str());
        DINGO_LOG(ERROR) << s;
        return butil::Status(status.error_code(), s);
      }
    }
  }

  return butil::Status::OK();
}

bvar::LatencyRecorder g_txn_pessimistic_lock_latency("dingo_txn_pessimistic_lock");

butil::Status TxnEngineHelper::PessimisticLock(RawEnginePtr raw_engine, std::shared_ptr<Engine> raft_engine,
                                               std::shared_ptr<Context> ctx,
                                               const std::vector<pb::store::Mutation> &mutations,
                                               const std::string &primary_lock, int64_t start_ts, int64_t lock_ttl,
                                               int64_t for_update_ts, bool return_values,
                                               std::vector<pb::common::KeyValue> &kvs) {
  BvarLatencyGuard bvar_guard(&g_txn_pessimistic_lock_latency);

  DINGO_LOG_IF(INFO, FLAGS_dingo_log_switch_txn_detail)
      << fmt::format("[txn][region({})] PessimisticLock, start_ts: {}", ctx->RegionId(), start_ts)
      << ", region_epoch: " << ctx->RegionEpoch().ShortDebugString() << ", mutations_size: " << mutations.size()
      << ", primary_lock: " << Helper::StringToHex(primary_lock) << ", lock_ttl: " << lock_ttl
      << ", for_update_ts: " << for_update_ts << ", return_values: " << return_values;

  if (BAIDU_UNLIKELY(mutations.size() > FLAGS_max_pessimistic_count)) {
    DINGO_LOG(ERROR) << fmt::format("[txn][region({})] PessimisticLock, start_ts: {}", ctx->RegionId(), start_ts)
                     << ", region_epoch: " << ctx->RegionEpoch().ShortDebugString()
                     << ", mutations_size: " << mutations.size()
                     << ", primary_lock: " << Helper::StringToHex(primary_lock) << ", lock_ttl: " << lock_ttl
                     << ", for_update_ts: " << for_update_ts << ", mutations.size() > FLAGS_max_pessimistic_count";
    return butil::Status(pb::error::Errno::EILLEGAL_PARAMTETERS,
                         "pessimistic lock mutations.size() > FLAGS_max_pessimistic_count");
  }

  std::vector<pb::common::KeyValue> kv_puts_lock;
  auto *response = dynamic_cast<pb::store::TxnPessimisticLockResponse *>(ctx->Response());
  if (response == nullptr) {
    DINGO_LOG(ERROR) << fmt::format("[txn][region({})] PessimisticLock, start_ts: {}", ctx->RegionId(), start_ts)
                     << ", for_update_ts: " << for_update_ts << ", response is nullptr";
    return butil::Status(pb::error::Errno::EINTERNAL, "response is nullptr");
  }

  auto *error = response->mutable_error();
  TxnReader txn_reader(raw_engine);
  auto ret_init = txn_reader.Init();
  if (!ret_init.ok()) {
    DINGO_LOG(ERROR) << fmt::format("[txn][region({})] PessimisticLock, start_ts: {}", ctx->RegionId(), start_ts)
                     << ", init txn_reader failed, status: " << ret_init.error_str();
    return butil::Status(pb::error::Errno::EINTERNAL, "init txn_reader failed");
  }

  // for every mutation, check and do lock, if any one of the mutation is failed, the whole lock is failed
  // 1. check if a lock is exists:
  for (const auto &mutation : mutations) {
    if (mutation.op() != pb::store::Op::Lock) {
      DINGO_LOG(ERROR) << fmt::format("[txn][region({})] PessimisticLock,", ctx->RegionId())
                       << ", invalid mutation op, op: " << mutation.op();
      error->set_errcode(pb::error::Errno::EILLEGAL_PARAMTETERS);
      error->set_errmsg("invalid mutation op");
      return butil::Status(pb::error::Errno::EILLEGAL_PARAMTETERS, "invalid mutation op");
    }

    // 1.check if the key is locked
    //   if the key is locked, return LockInfo
    pb::store::LockInfo lock_info;
    auto ret = txn_reader.GetLockInfo(mutation.key(), lock_info);
    if (!ret.ok()) {
      // Now we need to fatal exit to prevent data inconsistency between raft peers
      DINGO_LOG(ERROR) << fmt::format("[txn][region({})] PessimisticLock, start_ts: {}", ctx->RegionId(), start_ts)
                       << ", get lock info failed, key: " << Helper::StringToHex(mutation.key())
                       << ", status: " << ret.error_str();

      error->set_errcode(static_cast<pb::error::Errno>(ret.error_code()));
      error->set_errmsg(ret.error_str());

      // need response to client
      return ret;
    }

    if (!lock_info.primary_lock().empty()) {
      if (lock_info.for_update_ts() == 0) {
        // this is a optimistic lock, return lock_info
        DINGO_LOG(ERROR) << fmt::format("[txn][region({})] PessimisticLock,", ctx->RegionId())
                         << ", key: " << Helper::StringToHex(mutation.key())
                         << " is locked by optimistic lock, lock_info: " << lock_info.ShortDebugString();
        // return lock_info
        *response->add_txn_result()->mutable_locked() = lock_info;
        continue;
      } else if (lock_info.lock_ts() == start_ts) {
        if (lock_info.for_update_ts() == for_update_ts) {
          // this is same pessimistic lock request, just do nothing.
          DINGO_LOG_IF(INFO, FLAGS_dingo_log_switch_txn_detail)
              << fmt::format("[txn][region({})] PessimisticLock,", ctx->RegionId())
              << ", key: " << Helper::StringToHex(mutation.key())
              << " is locked by self, lock_info: " << lock_info.ShortDebugString();

          if (return_values) {
            pb::store::WriteInfo write_info;
            auto ret2 = txn_reader.GetOldValue(mutation.key(), start_ts, false, write_info, kvs);
            if (!ret2.ok()) {
              // Now we need to fatal exit to prevent data inconsistency between raft peers
              DINGO_LOG(ERROR) << fmt::format("[txn][region({})] PessimisticLock, start_ts: {}", ctx->RegionId(),
                                              start_ts)
                               << ", get old value failed, key: " << Helper::StringToHex(mutation.key())
                               << ", status: " << ret2.error_str();

              error->set_errcode(static_cast<pb::error::Errno>(ret2.error_code()));
              error->set_errmsg(ret2.error_str());

              // need response to client
              return ret2;
            }
          }

          continue;
        } else if (lock_info.for_update_ts() < for_update_ts) {
          // this is a same pessimistic lock with a new for_update_ts, we need to update the lock
          pb::common::KeyValue kv;
          kv.set_key(mvcc::Codec::EncodeKey(mutation.key(), Constant::kLockVer));

          lock_info.set_primary_lock(primary_lock);
          lock_info.set_lock_ts(start_ts);
          lock_info.set_for_update_ts(for_update_ts);
          lock_info.set_key(mutation.key());
          lock_info.set_lock_ttl(lock_ttl);
          lock_info.set_lock_type(pb::store::Op::Lock);
          lock_info.set_extra_data(mutation.value());
          kv.set_value(lock_info.SerializeAsString());
          kv_puts_lock.push_back(kv);

          if (return_values) {
            pb::store::WriteInfo write_info;
            auto ret3 = txn_reader.GetOldValue(mutation.key(), start_ts, false, write_info, kvs);
            if (!ret3.ok()) {
              // Now we need to fatal exit to prevent data inconsistency between raft peers
              DINGO_LOG(ERROR) << fmt::format("[txn][region({})] PessimisticLock, start_ts: {}", ctx->RegionId(),
                                              start_ts)
                               << ", get old value failed, key: " << Helper::StringToHex(mutation.key())
                               << ", status: " << ret3.error_str();

              error->set_errcode(static_cast<pb::error::Errno>(ret3.error_code()));
              error->set_errmsg(ret3.error_str());

              // need response to client
              return ret3;
            }
          }
        } else {
          // lock_info.for_update_ts() > for_update_ts, this is a illegal request, we return lock_info
          DINGO_LOG(ERROR) << fmt::format("[txn][region({})] PessimisticLock,", ctx->RegionId())
                           << ", key: " << Helper::StringToHex(mutation.key())
                           << " is locked by pessimistic with larger for_update_ts, lock_info: "
                           << lock_info.ShortDebugString();

          // return lock_info
          *response->add_txn_result()->mutable_locked() = lock_info;
          continue;
        }
      } else {
        // this is a lock conflict, return lock_info
        DINGO_LOG_IF(INFO, FLAGS_dingo_log_switch_txn_detail)
            << fmt::format("[txn][region({})] PessimisticLock,", ctx->RegionId())
            << ", key: " << Helper::StringToHex(mutation.key())
            << " is locked conflict, lock_info: " << lock_info.ShortDebugString();

        // add txn_result for response
        // setup lock_info
        *response->add_txn_result()->mutable_locked() = lock_info;

        DINGO_LOG_IF(INFO, FLAGS_dingo_log_switch_txn_detail)
            << fmt::format("[txn][region({})] PessimisticLock,", ctx->RegionId())
            << ", lock_conflict, key: " << Helper::StringToHex(mutation.key())
            << ", lock_info: " << lock_info.ShortDebugString();

        // need response to client
        continue;
      }
    } else {
      // there is not lock exists, we need to check if for_update_ts will confict with commit_ts
      pb::store::WriteInfo write_info;
      int64_t commit_ts = 0;
      int64_t min_commit_ts = start_ts;
      if (return_values) {
        min_commit_ts = 0;
      }
      auto ret4 = txn_reader.GetWriteInfo(min_commit_ts, Constant::kMaxVer, 0, mutation.key(), false, true, true,
                                          write_info, commit_ts);
      if (!ret4.ok()) {
        DINGO_LOG(ERROR) << fmt::format("[txn][region({})] PessimisticLock,", ctx->RegionId())
                         << ", get write info failed, key: " << Helper::StringToHex(mutation.key())
                         << ", min_commit_ts: " << min_commit_ts << ", status: " << ret4.error_str();
        error->set_errcode(static_cast<pb::error::Errno>(ret4.error_code()));
        error->set_errmsg(ret4.error_str());
        return ret4;
      }
      if (commit_ts >= for_update_ts) {
        DINGO_LOG_IF(INFO, FLAGS_dingo_log_switch_txn_detail)
            << "find this transaction is committed,return  WriteConflict with for_update_ts: " << for_update_ts
            << ", start_ts: " << start_ts << ", commit_ts: " << commit_ts
            << ", write_info: " << write_info.ShortDebugString();

        // pessimistic lock meet write_conflict here
        // add txn_result for response
        // setup write_conflict ( this may not be necessary, when lock_info is set)
        auto *txn_result = response->add_txn_result();
        auto *write_conflict = txn_result->mutable_write_conflict();
        write_conflict->set_reason(::dingodb::pb::store::WriteConflict_Reason::WriteConflict_Reason_PessimisticRetry);
        write_conflict->set_start_ts(start_ts);
        write_conflict->set_conflict_ts(commit_ts);
        write_conflict->set_key(mutation.key());
        write_conflict->set_primary_key(lock_info.primary_lock());

        DINGO_LOG_IF(INFO, FLAGS_dingo_log_switch_txn_detail)
            << fmt::format("[txn][region({})] PessimisticLock,", ctx->RegionId())
            << ", write_conflict, start_ts: " << start_ts << ", commit_ts: " << commit_ts
            << ", write_info: " << write_info.ShortDebugString();

        continue;
      } else {
        // there is no lock and no write_confict, we can do lock
        pb::common::KeyValue kv;
        kv.set_key(mvcc::Codec::EncodeKey(mutation.key(), Constant::kLockVer));

        pb::store::LockInfo lock_info;
        lock_info.set_primary_lock(primary_lock);
        lock_info.set_lock_ts(start_ts);
        lock_info.set_for_update_ts(for_update_ts);
        lock_info.set_key(mutation.key());
        lock_info.set_lock_ttl(lock_ttl);
        lock_info.set_lock_type(pb::store::Op::Lock);
        lock_info.set_extra_data(mutation.value());
        kv.set_value(lock_info.SerializeAsString());

        kv_puts_lock.push_back(kv);
        if (return_values) {
          auto ret5 = txn_reader.GetOldValue(mutation.key(), start_ts, true, write_info, kvs);
          if (!ret5.ok()) {
            // Now we need to fatal exit to prevent data inconsistency between raft peers
            DINGO_LOG(ERROR) << fmt::format("[txn][region({})] PessimisticLock, start_ts: {}", ctx->RegionId(),
                                            start_ts)
                             << ", get old value failed, key: " << Helper::StringToHex(mutation.key())
                             << ", status: " << ret5.error_str();

            error->set_errcode(static_cast<pb::error::Errno>(ret5.error_code()));
            error->set_errmsg(ret5.error_str());

            // need response to client
            return ret5;
          }
        }
      }
    }
  }

  if (response->txn_result_size() > 0) {
    DINGO_LOG_IF(INFO, FLAGS_dingo_log_switch_txn_detail)
        << fmt::format("[txn][region({})] PessimisticLock return txn_result,", ctx->RegionId())
        << ", txn_result_size: " << response->txn_result_size() << ", start_ts: " << start_ts
        << ", region_epoch: " << ctx->RegionEpoch().ShortDebugString() << ", mutations_size: " << mutations.size();
    return butil::Status::OK();
  }

  if (kv_puts_lock.empty()) {
    DINGO_LOG_IF(INFO, FLAGS_dingo_log_switch_txn_detail)
        << fmt::format("[txn][region({})] PessimisticLock return empty kv_puts_lock,", ctx->RegionId())
        << ", kv_puts_lock_size: " << kv_puts_lock.size() << ", start_ts: " << start_ts
        << ", region_epoch: " << ctx->RegionEpoch().ShortDebugString() << ", mutations_size: " << mutations.size();
    return butil::Status::OK();
  }

  // after all mutations is processed, write into raft engine
  pb::raft::TxnRaftRequest txn_raft_request;
  auto *cf_put_delete = txn_raft_request.mutable_multi_cf_put_and_delete();
  auto *lock_puts = cf_put_delete->add_puts_with_cf();
  lock_puts->set_cf_name(Constant::kTxnLockCF);
  for (auto &kv_put : kv_puts_lock) {
    auto *kv = lock_puts->add_kvs();
    kv->set_key(kv_put.key());
    kv->set_value(kv_put.value());

    DINGO_LOG_IF(INFO, FLAGS_dingo_log_switch_txn_detail)
        << fmt::format("[txn][region({})] PessimisticLock,", ctx->RegionId())
        << ", add lock kv, key: " << Helper::StringToHex(kv_put.key())
        << ", value: " << Helper::StringToHex(kv_put.value());
  }

  auto ret = raft_engine->Write(ctx, WriteDataBuilder::BuildWrite(txn_raft_request));
  if (ret.error_code() == EPERM) {
    DINGO_LOG(ERROR) << fmt::format("[txn][region({})] PessimisticLock,", ctx->RegionId())
                     << ", write raft engine failed, status: " << ret.error_str();
    return butil::Status(pb::error::Errno::ERAFT_NOTLEADER, ret.error_str());
  }

  return ret;
}

bvar::LatencyRecorder g_txn_do_update_lock_latency("dingo_txn_do_update_lock");

butil::Status TxnEngineHelper::DoUpdateLock(std::shared_ptr<Engine> raft_engine, std::shared_ptr<Context> ctx,
                                            const pb::store::LockInfo &lock_info) {
  BvarLatencyGuard bvar_guard(&g_txn_do_update_lock_latency);

  DINGO_LOG_IF(INFO, FLAGS_dingo_log_switch_txn_detail)
      << fmt::format("[txn][region({})] UpdateLock, start_ts: {}", ctx->RegionId(), lock_info.lock_ts())
      << ", region_epoch: " << ctx->RegionEpoch().ShortDebugString() << ", lock_info: " << lock_info.ShortDebugString();

  auto region = Server::GetInstance().GetRegion(ctx->RegionId());
  if (region == nullptr) {
    DINGO_LOG_IF(INFO, FLAGS_dingo_log_switch_txn_detail) << fmt::format("[txn][region({})] UpdateLock", region->Id())
                                                          << ", region is not found, region_id: " << ctx->RegionId();

    return butil::Status(pb::error::Errno::EREGION_NOT_FOUND, "region is not found");
  }

  std::vector<pb::common::KeyValue> kv_puts_lock;

  // update lock_info
  pb::common::KeyValue kv;
  kv.set_key(mvcc::Codec::EncodeKey(lock_info.key(), Constant::kLockVer));
  kv.set_value(lock_info.SerializeAsString());

  kv_puts_lock.push_back(kv);

  if (kv_puts_lock.empty()) {
    DINGO_LOG_IF(INFO, FLAGS_dingo_log_switch_txn_detail)
        << fmt::format("[txn][region({})] UpdateLock return empty kv_puts_lock,", region->Id())
        << ", kv_puts_lock_size: " << kv_puts_lock.size() << ", start_ts: " << lock_info.lock_ts()
        << ", region_epoch: " << ctx->RegionEpoch().ShortDebugString()
        << ", lock_info: " << lock_info.ShortDebugString();

    return butil::Status::OK();
  }

  // write lock_info into raft engine
  pb::raft::TxnRaftRequest txn_raft_request;
  auto *cf_put_delete = txn_raft_request.mutable_multi_cf_put_and_delete();
  auto *lock_puts = cf_put_delete->add_puts_with_cf();
  lock_puts->set_cf_name(Constant::kTxnLockCF);
  for (auto &kv_put : kv_puts_lock) {
    auto *kv = lock_puts->add_kvs();
    kv->set_key(kv_put.key());
    kv->set_value(kv_put.value());

    DINGO_LOG_IF(INFO, FLAGS_dingo_log_switch_txn_detail) << fmt::format("[txn][region({})] UpdateLock,", region->Id())
                                                          << ", add lock kv, key: " << Helper::StringToHex(kv_put.key())
                                                          << ", value: " << Helper::StringToHex(kv_put.value());
  }

  auto ret = raft_engine->Write(ctx, WriteDataBuilder::BuildWrite(txn_raft_request));
  if (ret.error_code() == EPERM) {
    DINGO_LOG(ERROR) << fmt::format("[txn][region({})] UpdateLock,", region->Id())
                     << ", write raft engine failed, status: " << ret.error_str();
    return butil::Status(pb::error::Errno::ERAFT_NOTLEADER, ret.error_str());
  }

  return ret;
}

namespace {

struct KeyTxnWriteState {
  int64_t commit_ts{0};
  bool rolled_back{false};
  bool has_newer_commit{false};
  int64_t newest_commit_ts{0};
};

int64_t GetTenantGcSafePoint(const store::RegionPtr &region, std::optional<int64_t> &cached);
bool IsKeyInRegionRange(const pb::common::Range &range, const std::string &key);
butil::Status ValidateRegionForReadOnlyResponse(const std::shared_ptr<Context> &ctx, const store::RegionPtr &region);
butil::Status InspectKeyTxnWriteState(const RawEnginePtr &engine, TxnReader &reader, const std::string &key,
                                      int64_t start_ts, KeyTxnWriteState &state);
butil::Status DoRollbackInternal(RawEnginePtr raw_engine, std::shared_ptr<Engine> raft_engine,
                                 std::shared_ptr<Context> ctx,
                                 const std::vector<std::string> &keys_to_rollback_with_data,
                                 const std::vector<std::string> &keys_to_rollback_without_data,
                                 const std::vector<std::string> &keys_miss_lock_to_rollback, int64_t start_ts,
                                 int64_t *known_commit_ts_io, bool *known_rolled_back_io, bool possible_gc,
                                 bool known_primary_rollback, bool reject_committed);
butil::Status DoRollbackWithOptions(RawEnginePtr raw_engine, std::shared_ptr<Engine> raft_engine,
                                    std::shared_ptr<Context> ctx,
                                    std::vector<std::string> &keys_to_rollback_with_data,
                                    std::vector<std::string> &keys_to_rollback_without_data,
                                    std::vector<std::string> &keys_miss_lock_to_rollback, int64_t start_ts,
                                    bool reject_committed);

butil::Status CannotRollbackCommitted() {
  return butil::Status(pb::error::Errno::EILLEGAL_PARAMTETERS, "cannot rollback already committed transaction");
}

butil::Status RollbackDecisionMayBeReclaimed() {
  return butil::Status(pb::error::Errno::EILLEGAL_PARAMTETERS, "rollback decision may have been reclaimed by GC");
}

}  // namespace

bvar::LatencyRecorder g_txn_pessimistic_rollback_latency("dingo_txn_pessimistic_rollback");

butil::Status TxnEngineHelper::PessimisticRollback(RawEnginePtr raw_engine, std::shared_ptr<Engine> raft_engine,
                                                   std::shared_ptr<Context> ctx, store::RegionPtr region,
                                                   int64_t start_ts, int64_t for_update_ts,
                                                   const std::vector<std::string> &keys) {
  BvarLatencyGuard bvar_guard(&g_txn_pessimistic_rollback_latency);

  DINGO_LOG_IF(INFO, FLAGS_dingo_log_switch_txn_detail)
      << fmt::format("[txn][region({})] PessimisticRollback, start_ts: {}", ctx->RegionId(), start_ts)
      << ", region_epoch: " << ctx->RegionEpoch().ShortDebugString() << ", for_update_ts: " << for_update_ts
      << ", keys_size: " << keys.size();

  if (BAIDU_UNLIKELY(keys.size() > FLAGS_max_pessimistic_count)) {
    DINGO_LOG(ERROR) << fmt::format("[txn][region({})] PessimisticRollback, start_ts: {}", ctx->RegionId(), start_ts)
                     << ", region_epoch: " << ctx->RegionEpoch().ShortDebugString()
                     << ", for_update_ts: " << for_update_ts << ", keys_size: " << keys.size()
                     << ", keys.size() > FLAGS_max_pessimistic_count";
    return butil::Status(pb::error::Errno::EILLEGAL_PARAMTETERS,
                         "pessimistic rollback keys.size() > FLAGS_max_pessimistic_count");
  }

  std::vector<std::string> kv_dels_lock;

  auto *response = dynamic_cast<pb::store::TxnPessimisticRollbackResponse *>(ctx->Response());
  if (response == nullptr) {
    DINGO_LOG(ERROR) << fmt::format("[txn][region({})] PessimisticLock, start_ts: {}", region->Id(), start_ts)
                     << ", for_update_ts: " << for_update_ts << ", response is nullptr";
    return butil::Status(pb::error::Errno::EINTERNAL, "response is nullptr");
  }

  auto *error = response->mutable_error();
  std::optional<int64_t> safe_point;
  std::unordered_set<std::string> checked_primaries;
  const auto region_range = region->Range(false);

  TxnReader txn_reader(raw_engine);
  auto ret_init = txn_reader.Init();
  if (!ret_init.ok()) {
    DINGO_LOG(ERROR) << fmt::format("[txn][region({})] PessimisticRollback, start_ts: {}", region->Id(), start_ts)
                     << ", init txn_reader failed, status: " << ret_init.error_str();
    return butil::Status(pb::error::Errno::EINTERNAL, "init txn_reader failed");
  }

  // for every key, check and do rollback lock, if any one of the rollback is failed, the whole lock is failed
  // 1. check if a lock is exists:
  //    if a lock exists: a)  if start_ts
  for (const auto &key : keys) {
    // 1.check if the key is locked
    //   if the key is locked, return LockInfo
    pb::store::LockInfo lock_info;
    auto ret = txn_reader.GetLockInfo(key, lock_info);
    if (!ret.ok()) {
      // Now we need to fatal exit to prevent data inconsistency between raft peers
      DINGO_LOG(ERROR) << fmt::format("[txn][region({})] PessimisticRollback, start_ts: {}", region->Id(), start_ts)
                       << ", get lock info failed, key: " << Helper::StringToHex(key)
                       << ", status: " << ret.error_str();

      error->set_errcode(static_cast<pb::error::Errno>(ret.error_code()));
      error->set_errmsg(ret.error_str());

      // need response to client
      return ret;
    }

    KeyTxnWriteState state;
    ret = InspectKeyTxnWriteState(raw_engine, txn_reader, key, start_ts, state);
    if (!ret.ok()) {
      return ret;
    }
    if (state.commit_ts > 0) {
      return CannotRollbackCommitted();
    }
    if (lock_info.lock_ts() != start_ts && !state.rolled_back &&
        GetTenantGcSafePoint(region, safe_point) > start_ts) {
      return RollbackDecisionMayBeReclaimed();
    }

    if (!lock_info.primary_lock().empty()) {
      if (lock_info.lock_type() != pb::store::Op::Lock) {
        // this is a optimistic lock or pessimistic lock in prewrite stage, return lock_info
        DINGO_LOG(WARNING) << fmt::format("[txn][region({})] PessimisticRollback,", region->Id())
                           << ", key: " << Helper::StringToHex(key)
                           << " is locked by optimistic lock or pessimistic lock in prewrite stage, lock_info: "
                           << lock_info.ShortDebugString();
        // return lock_info
        *response->add_txn_result()->mutable_locked() = lock_info;
        continue;
      } else if (lock_info.lock_ts() == start_ts) {
        const auto &primary = lock_info.primary_lock();
        if (primary != key && IsKeyInRegionRange(region_range, primary) && checked_primaries.insert(primary).second) {
          KeyTxnWriteState primary_state;
          ret = InspectKeyTxnWriteState(raw_engine, txn_reader, primary, start_ts, primary_state);
          if (!ret.ok()) {
            return ret;
          }
          if (primary_state.commit_ts > 0) {
            return CannotRollbackCommitted();
          }
        }
        if (lock_info.for_update_ts() <= for_update_ts) {
          // this is same pessimistic lock request, just do rollback.
          DINGO_LOG_IF(INFO, FLAGS_dingo_log_switch_txn_detail)
              << fmt::format("[txn][region({})] PessimisticRollback,", region->Id())
              << ", key: " << Helper::StringToHex(key)
              << " is locked by self, can do rollback, lock_info: " << lock_info.ShortDebugString();
          kv_dels_lock.push_back(mvcc::Codec::EncodeKey(key, Constant::kLockVer));
          continue;
        } else {
          // this is a same pessimistic lock with a not equal for_update_ts, there may be some error
          DINGO_LOG(ERROR) << fmt::format("[txn][region({})] PessimisticRollback,", region->Id())
                           << ", key: " << Helper::StringToHex(key)
                           << " is locked by pessimistic with not equal for_update_ts, lock_info: "
                           << lock_info.ShortDebugString() << ", for_update_ts: " << for_update_ts;
          // return lock_info
          *response->add_txn_result()->mutable_locked() = lock_info;
          continue;
        }
      } else {
        // this is a lock conflict, return lock_info
        DINGO_LOG_IF(INFO, FLAGS_dingo_log_switch_txn_detail)
            << fmt::format("[txn][region({})] PessimisticRollback,", region->Id())
            << ", key: " << Helper::StringToHex(key)
            << " is locked conflict, lock_info: " << lock_info.ShortDebugString();

        // add txn_result for response
        // setup lock_info
        *response->add_txn_result()->mutable_locked() = lock_info;
        continue;
      }
    } else {
      DINGO_LOG_IF(INFO, FLAGS_dingo_log_switch_txn_detail)
          << fmt::format("[txn][region({})] PessimisticRollback,", region->Id())
          << ", key: " << Helper::StringToHex(key)
          << " is not locked and has no committed or ambiguous reclaimed decision, lock_info: "
          << lock_info.ShortDebugString();
      continue;
    }
  }

  if (response->txn_result_size() > 0) {
    DINGO_LOG_IF(INFO, FLAGS_dingo_log_switch_txn_detail)
        << fmt::format("[txn][region({})] PessimisticRollback return txn_result,", region->Id())
        << ", txn_result_size: " << response->txn_result_size() << ", start_ts: " << start_ts
        << ", region_epoch: " << ctx->RegionEpoch().ShortDebugString() << ", keys_size: " << keys.size();
    return ValidateRegionForReadOnlyResponse(ctx, region);
  }

  if (kv_dels_lock.empty()) {
    DINGO_LOG_IF(INFO, FLAGS_dingo_log_switch_txn_detail)
        << fmt::format("[txn][region({})] PessimisticRollback,", region->Id())
        << ", kv_dels_lock is empty, start_ts: " << start_ts
        << ", region_epoch: " << ctx->RegionEpoch().ShortDebugString() << ", keys_size: " << keys.size();
    return ValidateRegionForReadOnlyResponse(ctx, region);
  }

  // after all mutations is processed, write into raft engine
  pb::raft::TxnRaftRequest txn_raft_request;
  auto *cf_put_delete = txn_raft_request.mutable_multi_cf_put_and_delete();
  auto *lock_dels = cf_put_delete->add_deletes_with_cf();
  lock_dels->set_cf_name(Constant::kTxnLockCF);
  for (auto &kv_del : kv_dels_lock) {
    lock_dels->add_keys(kv_del);
  }

  auto ret = raft_engine->Write(ctx, WriteDataBuilder::BuildWrite(txn_raft_request));
  if (ret.error_code() == EPERM) {
    DINGO_LOG(ERROR) << fmt::format("[txn][region({})] PessimisticRollback,", region->Id())
                     << ", write raft engine failed, status: " << ret.error_str();
    return butil::Status(pb::error::Errno::ERAFT_NOTLEADER, ret.error_str());
  }

  return ret;
}

bvar::LatencyRecorder g_txn_prewrite_latency("dingo_txn_prewrite");

int64_t TxnEngineHelper::GenFinalMinCommitTs(store::RegionPtr region, pb::store::LockInfo &lock_info, std::string key,
                                             int64_t start_ts, int64_t for_update_ts, int64_t max_commit_ts) {
  int64_t region_id = region->Id();
  auto new_entry = std::make_shared<ConcurrencyManager::LockEntry>();
  RWLockWriteGuard guard(&new_entry->rw_lock);
  new_entry->lock_info = lock_info;
  region->LockKey(key, new_entry);

  int64_t region_max_ts = region->TxnAccessMaxTs();
  int64_t min_commit_ts = std::max({region_max_ts, start_ts, for_update_ts}) + 1;
  int64_t final_min_commit_ts = std::max(min_commit_ts, lock_info.min_commit_ts());
  final_min_commit_ts = (max_commit_ts != 0 && min_commit_ts > max_commit_ts) ? 0 : final_min_commit_ts;

  if (final_min_commit_ts > 0) {
    lock_info.set_min_commit_ts(final_min_commit_ts);
    new_entry->lock_info.set_min_commit_ts(final_min_commit_ts);
  }

  DINGO_LOG_IF(INFO, FLAGS_dingo_log_switch_txn_detail)
      << fmt::format("[txn][region({})]", region_id) << " GenFinalMinCommitTs, region_max_ts:" << region_max_ts
      << " , start_ts:" << start_ts << " , for_update_ts:" << for_update_ts
      << ", lock_min_commit_ts:" << lock_info.min_commit_ts() << ", final_min_commit_ts:" << final_min_commit_ts;

  return final_min_commit_ts;
}

namespace {

// A replayed lock alone cannot prove a first commit after GC. Stage small 2PC
// Puts like large Puts, then inline them at commit. Older stores also understand
// this representation and will keep the data as an ordinary non-inline Put.
void AppendPrewriteLock(pb::store::LockInfo &lock, std::vector<pb::common::KeyValue> &locks,
                        std::vector<pb::common::KeyValue> &data) {
  if (lock.lock_type() == pb::store::Op::Put && !lock.short_value().empty()) {
    auto &pending = data.emplace_back();
    pending.set_key(mvcc::Codec::EncodeKey(lock.key(), lock.lock_ts()));
    pending.mutable_value()->swap(*lock.mutable_short_value());
  }
  auto &kv = locks.emplace_back();
  kv.set_key(mvcc::Codec::EncodeKey(lock.key(), Constant::kLockVer));
  kv.set_value(lock.SerializeAsString());
}

}  // namespace

butil::Status TxnEngineHelper::GenPrewriteDataAndLock(
    store::RegionPtr region, const pb::store::Mutation &mutation, const pb::store::LockInfo &prev_lock_info,
    const pb::store::WriteInfo &write_info, const std::string &primary_lock, int64_t start_ts, int64_t for_update_ts,
    int64_t lock_ttl, int64_t txn_size, const std::string &lock_extra_data, int64_t min_commit_ts,
    int64_t max_commit_ts, bool need_check_pessimistic_lock, bool &try_one_pc, bool &use_async_commit,
    const std::vector<std::string> &secondaries, std::vector<pb::common::KeyValue> &kv_puts_data,
    std::vector<pb::common::KeyValue> &kv_puts_lock,
    std::vector<std::tuple<std::string, std::string, pb::store::LockInfo, bool>> &locks_for_1pc,
    int64_t &final_min_commit_ts) {
  int64_t region_id = region->Id();

  // do Put/Delete/PutIfAbsent
  if (mutation.op() == pb::store::Op::Put) {
    // put data
    if (mutation.value().length() > FLAGS_max_short_value_in_write_cf) {
      pb::common::KeyValue kv;
      std::string data_key = mvcc::Codec::EncodeKey(mutation.key(), start_ts);
      kv.set_key(data_key);
      kv.set_value(mutation.value());

      kv_puts_data.push_back(kv);
    }

    // put lock
    {
      pb::store::LockInfo lock_info = prev_lock_info;
      lock_info.set_primary_lock(primary_lock);
      lock_info.set_lock_ts(start_ts);
      lock_info.set_key(mutation.key());
      lock_info.set_lock_ttl(lock_ttl);
      lock_info.set_txn_size(txn_size);
      if (lock_info.min_commit_ts() < min_commit_ts) {
        lock_info.set_min_commit_ts(min_commit_ts);
      }
      lock_info.set_lock_type(pb::store::Op::Put);
      if (BAIDU_UNLIKELY(mutation.value().empty())) {
        return butil::Status(pb::error::Errno::EVALUE_EMPTY, "value is empty");
      }
      if (mutation.value().length() <= FLAGS_max_short_value_in_write_cf) {
        lock_info.set_short_value(mutation.value());
      }
      if (!lock_extra_data.empty()) {
        lock_info.set_extra_data(lock_extra_data);
      }
      if (use_async_commit) {
        lock_info.set_use_async_commit(true);
        if (mutation.key() == primary_lock) {
          *lock_info.mutable_secondaries() = {secondaries.begin(), secondaries.end()};
        }
      }
      if (try_one_pc || use_async_commit) {
        final_min_commit_ts =
            GenFinalMinCommitTs(region, lock_info, mutation.key(), start_ts, for_update_ts, max_commit_ts);
        if (final_min_commit_ts == 0) {
          // fallback_to_2PC
          try_one_pc = false;
          use_async_commit = false;
          lock_info.set_use_async_commit(false);
          lock_info.clear_secondaries();
        }
      }

      if (try_one_pc) {
        locks_for_1pc.push_back(
            std::make_tuple(mutation.key(), mutation.value(), lock_info, need_check_pessimistic_lock));
      } else {
        AppendPrewriteLock(lock_info, kv_puts_lock, kv_puts_data);
      }
    }
  } else if (mutation.op() == pb::store::PutIfAbsent) {
    if (write_info.op() == pb::store::Op::Put) {
      // this mutation is success with key_exist, go to next mutation
      // put lock with op=PutIfAbsent
      // CAUTION: we do nothing in commit if lock.lock_type is PutIfAbsent, this is just a placeholder of a lock
      // with nothing to do
      {
        pb::store::LockInfo lock_info = prev_lock_info;
        lock_info.set_primary_lock(primary_lock);
        lock_info.set_lock_ts(start_ts);
        lock_info.set_key(mutation.key());
        lock_info.set_lock_ttl(lock_ttl);
        lock_info.set_txn_size(txn_size);
        if (lock_info.min_commit_ts() < min_commit_ts) {
          lock_info.set_min_commit_ts(min_commit_ts);
        }
        lock_info.set_lock_type(pb::store::Op::PutIfAbsent);
        if (!lock_extra_data.empty()) {
          lock_info.set_extra_data(lock_extra_data);
        }
        if (use_async_commit) {
          lock_info.set_use_async_commit(true);
          if (mutation.key() == primary_lock) {
            *lock_info.mutable_secondaries() = {secondaries.begin(), secondaries.end()};
          }
        }

        if (try_one_pc || use_async_commit) {
          final_min_commit_ts =
              GenFinalMinCommitTs(region, lock_info, mutation.key(), start_ts, for_update_ts, max_commit_ts);
          if (final_min_commit_ts == 0) {
            // fallback_to_2PC
            try_one_pc = false;
            use_async_commit = false;
            lock_info.set_use_async_commit(false);
            lock_info.clear_secondaries();
          }
        }

        if (try_one_pc) {
          locks_for_1pc.push_back(
              std::make_tuple(mutation.key(), mutation.value(), lock_info, need_check_pessimistic_lock));
        } else {
          AppendPrewriteLock(lock_info, kv_puts_lock, kv_puts_data);
        }
      }
    } else {
      // put data
      if (mutation.value().length() > FLAGS_max_short_value_in_write_cf) {
        pb::common::KeyValue kv;
        std::string data_key = mvcc::Codec::EncodeKey(mutation.key(), start_ts);
        kv.set_key(data_key);
        kv.set_value(mutation.value());

        kv_puts_data.push_back(kv);
      }

      // put lock
      {
        pb::store::LockInfo lock_info = prev_lock_info;
        lock_info.set_primary_lock(primary_lock);
        lock_info.set_lock_ts(start_ts);
        lock_info.set_key(mutation.key());
        lock_info.set_lock_ttl(lock_ttl);
        lock_info.set_txn_size(txn_size);
        if (lock_info.min_commit_ts() < min_commit_ts) {
          lock_info.set_min_commit_ts(min_commit_ts);
        }
        lock_info.set_lock_type(pb::store::Op::Put);
        if (BAIDU_UNLIKELY(mutation.value().empty())) {
          return butil::Status(pb::error::Errno::EVALUE_EMPTY, "value is empty");
        }
        if (mutation.value().length() <= FLAGS_max_short_value_in_write_cf) {
          lock_info.set_short_value(mutation.value());
        }
        if (!lock_extra_data.empty()) {
          lock_info.set_extra_data(lock_extra_data);
        }
        if (use_async_commit) {
          lock_info.set_use_async_commit(true);
          if (mutation.key() == primary_lock) {
            *lock_info.mutable_secondaries() = {secondaries.begin(), secondaries.end()};
          }
        }

        if (try_one_pc || use_async_commit) {
          final_min_commit_ts =
              GenFinalMinCommitTs(region, lock_info, mutation.key(), start_ts, for_update_ts, max_commit_ts);
          if (final_min_commit_ts == 0) {
            // fallback_to_2PC
            try_one_pc = false;
            use_async_commit = false;
            lock_info.set_use_async_commit(false);
            lock_info.clear_secondaries();
          }
        }
        if (try_one_pc) {
          locks_for_1pc.push_back(
              std::make_tuple(mutation.key(), mutation.value(), lock_info, need_check_pessimistic_lock));
        } else {
          AppendPrewriteLock(lock_info, kv_puts_lock, kv_puts_data);
        }
      }
    }
  } else if (mutation.op() == pb::store::CheckNotExists) {
    // For CheckNotExists, this op is equal to PutIfAbsent, but we do not need to write anything, just check if key is
    // exist. So it is more likely to be a get op in prewrite.
    // do nothing;
    if (try_one_pc || use_async_commit) {
      final_min_commit_ts = start_ts + 1;
    }
  } else if (mutation.op() == pb::store::Op::Delete) {
    // put data
    // for delete, we don't write anything to kTxnDataCf.
    // when doing commit, we read op from lock_info, and write op to kTxnWriteCf with write_info.

    // put lock
    {
      pb::store::LockInfo lock_info = prev_lock_info;
      lock_info.set_primary_lock(primary_lock);
      lock_info.set_lock_ts(start_ts);
      lock_info.set_key(mutation.key());
      lock_info.set_lock_ttl(lock_ttl);
      lock_info.set_txn_size(txn_size);
      if (lock_info.min_commit_ts() < min_commit_ts) {
        lock_info.set_min_commit_ts(min_commit_ts);
      }
      lock_info.set_lock_type(pb::store::Op::Delete);
      if (!lock_extra_data.empty()) {
        lock_info.set_extra_data(lock_extra_data);
      }
      if (use_async_commit) {
        lock_info.set_use_async_commit(true);
        if (mutation.key() == primary_lock) {
          *lock_info.mutable_secondaries() = {secondaries.begin(), secondaries.end()};
        }
      }

      if (try_one_pc || use_async_commit) {
        final_min_commit_ts =
            GenFinalMinCommitTs(region, lock_info, mutation.key(), start_ts, for_update_ts, max_commit_ts);
        if (final_min_commit_ts == 0) {
          // fallback_to_2PC
          try_one_pc = false;
          use_async_commit = false;
          lock_info.set_use_async_commit(false);
          lock_info.clear_secondaries();
        }
      }

      if (try_one_pc) {
        locks_for_1pc.push_back(
            std::make_tuple(mutation.key(), mutation.value(), lock_info, need_check_pessimistic_lock));
      } else {
        AppendPrewriteLock(lock_info, kv_puts_lock, kv_puts_data);
      }
    }
  } else {
    DINGO_LOG(ERROR) << fmt::format("[txn][region({})] Prewrite,", region_id)
                     << ", invalid op, key: " << Helper::StringToHex(mutation.key()) << ", start_ts: " << start_ts
                     << ", op: " << mutation.op();
    return butil::Status(pb::error::Errno::EINTERNAL, "invalid op");
  }
  return butil::Status::OK();
}

void TxnEngineHelper::FallbackTo1PCLocks(
    std::vector<pb::common::KeyValue> &kv_puts_lock, std::vector<pb::common::KeyValue> &kv_puts_data,
    std::vector<std::tuple<std::string, std::string, pb::store::LockInfo, bool>> &locks_for_1pc) {
  for (auto &[key, data_value, lock_info, is_pessimistic_lock] : locks_for_1pc) {
    // pessimistic and optimistic lock all need to record
    AppendPrewriteLock(lock_info, kv_puts_lock, kv_puts_data);
  }
}

// Commit and delete all 1pc locks in txn.
butil::Status TxnEngineHelper::OnePCommit(
    std::shared_ptr<Engine> raft_engine, std::shared_ptr<Context> ctx, store::RegionPtr region, int64_t start_ts,
    int64_t final_commit_ts,
    std::vector<std::tuple<std::string, std::string, pb::store::LockInfo, bool>> &locks_for_1pc,
    std::vector<pb::common::KeyValue> &kv_puts_data) {
  std::vector<pb::common::KeyValue> kv_puts_write;
  std::vector<std::string> kv_deletes_lock;
  pb::raft::TxnRaftRequest txn_raft_request;
  auto *cf_put_delete = txn_raft_request.mutable_multi_cf_put_and_delete();
  // for vector index region, commit to vector index
  auto *vector_add = cf_put_delete->mutable_vector_add();
  auto *vector_del = cf_put_delete->mutable_vector_del();

  // for document index region, commit to document index
  auto *document_add = cf_put_delete->mutable_document_add();
  auto *document_del = cf_put_delete->mutable_document_del();

  for (auto const &[key, data_value, lock_info, is_pessimistic_lock] : locks_for_1pc) {
    if (is_pessimistic_lock) {
      kv_deletes_lock.push_back(mvcc::Codec::EncodeKey(key, Constant::kLockVer));
    }
    if (lock_info.lock_type() == pb::store::Op::PutIfAbsent) {
      DINGO_LOG_IF(INFO, FLAGS_dingo_log_switch_txn_detail)
          << fmt::format("[txn][region({})] OnePCCommit, start_ts: {} commit_ts: {}", region->Id(), start_ts,
                         final_commit_ts)
          << ", lock_type is PutIfAbsent, skip it, lock_info: " << lock_info.ShortDebugString();
      continue;
    }

    pb::common::KeyValue kv;
    std::string write_key = mvcc::Codec::EncodeKey(key, final_commit_ts);
    kv.set_key(write_key);

    pb::store::WriteInfo write_info;
    write_info.set_start_ts(start_ts);
    write_info.set_op(lock_info.lock_type());
    if (!lock_info.short_value().empty()) {
      write_info.set_short_value(data_value);
    }
    kv.set_value(write_info.SerializeAsString());

    kv_puts_write.push_back(kv);

    if (region->Type() == pb::common::INDEX_REGION &&
        region->Definition().index_parameter().has_vector_index_parameter()) {
      if (lock_info.lock_type() == pb::store::Op::Put) {
        pb::common::VectorWithId vector_with_id;
        auto ret = vector_with_id.ParseFromString(data_value);
        if (!ret) {
          DINGO_LOG(ERROR) << fmt::format("[txn][region({})] OnePCCommit, start_ts: {} commit_ts: {}", region->Id(),
                                          start_ts, final_commit_ts)
                           << ", parse vector_with_id failed, key: " << Helper::StringToHex(key)
                           << ", data_value: " << Helper::StringToHex(data_value)
                           << ", lock_info: " << lock_info.ShortDebugString();
          return butil::Status(pb::error::Errno::EINTERNAL, "parse vector_with_id failed");
        }

        *(vector_add->add_vectors()) = vector_with_id;
      } else if (lock_info.lock_type() == pb::store::Op::Delete) {
        auto vector_id = VectorCodec::UnPackageVectorId(lock_info.key());
        if (vector_id == 0) {
          DINGO_LOG(FATAL) << fmt::format("[txn][region({})] OnePCCommit, start_ts: {} commit_ts: {}", region->Id(),
                                          start_ts, final_commit_ts)
                           << ", decode vector_id failed, key: " << Helper::StringToHex(lock_info.key())
                           << ", lock_info: " << lock_info.ShortDebugString();
        }

        vector_del->add_ids(vector_id);
      } else {
        DINGO_LOG(FATAL) << fmt::format("[txn][region({})] OnePCCommit, start_ts: {} commit_ts: {}", region->Id(),
                                        start_ts, final_commit_ts)
                         << ", invalid lock_type, key: " << Helper::StringToHex(lock_info.key())
                         << ", lock_info: " << lock_info.ShortDebugString();
      }
    }

    if (region->Type() == pb::common::DOCUMENT_REGION &&
        region->Definition().index_parameter().has_document_index_parameter()) {
      if (lock_info.lock_type() == pb::store::Op::Put) {
        pb::common::DocumentWithId document_with_id;
        auto ret = document_with_id.ParseFromString(data_value);
        if (!ret) {
          DINGO_LOG(ERROR) << fmt::format("[txn][region({})] OnePCCommit, start_ts: {} commit_ts: {}", region->Id(),
                                          start_ts, final_commit_ts)
                           << ", parse document_with_id failed, key: " << Helper::StringToHex(lock_info.key())
                           << ", data_value: " << Helper::StringToHex(data_value)
                           << ", lock_info: " << lock_info.ShortDebugString();
          return butil::Status(pb::error::Errno::EINTERNAL, "parse document_with_id failed");
        }

        *(document_add->add_documents()) = document_with_id;
      } else if (lock_info.lock_type() == pb::store::Op::Delete) {
        auto document_id = DocumentCodec::UnPackageDocumentId(lock_info.key());
        if (document_id == 0) {
          DINGO_LOG(FATAL) << fmt::format("[txn][region({})] OnePCCommit, start_ts: {} commit_ts: {}", region->Id(),
                                          start_ts, final_commit_ts)
                           << ", decode document_id failed, key: " << Helper::StringToHex(lock_info.key())
                           << ", lock_info: " << lock_info.ShortDebugString();
        }

        document_del->add_ids(document_id);
      } else {
        DINGO_LOG(FATAL) << fmt::format("[txn][region({})] OnePCCommit, start_ts: {} commit_ts: {}", region->Id(),
                                        start_ts, final_commit_ts)
                         << ", invalid lock_type, key: " << Helper::StringToHex(lock_info.key())
                         << ", lock_info: " << lock_info.ShortDebugString();
      }
    }
  }
  if (kv_puts_data.empty() && kv_puts_write.empty() && kv_deletes_lock.empty()) {
    DINGO_LOG_IF(INFO, FLAGS_dingo_log_switch_txn_detail)
        << fmt::format("[txn][region({})] OnePCCommit, start_ts: {} commit_ts: {}", region->Id(), start_ts,
                       final_commit_ts)
        << ", kv_puts_data is empty and kv_puts_write is empty and kv_deletes_lock is empty";
    return butil::Status::OK();
  }

  if (!kv_puts_data.empty()) {
    auto *data_puts = cf_put_delete->add_puts_with_cf();
    data_puts->set_cf_name(Constant::kTxnDataCF);
    for (auto &kv_put : kv_puts_data) {
      auto *kv = data_puts->add_kvs();
      kv->set_key(kv_put.key());
      kv->set_value(kv_put.value());
    }
  }

  if (!kv_puts_write.empty()) {
    auto *write_puts = cf_put_delete->add_puts_with_cf();
    write_puts->set_cf_name(Constant::kTxnWriteCF);
    for (auto &kv_put : kv_puts_write) {
      auto *kv = write_puts->add_kvs();
      kv->set_key(kv_put.key());
      kv->set_value(kv_put.value());
    }
  }

  if (!kv_deletes_lock.empty()) {
    auto *lock_dels = cf_put_delete->add_deletes_with_cf();
    lock_dels->set_cf_name(Constant::kTxnLockCF);
    for (auto &kv_del : kv_deletes_lock) {
      lock_dels->add_keys(kv_del);
    }
  }

  DINGO_LOG_IF(INFO, FLAGS_dingo_log_switch_txn_detail)
      << fmt::format("[txn][region({})] OnePCCommit", region->Id()) << ", kv_puts_data_size: " << kv_puts_data.size()
      << ", kv_puts_write_size: " << kv_puts_write.size() << ", kv_deletes_lock_size: " << kv_deletes_lock.size()
      << ", start_ts: " << start_ts << ", region_epoch: " << ctx->RegionEpoch().ShortDebugString();

  auto ret = raft_engine->Write(ctx, WriteDataBuilder::BuildWrite(txn_raft_request));
  if (ret.error_code() == EPERM) {
    DINGO_LOG(ERROR) << fmt::format("[txn][region({})] OnePCCommit", region->Id())
                     << ", write raft engine failed, status: " << ret.error_str();
    return butil::Status(pb::error::Errno::ERAFT_NOTLEADER, ret.error_str());
  }
  return ret;
}

butil::Status TxnEngineHelper::DoPreWrite(std::shared_ptr<Engine> raft_engine, std::shared_ptr<Context> ctx,
                                          int64_t region_id, int64_t start_ts, int64_t mutation_size,
                                          std::vector<pb::common::KeyValue> &kv_puts_data,
                                          std::vector<pb::common::KeyValue> &kv_puts_lock) {
  if (kv_puts_data.empty() && kv_puts_lock.empty()) {
    DINGO_LOG_IF(INFO, FLAGS_dingo_log_switch_txn_detail)
        << fmt::format("[txn][region({})] Prewrite return empty kv_puts_data and kv_puts_lock,", region_id)
        << ", kv_puts_data_size: " << kv_puts_data.size() << ", kv_puts_lock_size: " << kv_puts_lock.size()
        << ", start_ts: " << start_ts << ", region_epoch: " << ctx->RegionEpoch().ShortDebugString()
        << ", mutations_size: " << mutation_size;
    return butil::Status::OK();
  }

  // after all mutations is processed, write into raft engine
  pb::raft::TxnRaftRequest txn_raft_request;
  auto *cf_put_delete = txn_raft_request.mutable_multi_cf_put_and_delete();

  if (!kv_puts_data.empty()) {
    auto *data_puts = cf_put_delete->add_puts_with_cf();
    data_puts->set_cf_name(Constant::kTxnDataCF);
    for (auto &kv_put : kv_puts_data) {
      auto *kv = data_puts->add_kvs();
      kv->set_key(kv_put.key());
      kv->set_value(kv_put.value());
    }
  }

  if (!kv_puts_lock.empty()) {
    auto *lock_puts = cf_put_delete->add_puts_with_cf();
    lock_puts->set_cf_name(Constant::kTxnLockCF);
    for (auto &kv_put : kv_puts_lock) {
      auto *kv = lock_puts->add_kvs();
      kv->set_key(kv_put.key());
      kv->set_value(kv_put.value());
    }
  }

  DINGO_LOG_IF(INFO, FLAGS_dingo_log_switch_txn_detail)
      << fmt::format("[txn][region({})] Prewrite", region_id) << ", kv_puts_data_size: " << kv_puts_data.size()
      << ", kv_puts_lock_size: " << kv_puts_lock.size() << ", start_ts: " << start_ts
      << ", region_epoch: " << ctx->RegionEpoch().ShortDebugString() << ", mutations_size: " << mutation_size;

  auto ret = raft_engine->Write(ctx, WriteDataBuilder::BuildWrite(txn_raft_request));
  if (ret.error_code() == EPERM) {
    DINGO_LOG(ERROR) << fmt::format("[txn][region({})] Prewrite", region_id)
                     << ", write raft engine failed, status: " << ret.error_str();
    return butil::Status(pb::error::Errno::ERAFT_NOTLEADER, ret.error_str());
  }

  return ret;
}

namespace {

// A remote primary has no local key latch to serialize a multi-page resolution.
// Ordinary operations may overlap. Only the resolver needs exclusive access, from
// the final validation through the last page. Never wait for an owner here:
// ordinary RPCs already hold key latches that the resolver may need next.
class TxnDecisionGuard {
 public:
  TxnDecisionGuard(int64_t region_id, int64_t start_ts, std::optional<int64_t> decision = std::nullopt,
                   bool prewrite_only = false)
      : shard_(shards_[(region_id ^ start_ts) % shards_.size()]) {
    const Key key{region_id, start_ts};
    BAIDU_SCOPED_LOCK(shard_.mutex);
    const auto [first, last] = shard_.entries.equal_range(key);
    bool overlapped = false;
    for (auto it = first; it != last; ++it) {
      if (it->second.exclusive) {
        return;
      }
      overlapped = true;
      it->second.overlapped = true;
    }
    entry_ = shard_.entries.emplace(key, Entry{decision, overlapped, prewrite_only, false, false});
  }
  TxnDecisionGuard(const TxnDecisionGuard &) = delete;
  TxnDecisionGuard &operator=(const TxnDecisionGuard &) = delete;

  ~TxnDecisionGuard() {
    if (!Acquired()) {
      return;
    }
    BAIDU_SCOPED_LOCK(shard_.mutex);
    auto self = *entry_;
    const auto [first, last] = shard_.entries.equal_range(self->first);
    for (auto it = first; it != last; ++it) {
      if (it == self) {
        continue;
      }
      if (!self->second.prewrite_only && !it->second.prewrite_only &&
          self->second.decision != it->second.decision) {
        it->second.decision_conflict = true;
      } else {
        // Matching decisions and prewrites can still change the candidate set.
        it->second.overlapped = true;
      }
    }
    shard_.entries.erase(self);
  }

  bool Acquired() const { return entry_.has_value(); }

  butil::Status TryMakeExclusive(bool &revalidate) {
    BAIDU_SCOPED_LOCK(shard_.mutex);
    auto self = *entry_;
    if (self->second.decision_conflict) {
      return butil::Status(pb::error::EILLEGAL_PARAMTETERS,
                           "concurrent transaction decision, recheck primary status before resolving");
    }
    const auto [first, last] = shard_.entries.equal_range(self->first);
    bool busy = false;
    for (auto it = first; it != last; ++it) {
      if (it == self) {
        continue;
      }
      // A plain optimistic 2PC prewrite can add locks but cannot finalize them.
      // Other operations with no known decision may remove locks before a retry.
      if (!it->second.prewrite_only && it->second.decision != self->second.decision) {
        return butil::Status(pb::error::EILLEGAL_PARAMTETERS,
                             "concurrent transaction decision, recheck primary status before resolving");
      }
      busy = true;
    }
    if (busy) {
      return Busy();
    }
    self->second.exclusive = true;
    revalidate = self->second.overlapped;
    return butil::Status::OK();
  }

  static butil::Status Busy() {
    return butil::Status(pb::error::EREGION_UNAVAILABLE, "concurrent transaction resolution, retry request");
  }

 private:
  using Key = std::pair<int64_t, int64_t>;
  struct Entry {
    std::optional<int64_t> decision;  // 0 for rollback, commit_ts for commit, absent if uncertain.
    bool overlapped;
    bool prewrite_only;
    bool exclusive;
    bool decision_conflict;
  };
  using Entries = std::multimap<Key, Entry>;
  struct Shard {
    bthread::Mutex mutex;
    Entries entries;
  };
  // Only the short bookkeeping operations share a mutex, never reads or Raft writes.
  static inline std::array<Shard, 64> shards_;
  Shard &shard_;
  std::optional<Entries::iterator> entry_;
};

bool IsKeyInRegionRange(const pb::common::Range &range, const std::string &key) {
  return !key.empty() && !range.end_key().empty() && key >= range.start_key() && key < range.end_key();
}

int64_t GetTenantGcSafePoint(const store::RegionPtr &region, std::optional<int64_t> &cached) {
  if (!cached) {
    auto manager = Server::GetInstance().GetStoreMetaManager()->GetGCSafePointManager();
    cached = manager->GetGcFlagAndSafePointTs(region->Definition().tenant_id()).second;
  }
  return *cached;
}

std::vector<std::string> DeduplicateKeysPreservingOrder(const std::vector<std::string> &keys) {
  std::vector<std::string> out;
  out.reserve(keys.size());
  std::unordered_set<std::string> seen;
  seen.reserve(keys.size());
  for (const auto &key : keys) {
    if (seen.insert(key).second) {
      out.push_back(key);
    }
  }
  return out;
}

butil::Status ReadLockForResolution(TxnReader &reader, const std::string &key, pb::store::LockInfo &lock) {
  auto status = reader.GetLockInfo(key, lock);
  if (!status.ok()) {
    return status;
  }
  if (lock.ByteSizeLong() != 0 && (lock.key() != key || lock.lock_ts() <= 0 || lock.primary_lock().empty())) {
    return butil::Status(pb::error::Errno::EINTERNAL, "invalid lock identity");
  }
  return butil::Status::OK();
}

// A matching lock is not proof that the transaction is pending. Check the
// exact (key, start_ts), including older committed versions, on one snapshot.
butil::Status InspectKeyTxnWriteState(const RawEnginePtr &engine, TxnReader &reader, const std::string &key,
                                      int64_t start_ts, KeyTxnWriteState &state) {
  pb::store::WriteInfo write;
  bool committed = false;
  auto status = reader.CheckCommittedRecord(start_ts, key, write, state.commit_ts, committed);
  if (!status.ok()) {
    return status;
  }
  status = reader.GetWriteIter()->Status();
  if (!status.ok()) {
    return status;
  }
  pb::store::WriteInfo rollback;
  status = reader.GetRollbackInfo(start_ts, key, rollback);
  if (!status.ok()) {
    return status;
  }
  state.rolled_back = rollback.op() == pb::store::Op::Rollback;
  if (!committed) {
    if (start_ts < Constant::kMaxVer) {
      pb::store::WriteInfo newer_write;
      int64_t newer_commit_ts = 0;
      status = reader.GetWriteInfo(start_ts, Constant::kMaxVer, 0, key, /*include_rollback=*/false,
                                   /*include_delete=*/true, /*include_put=*/true, newer_write, newer_commit_ts);
      if (!status.ok()) {
        return status;
      }
      status = reader.GetWriteIter()->Status();
      if (!status.ok()) {
        return status;
      }
      state.has_newer_commit = newer_commit_ts > start_ts;
      state.newest_commit_ts = newer_commit_ts;
    }
    return butil::Status::OK();
  }

  if (state.rolled_back || state.commit_ts <= start_ts ||
      (write.op() != pb::store::Op::Put && write.op() != pb::store::Op::Delete)) {
    DINGO_LOG(ERROR) << "[txn]Conflicting write records, key: " << Helper::StringToHex(key)
                     << ", start_ts: " << start_ts << ", commit_ts: " << state.commit_ts;
    return butil::Status(pb::error::Errno::EINTERNAL, "inconsistent transaction write records");
  }
  if (write.op() == pb::store::Op::Put && write.short_value().empty()) {
    std::string value;
    status = engine->Reader()->KvGet(Constant::kTxnDataCF, reader.GetSnapshot(), mvcc::Codec::EncodeKey(key, start_ts),
                                     value);
    if (!status.ok() && status.error_code() != pb::error::Errno::EKEY_NOT_FOUND) {
      return status;
    }
    if (!status.ok() || value.empty()) {
      DINGO_LOG(ERROR) << "[txn]Committed Put missing data, key: " << Helper::StringToHex(key)
                       << ", start_ts: " << start_ts << ", commit_ts: " << state.commit_ts;
      return butil::Status(pb::error::Errno::EINTERNAL, "missing committed Put data");
    }
  }
  return butil::Status::OK();
}

butil::Status VerifyReclaimedOrphanLock(const RawEnginePtr &raw_engine, TxnReader &reader,
                                        const store::RegionPtr &region, const std::string &key, int64_t start_ts,
                                        int64_t commit_ts, std::optional<int64_t> &safe_point) {
  const auto limit = GetTenantGcSafePoint(region, safe_point);
  if (commit_ts <= 0 || limit <= commit_ts) {
    return butil::Status(pb::error::Errno::EINTERNAL, "cannot verify GC before the safe point advances");
  }
  pb::store::WriteInfo successor;
  int64_t successor_ts = 0;
  auto ret = reader.GetWriteInfo(commit_ts, limit, 0, key, /*include_rollback=*/false,
                                 /*include_delete=*/true, /*include_put=*/true, successor, successor_ts);
  if (!ret.ok()) {
    return ret;
  }
  ret = reader.GetWriteIter()->Status();
  if (!ret.ok()) {
    return ret;
  }
  if (successor_ts <= commit_ts || successor.start_ts() == 0 || successor.start_ts() >= successor_ts) {
    return butil::Status(pb::error::Errno::EINTERNAL, "no superseding write at the GC safe point");
  }
  std::string value;
  ret = raw_engine->Reader()->KvGet(Constant::kTxnDataCF, reader.GetSnapshot(), mvcc::Codec::EncodeKey(key, start_ts),
                                    value);
  if (ret.error_code() == pb::error::Errno::EKEY_NOT_FOUND) {
    return butil::Status::OK();
  }
  return ret.ok() ? butil::Status(pb::error::Errno::EINTERNAL, "missing write still has transaction data") : ret;
}

butil::Status LoadPendingValue(const RawEngine::ReaderPtr &reader, const SnapshotPtr &snapshot,
                               const store::RegionPtr &region, const pb::store::LockInfo &lock, int64_t commit_ts,
                               std::optional<int64_t> &safe_point, std::string &value) {
  if (lock.lock_type() != pb::store::Op::Put) {
    return butil::Status::OK();
  }
  if (!lock.short_value().empty()) {
    // Old inline locks have no independent prewrite data. A stale lock may
    // outlive both the original committed Put and its subsequent tombstone.
    if (commit_ts <= GetTenantGcSafePoint(region, safe_point)) {
      return butil::Status(pb::error::EINTERNAL, "cannot verify legacy inline Put below GC safe point");
    }
    value = lock.short_value();
    return butil::Status::OK();
  }
  auto status =
      reader->KvGet(Constant::kTxnDataCF, snapshot, mvcc::Codec::EncodeKey(lock.key(), lock.lock_ts()), value);
  if (!status.ok() && status.error_code() != pb::error::EKEY_NOT_FOUND) {
    return status;
  }
  if (!status.ok() || value.empty()) {
    return butil::Status(pb::error::EINTERNAL, "missing prewrite data");
  }
  return butil::Status::OK();
}

// The primary lists async secondaries even after their locks have disappeared.
// Use the same snapshot and timestamp rules for Commit and commit-style ResolveLock.
butil::Status ValidateAsyncSecondaries(const RawEnginePtr &engine, TxnReader &reader, const pb::common::Range &range,
                                       const pb::store::LockInfo &primary, int64_t commit_ts,
                                       pb::store::TxnResultInfo *commit_result) {
  if (!primary.use_async_commit() || primary.primary_lock() != primary.key()) {
    return butil::Status::OK();
  }
  const auto start_ts = primary.lock_ts();
  for (const auto &key : primary.secondaries()) {
    if (!IsKeyInRegionRange(range, key)) {
      continue;
    }
    KeyTxnWriteState state;
    auto status = InspectKeyTxnWriteState(engine, reader, key, start_ts, state);
    if (!status.ok()) {
      return status;
    }
    if (state.rolled_back) {
      if (commit_result == nullptr) {
        return butil::Status(pb::error::EILLEGAL_PARAMTETERS, "async secondary already rolled back");
      }
      auto *conflict = commit_result->mutable_write_conflict();
      conflict->set_reason(pb::store::WriteConflict::SelfRolledBack);
      conflict->set_start_ts(start_ts);
      conflict->set_conflict_ts(start_ts);
      conflict->set_key(key);
      return butil::Status::OK();
    }
    if (state.commit_ts > 0) {
      if (state.commit_ts != commit_ts) {
        return butil::Status(pb::error::EILLEGAL_PARAMTETERS, "conflicting async secondary commit_ts");
      }
      continue;
    }
    if (state.newest_commit_ts >= commit_ts) {
      return butil::Status(pb::error::EILLEGAL_PARAMTETERS,
                           "async secondary commit_ts collides with another transaction's write");
    }
    pb::store::LockInfo lock;
    status = ReadLockForResolution(reader, key, lock);
    if (!status.ok()) {
      return status;
    }
    if (lock.lock_ts() != start_ts) {
      return butil::Status(pb::error::EILLEGAL_PARAMTETERS, "async secondary lacks an exact decision and pending lock");
    }
    if (lock.lock_type() != pb::store::Op::Put && lock.lock_type() != pb::store::Op::Delete &&
        lock.lock_type() != pb::store::Op::PutIfAbsent) {
      return butil::Status(pb::error::EILLEGAL_PARAMTETERS, "async secondary pending lock is not a mutation");
    }
    if (lock.min_commit_ts() > commit_ts) {
      if (commit_result == nullptr) {
        return butil::Status(pb::error::EILLEGAL_PARAMTETERS, "resolve commit_ts < async secondary min_commit_ts");
      }
      auto *expired = commit_result->mutable_commit_ts_expired();
      expired->set_start_ts(start_ts);
      expired->set_attempted_commit_ts(commit_ts);
      expired->set_key(key);
      expired->set_min_commit_ts(lock.min_commit_ts());
      return butil::Status::OK();
    }
  }
  return butil::Status::OK();
}

struct RollbackDecisionTracker {
  bool saw_committed{false};
  int64_t committed_ts{0};
  bool saw_rolled_back{false};
  bool saw_primary_rollback{false};
  bool saw_pending_uncommitted{false};
  bool saw_possible_gc{false};
  std::optional<int64_t> safe_point;
};

// Reject mixing committed keys with rolled-back or genuinely pending uncommitted keys (no newer commit),
// while allowing historical orphan locks whose older commit record was superseded and GC'd
// to be cleaned alongside sibling keys that still retain their commit record.
butil::Status ObserveRollbackKey(RollbackDecisionTracker &tracker, const KeyTxnWriteState &state,
                                 const store::RegionPtr &region, int64_t start_ts) {
  if (state.commit_ts > 0) {
    if (tracker.saw_committed && tracker.committed_ts != state.commit_ts) {
      return butil::Status(pb::error::Errno::EILLEGAL_PARAMTETERS, "conflicting commit timestamps during rollback");
    }
    if (tracker.saw_pending_uncommitted || tracker.saw_rolled_back) {
      return butil::Status(pb::error::Errno::EILLEGAL_PARAMTETERS, "conflicting commit evidence during rollback");
    }
    tracker.saw_committed = true;
    tracker.committed_ts = state.commit_ts;
    return butil::Status::OK();
  }
  if (state.rolled_back) {
    if (tracker.saw_committed) {
      return butil::Status(pb::error::Errno::EILLEGAL_PARAMTETERS, "conflicting commit evidence during rollback");
    }
    tracker.saw_rolled_back = true;
  }
  // An unrelated overwrite of a failed prewrite is harmless until GC could
  // have removed the original decision. An exact rollback also rules out a commit.
  if (state.has_newer_commit && !state.rolled_back && GetTenantGcSafePoint(region, tracker.safe_point) > start_ts) {
    tracker.saw_possible_gc = true;
  }
  if (!state.has_newer_commit && !state.rolled_back) {
    if (tracker.saw_committed) {
      return butil::Status(pb::error::Errno::EILLEGAL_PARAMTETERS, "conflicting commit evidence during rollback");
    }
    tracker.saw_pending_uncommitted = true;
  }
  return butil::Status::OK();
}

// Below the safe point, a stale lock can outlive a committed Delete and its
// write record. Only a non-inline Put with its original value still present is
// unambiguous enough to roll back without an exact transaction decision.
butil::Status ObserveStaleLockForRollback(const RawEnginePtr &raw_engine, TxnReader &reader,
                                          const store::RegionPtr &region, const pb::store::LockInfo &lock,
                                          const KeyTxnWriteState &state, int64_t start_ts,
                                          RollbackDecisionTracker &tracker) {
  if (state.commit_ts > 0 || state.rolled_back || GetTenantGcSafePoint(region, tracker.safe_point) <= start_ts) {
    return butil::Status::OK();
  }
  if (lock.lock_type() == pb::store::Op::Delete || lock.lock_type() == pb::store::Op::PutIfAbsent ||
      !lock.short_value().empty()) {
    tracker.saw_possible_gc = true;
    return butil::Status::OK();
  }
  if (lock.lock_type() != pb::store::Op::Put) {
    return butil::Status::OK();
  }
  std::string value;
  auto status = raw_engine->Reader()->KvGet(Constant::kTxnDataCF, reader.GetSnapshot(),
                                            mvcc::Codec::EncodeKey(lock.key(), start_ts), value);
  if (!status.ok() && status.error_code() != pb::error::Errno::EKEY_NOT_FOUND) {
    return status;
  }
  if (!status.ok() || value.empty()) {
    tracker.saw_possible_gc = true;
  }
  return butil::Status::OK();
}

// Callers hold the key latches from the matching lock read through Raft apply.
butil::Status DeleteOrphanLocks(const std::shared_ptr<Engine> &raft_engine, const std::shared_ptr<Context> &ctx,
                                const std::vector<std::string> &keys) {
  if (keys.empty()) {
    return butil::Status::OK();
  }
  pb::raft::TxnRaftRequest request;
  auto *deletes = request.mutable_multi_cf_put_and_delete()->add_deletes_with_cf();
  deletes->set_cf_name(Constant::kTxnLockCF);
  for (const auto &key : keys) {
    deletes->add_keys(mvcc::Codec::EncodeKey(key, Constant::kLockVer));
  }
  auto status = raft_engine->Write(ctx, WriteDataBuilder::BuildWrite(request));
  if (status.error_code() == EPERM) {
    return butil::Status(pb::error::Errno::ERAFT_NOTLEADER, status.error_str());
  }
  return status;
}

butil::Status ValidateRegionForReadOnlyResponse(const std::shared_ptr<Context> &ctx, const store::RegionPtr &region) {
  auto status = ServiceHelper::ValidateRegionState(region);
  if (!status.ok()) {
    return status;
  }
  return ServiceHelper::ValidateRegionEpoch(ctx->RegionEpoch(), region);
}

}  // namespace

butil::Status TxnEngineHelper::Prewrite(RawEnginePtr raw_engine, std::shared_ptr<Engine> raft_engine,
                                        std::shared_ptr<Context> ctx, store::RegionPtr region,
                                        const std::vector<pb::store::Mutation> &mutations,
                                        const std::string &primary_lock, int64_t start_ts, int64_t lock_ttl,
                                        int64_t txn_size, bool try_one_pc, int64_t min_commit_ts, int64_t max_commit_ts,
                                        const std::vector<int64_t> &pessimistic_checks,
                                        const std::map<int64_t, int64_t> &for_update_ts_checks,
                                        const std::map<int64_t, std::string> &lock_extra_datas,
                                        const std::vector<std::string> &secondaries, bool async_commit_requested) {
  BvarLatencyGuard bvar_guard(&g_txn_prewrite_latency);

  DINGO_LOG_IF(INFO, FLAGS_dingo_log_switch_txn_detail)
      << fmt::format("[txn][region({})] Prewrite, start_ts: {}", ctx->RegionId(), start_ts)
      << ", region_epoch: " << ctx->RegionEpoch().ShortDebugString() << ", mutations_size: " << mutations.size()
      << ", primary_lock: " << Helper::StringToHex(primary_lock) << ", lock_ttl: " << lock_ttl
      << ", txn_size: " << txn_size << ", try_one_pc: " << try_one_pc << ", min_commit_ts: " << min_commit_ts
      << ", max_commit_ts: " << max_commit_ts << ", pessimistic_checks_size: " << pessimistic_checks.size()
      << ", for_update_ts_checks_size: " << for_update_ts_checks.size()
      << ", lock_extra_datas_size: " << lock_extra_datas.size() << ", secondaries_size: " << secondaries.size();

  if (BAIDU_UNLIKELY(mutations.size() > FLAGS_max_prewrite_count)) {
    DINGO_LOG(ERROR) << fmt::format("[txn][region({})] Prewrite, start_ts: {}", ctx->RegionId(), start_ts)
                     << ", region_epoch: " << ctx->RegionEpoch().ShortDebugString()
                     << ", mutations_size: " << mutations.size()
                     << ", primary_lock: " << Helper::StringToHex(primary_lock) << ", lock_ttl: " << lock_ttl
                     << ", txn_size: " << txn_size << ", try_one_pc: " << try_one_pc
                     << ", max_commit_ts: " << max_commit_ts
                     << ", pessimistic_checks_size: " << pessimistic_checks.size()
                     << ", for_update_ts_checks_size: " << for_update_ts_checks.size()
                     << ", lock_extra_datas_size: " << lock_extra_datas.size() << ", secondaries_size"
                     << secondaries.size() << ", mutations.size() > FLAGS_max_prewrite_count";
    return butil::Status(pb::error::Errno::EILLEGAL_PARAMTETERS,
                         "prewrite mutations.size() > FLAGS_max_prewrite_count");
  }

  if (!pessimistic_checks.empty()) {
    if (mutations.size() != pessimistic_checks.size()) {
      DINGO_LOG(ERROR) << fmt::format("[txn][region({})] Prewrite, start_ts: {}", ctx->RegionId(), start_ts)
                       << ", mutations_size: " << mutations.size()
                       << ", pessimistic_checks_size: " << pessimistic_checks.size()
                       << ", mutations_size != pessimistic_checks_size";
      return butil::Status(pb::error::Errno::EILLEGAL_PARAMTETERS, "mutations_size != pessimistic_checks_size");
    }
  }

  std::vector<pb::common::KeyValue> kv_puts_data;
  std::vector<pb::common::KeyValue> kv_puts_lock;
  std::vector<std::string> kv_dels_lock;  // for PutIfAbsent on pessimistic lock, if key is exists, no put will be
                                          // done, need to delete the lock in prewrite
  int64_t final_min_commit_ts = 0;
  // When 1PC is enabled, locks will be collected here and put into
  // `writes`, so it can be further processed. The elements are map representing
  // ((key, value, lock_info, is_pessimistic_lock))
  std::vector<std::tuple<std::string, std::string, pb::store::LockInfo, bool>> locks_for_1pc;

  bool use_async_commit = async_commit_requested || !secondaries.empty();
  const bool optimistic_2pc = !try_one_pc && !use_async_commit && for_update_ts_checks.empty() &&
                              std::all_of(pessimistic_checks.begin(), pessimistic_checks.end(), [](int64_t check) {
                                return check == pb::store::TxnPrewriteRequest::SKIP_PESSIMISTIC_CHECK;
                              });
  TxnDecisionGuard decision_guard(ctx->RegionId(), start_ts, std::nullopt, optimistic_2pc);
  if (!decision_guard.Acquired()) {
    return TxnDecisionGuard::Busy();
  }

  auto *response = dynamic_cast<pb::store::TxnPrewriteResponse *>(ctx->Response());
  if (response == nullptr) {
    DINGO_LOG(ERROR) << fmt::format("[txn][region({})] Prewrite, start_ts: {}", region->Id(), start_ts)
                     << ", response is nullptr";
    return butil::Status(pb::error::Errno::EINTERNAL, "response is nullptr");
  }
  auto *error = response->mutable_error();

  TxnReader txn_reader(raw_engine);
  auto ret_init = txn_reader.Init();
  if (!ret_init.ok()) {
    DINGO_LOG(ERROR) << fmt::format("[txn][region({})] Prewrite, start_ts: {}", region->Id(), start_ts)
                     << ", init txn_reader failed, status: " << ret_init.error_str();
    return butil::Status(pb::error::Errno::EINTERNAL, "init txn_reader failed");
  }

  KeyTxnWriteState in_region_pk_state;
  const auto region_range = region->Range(false);
  if (IsKeyInRegionRange(region_range, primary_lock)) {
    auto pk_st = InspectKeyTxnWriteState(raw_engine, txn_reader, primary_lock, start_ts, in_region_pk_state);
    if (!pk_st.ok()) {
      error->set_errcode(static_cast<pb::error::Errno>(pk_st.error_code()));
      error->set_errmsg(pk_st.error_str());
      return pk_st;
    }
    if (in_region_pk_state.rolled_back) {
      auto *write_conflict = response->add_txn_result()->mutable_write_conflict();
      write_conflict->set_reason(::dingodb::pb::store::WriteConflict_Reason::WriteConflict_Reason_SelfRolledBack);
      write_conflict->set_start_ts(start_ts);
      write_conflict->set_conflict_ts(start_ts);
      write_conflict->set_key(primary_lock);
      return ValidateRegionForReadOnlyResponse(ctx, region);
    }
  }

  // Check the entire batch before staging data, registering in-memory locks or falling back from async/1PC.
  // A committed mutation can appear last, and the primary may belong to another region.
  int64_t already_committed_ts = in_region_pk_state.commit_ts;
  for (const auto &mutation : mutations) {
    KeyTxnWriteState key_state;
    auto state_st = InspectKeyTxnWriteState(raw_engine, txn_reader, mutation.key(), start_ts, key_state);
    if (!state_st.ok()) {
      error->set_errcode(static_cast<pb::error::Errno>(state_st.error_code()));
      error->set_errmsg(state_st.error_str());
      return state_st;
    }
    if (key_state.rolled_back) {
      auto *write_conflict = response->add_txn_result()->mutable_write_conflict();
      write_conflict->set_reason(::dingodb::pb::store::WriteConflict_Reason::WriteConflict_Reason_SelfRolledBack);
      write_conflict->set_start_ts(start_ts);
      write_conflict->set_conflict_ts(start_ts);
      write_conflict->set_key(mutation.key());
      return ValidateRegionForReadOnlyResponse(ctx, region);
    }
    if (key_state.commit_ts > 0) {
      if (already_committed_ts > 0 && already_committed_ts != key_state.commit_ts) {
        error->set_errcode(pb::error::Errno::EINTERNAL);
        error->set_errmsg("inconsistent committed timestamps in prewrite");
        return butil::Status(pb::error::Errno::EINTERNAL, "inconsistent committed timestamps in prewrite");
      }
      already_committed_ts = key_state.commit_ts;
      continue;
    }
    if (in_region_pk_state.commit_ts > 0 && mutation.op() != pb::store::Op::CheckNotExists) {
      pb::store::LockInfo lock;
      auto status = ReadLockForResolution(txn_reader, mutation.key(), lock);
      if (!status.ok()) {
        error->set_errcode(static_cast<pb::error::Errno>(status.error_code()));
        error->set_errmsg(status.error_str());
        return status;
      }
      if (lock.lock_ts() != start_ts || lock.primary_lock() != primary_lock ||
          lock.lock_type() == pb::store::Op::Lock) {
        error->set_errcode(pb::error::Errno::EILLEGAL_PARAMTETERS);
        error->set_errmsg("cannot prewrite new secondary key after primary already committed");
        return butil::Status(error->errcode(), error->errmsg());
      }
    }
  }
  if (already_committed_ts > 0) {
    if (use_async_commit) {
      response->set_min_commit_ts(already_committed_ts);
    }
    if (try_one_pc) {
      response->set_one_pc_commit_ts(already_committed_ts);
    }
    return ValidateRegionForReadOnlyResponse(ctx, region);
  }

  // for every mutation, check and do prewrite, if any one of the mutation is failed, the whole prewrite is failed
  for (int64_t i = 0; i < mutations.size(); i++) {
    const auto &mutation = mutations[i];

    // 1.check if the key is locked
    //   if the key is locked, return LockInfo
    pb::store::LockInfo prev_lock_info;
    auto ret = txn_reader.GetLockInfo(mutation.key(), prev_lock_info);
    if (!ret.ok()) {
      DINGO_LOG(ERROR) << fmt::format("[txn][region({})] Prewrite, start_ts: {}", region->Id(), start_ts)
                       << ", get lock info failed, key: " << Helper::StringToHex(mutation.key())
                       << ", status: " << ret.error_str();

      error->set_errcode(static_cast<pb::error::Errno>(ret.error_code()));
      error->set_errmsg(ret.error_str());

      // need response to client
      return ret;
    }

    // if the mutation request is a repeated (already prewrited beforce, maybe just a retry from executor), will to do
    // all check and setup response, but do not apply to raft to save time and I/O
    bool is_repeated_prewrite = false;

    // if need to check pessimistic lock
    bool need_check_pessimistic_lock = false;
    if (!pessimistic_checks.empty() && pessimistic_checks[i] == 1) {
      need_check_pessimistic_lock = true;
    }

    // for optimistic prewrite
    if (!need_check_pessimistic_lock) {
      if (prev_lock_info.lock_type() == pb::store::Op::Lock) {
        pb::store::WriteInfo prev_write_info;
        int64_t prev_commit_ts = 0;
        bool find_record = false;
        auto status =
            txn_reader.CheckCommittedRecord(start_ts, mutation.key(), prev_write_info, prev_commit_ts, find_record);
        if (!status.ok()) {
          DINGO_LOG(FATAL) << fmt::format("[txn][region({})] Prewrite,", region->Id())
                           << ", CheckCommittedRecord failed, key: " << Helper::StringToHex(mutation.key())
                           << ", start_ts: " << start_ts << ", status: " << status.error_str();
        }

        if (find_record) {
          if (use_async_commit) {
            response->set_min_commit_ts(prev_commit_ts);
          }

          if (try_one_pc) {
            response->set_one_pc_commit_ts(prev_commit_ts);
          }

          DINGO_LOG_IF(INFO, FLAGS_dingo_log_switch_txn_detail) << fmt::format(
              "[txn][region({})] transaction has been committed,just return. start_ts:{}, commit_ts:{}, "
              "write_info:{}",
              region->Id(), start_ts, prev_commit_ts, prev_write_info.ShortDebugString());

          return ValidateRegionForReadOnlyResponse(ctx, region);
        }

        DINGO_LOG_IF(INFO, FLAGS_dingo_log_switch_txn_detail)
            << fmt::format("[txn][region({})] Prewrite, start_ts: {}", region->Id(), start_ts)
            << ", optimistic prewrite meet pessimistic lock, key: " << Helper::StringToHex(mutation.key())
            << ", lock_info: " << prev_lock_info.ShortDebugString();
        *response->add_txn_result()->mutable_locked() = prev_lock_info;
        continue;
      }

      if (!prev_lock_info.primary_lock().empty()) {
        // for optimistic prewrite, if the key is locked by same start_ts, this is a repeated prewrite, will skip
        // write to raft state machine
        if (prev_lock_info.lock_ts() == start_ts) {
          DINGO_LOG_IF(INFO, FLAGS_dingo_log_switch_txn_detail)
              << fmt::format("[txn][region({})] Prewrite,", region->Id())
              << ", key: " << Helper::StringToHex(mutation.key())
              << " is locked by same start_ts, this is a repeated prewrite, skip it, lock_info: "
              << prev_lock_info.ShortDebugString();

          // this is a repeated prewrite, will skip write to raft state machine
          is_repeated_prewrite = true;
        } else {
          pb::store::WriteInfo prev_write_info;
          int64_t prev_commit_ts = 0;
          bool find_record = false;
          auto status =
              txn_reader.CheckCommittedRecord(start_ts, mutation.key(), prev_write_info, prev_commit_ts, find_record);
          if (!status.ok()) {
            DINGO_LOG(FATAL) << fmt::format("[txn][region({})] Prewrite,", region->Id())
                             << ", CheckCommittedRecord failed, key: " << Helper::StringToHex(mutation.key())
                             << ", start_ts: " << start_ts << ", status: " << status.error_str();
          }

          if (find_record) {
            if (use_async_commit) {
              response->set_min_commit_ts(prev_commit_ts);
            }

            if (try_one_pc) {
              response->set_one_pc_commit_ts(prev_commit_ts);
            }

            DINGO_LOG_IF(INFO, FLAGS_dingo_log_switch_txn_detail) << fmt::format(
                "[txn][region({})] transaction has been committed,just return. start_ts:{}, commit_ts:{}, "
                "write_info:{}",
                region->Id(), start_ts, prev_commit_ts, prev_write_info.ShortDebugString());

            return ValidateRegionForReadOnlyResponse(ctx, region);
          }

          DINGO_LOG_IF(INFO, FLAGS_dingo_log_switch_txn_detail)
              << fmt::format("[txn][region({})] Prewrite,", region->Id())
              << ", key: " << Helper::StringToHex(mutation.key())
              << " is locked conflict, lock_info: " << prev_lock_info.ShortDebugString();

          // add txn_result for response
          // setup lock_info
          *response->add_txn_result()->mutable_locked() = prev_lock_info;

          DINGO_LOG_IF(INFO, FLAGS_dingo_log_switch_txn_detail)
              << fmt::format("[txn][region({})] Prewrite,", region->Id())
              << ", lock_conflict, key: " << Helper::StringToHex(mutation.key())
              << ", lock_info: " << prev_lock_info.ShortDebugString();

          // need response to client
          continue;
        }
      }
    }
    // for pessimistic prewrite
    else {
      if (!prev_lock_info.primary_lock().empty()) {
        if (prev_lock_info.lock_ts() == start_ts) {
          DINGO_LOG_IF(INFO, FLAGS_dingo_log_switch_txn_detail)
              << fmt::format("[txn][region({})] Prewrite,", region->Id())
              << ", key: " << Helper::StringToHex(mutation.key())
              << " is locked by same start_ts, lock_info: " << prev_lock_info.ShortDebugString();

          // if this is not a PessimisticLock, it is a repeated prewrite, will skip write to raft state machine
          if (prev_lock_info.lock_type() != pb::store::Op::Lock) {
            DINGO_LOG_IF(INFO, FLAGS_dingo_log_switch_txn_detail)
                << fmt::format("[txn][region({})] Prewrite, start_ts: {}", region->Id(), start_ts)
                << ", pessimistic prewrite meet optimistic lock, this is a repeated prewrite, skip it, key: "
                << Helper::StringToHex(mutation.key()) << ", lock_info: " << prev_lock_info.ShortDebugString();

            // this is a repeated prewrite, will skip write to raft state machine
            is_repeated_prewrite = true;
          }
          // do pessimistic check
          else if (for_update_ts_checks.find(i) != for_update_ts_checks.end()) {
            if (prev_lock_info.for_update_ts() != for_update_ts_checks.at(i)) {
              DINGO_LOG_IF(INFO, FLAGS_dingo_log_switch_txn_detail)
                  << fmt::format("[txn][region({})] Prewrite,", region->Id())
                  << ", key: " << Helper::StringToHex(mutation.key())
                  << " is locked by same start_ts, but for_update_ts is not equal, lock_info: "
                  << prev_lock_info.ShortDebugString() << ", for_update_ts: " << for_update_ts_checks.at(i);

              // add txn_result for response
              // setup lock_info
              *response->add_txn_result()->mutable_locked() = prev_lock_info;

              // need response to client
              continue;
            }
          }
        } else {
          pb::store::WriteInfo prev_write_info;
          int64_t prev_commit_ts = 0;
          bool find_record = false;
          auto status =
              txn_reader.CheckCommittedRecord(start_ts, mutation.key(), prev_write_info, prev_commit_ts, find_record);
          if (!status.ok()) {
            DINGO_LOG(FATAL) << fmt::format("[txn][region({})] Prewrite,", region->Id())
                             << ", CheckCommittedRecord failed, key: " << Helper::StringToHex(mutation.key())
                             << ", start_ts: " << start_ts << ", status: " << status.error_str();
          }

          if (find_record) {
            if (use_async_commit) {
              response->set_min_commit_ts(prev_commit_ts);
            }

            if (try_one_pc) {
              response->set_one_pc_commit_ts(prev_commit_ts);
            }

            DINGO_LOG_IF(INFO, FLAGS_dingo_log_switch_txn_detail) << fmt::format(
                "[txn][region({})] transaction has been committed,just return. start_ts:{}, commit_ts:{}, "
                "write_info:{}",
                region->Id(), start_ts, prev_commit_ts, prev_write_info.ShortDebugString());

            return ValidateRegionForReadOnlyResponse(ctx, region);
          }

          DINGO_LOG_IF(INFO, FLAGS_dingo_log_switch_txn_detail)
              << fmt::format("[txn][region({})] Prewrite,", region->Id())
              << ", key: " << Helper::StringToHex(mutation.key())
              << " is locked conflict, lock_info: " << prev_lock_info.ShortDebugString();

          // add txn_result for response
          // setup lock_info
          *response->add_txn_result()->mutable_locked() = prev_lock_info;

          DINGO_LOG_IF(INFO, FLAGS_dingo_log_switch_txn_detail)
              << fmt::format("[txn][region({})] Prewrite,", region->Id())
              << ", lock_conflict, key: " << Helper::StringToHex(mutation.key())
              << ", lock_info: " << prev_lock_info.ShortDebugString();

          // need response to client
          continue;
        }
      }
    }

    // 2. check if the key is committed or rollbacked after start_ts
    //    if the key is committed or rollbacked after start_ts, return WriteConflict
    // 2.1 check rollback
    // if there is a rollback, there will be a key | start_ts : WriteInfo| in write_cf
    pb::store::WriteInfo write_info;
    auto ret1 = txn_reader.GetRollbackInfo(start_ts, mutation.key(), write_info);
    if (!ret1.ok()) {
      DINGO_LOG(FATAL) << fmt::format("[txn][region({})] Prewrite,", region->Id())
                       << ", get rollback info failed, key: " << Helper::StringToHex(mutation.key())
                       << ", start_ts: " << start_ts << ", status: " << ret1.error_str();
    }

    if (write_info.start_ts() == start_ts) {
      DINGO_LOG_IF(INFO, FLAGS_dingo_log_switch_txn_detail)
          << "find this transaction is rollbacked,return  SelfRolledBack , start_ts: " << start_ts
          << ", write_info: " << write_info.ShortDebugString();

      // prewrite meet write_conflict here
      // add txn_result for response
      // setup write_conflict ( this may not be necessary, when lock_info is set)
      auto *txn_result = response->add_txn_result();
      auto *write_conflict = txn_result->mutable_write_conflict();
      write_conflict->set_reason(::dingodb::pb::store::WriteConflict_Reason::WriteConflict_Reason_SelfRolledBack);
      write_conflict->set_start_ts(start_ts);
      write_conflict->set_conflict_ts(start_ts);
      write_conflict->set_key(mutation.key());
      // write_conflict->set_primary_key(lock_info.primary_lock());

      DINGO_LOG_IF(INFO, FLAGS_dingo_log_switch_txn_detail)
          << fmt::format("[txn][region({})] Prewrite,", region->Id()) << ", write_conflict, start_ts: " << start_ts
          << ", write_info: " << write_info.ShortDebugString();

      break;
    }

    // 2.2 check commit
    // if there is a commit, there will be a key | commit_ts : WriteInfo| in write_cf
    // for optimistic prewrite, we need to check if commit_ts >= start_ts
    // for pessimistic prewrite, we need to check if commit_ts >= for_update_ts, but this check is done in lock
    // phase, so we do not need to check here
    int64_t commit_ts = 0;
    auto ret2 =
        txn_reader.GetWriteInfo(0, Constant::kMaxVer, 0, mutation.key(), false, true, true, write_info, commit_ts);
    if (!ret2.ok()) {
      DINGO_LOG(FATAL) << fmt::format("[txn][region({})] Prewrite", region->Id())
                       << ", get write info failed, key: " << Helper::StringToHex(mutation.key())
                       << ", start_ts: " << start_ts << ", status: " << ret2.error_str();
    }

    DINGO_LOG_IF(INFO, FLAGS_dingo_log_switch_txn_detail)
        << fmt::format("[txn][region({})] Prewrite", region->Id()) << ", key: " << Helper::StringToHex(mutation.key())
        << ", start_ts: " << start_ts << ", commit_ts: " << commit_ts
        << ", write_info: " << write_info.ShortDebugString();

    if (commit_ts >= start_ts) {
      if (!need_check_pessimistic_lock) {
        pb::store::WriteInfo prev_write_info;
        int64_t prev_commit_ts = 0;
        bool find_record = false;
        auto status =
            txn_reader.CheckCommittedRecord(start_ts, mutation.key(), prev_write_info, prev_commit_ts, find_record);
        if (!status.ok()) {
          DINGO_LOG(FATAL) << fmt::format("[txn][region({})] Prewrite,", region->Id())
                           << ", CheckCommittedRecord failed, key: " << Helper::StringToHex(mutation.key())
                           << ", start_ts: " << start_ts << ", status: " << status.error_str();
        }

        if (find_record) {
          if (use_async_commit) {
            response->set_min_commit_ts(prev_commit_ts);
          }

          if (try_one_pc) {
            response->set_one_pc_commit_ts(prev_commit_ts);
          }

          DINGO_LOG_IF(INFO, FLAGS_dingo_log_switch_txn_detail) << fmt::format(
              "[txn][region({})] transaction has been committed,just return. start_ts:{}, commit_ts:{}, "
              "write_info:{}",
              region->Id(), start_ts, prev_commit_ts, prev_write_info.ShortDebugString());

          return ValidateRegionForReadOnlyResponse(ctx, region);
        }

        DINGO_LOG_IF(INFO, FLAGS_dingo_log_switch_txn_detail)
            << "Optimistic Prewrite find this transaction is committed after start_ts,return "
               "WriteConflict start_ts: "
            << start_ts << ", commit_ts: " << commit_ts << ", write_info: " << write_info.ShortDebugString();

        // prewrite meet write_conflict here
        // add txn_result for response
        // setup write_conflict ( this may not be necessary, when lock_info is set)
        auto *txn_result = response->add_txn_result();
        auto *write_conflict = txn_result->mutable_write_conflict();
        write_conflict->set_reason(::dingodb::pb::store::WriteConflict_Reason::WriteConflict_Reason_Optimistic);
        write_conflict->set_start_ts(start_ts);
        write_conflict->set_conflict_ts(commit_ts);
        write_conflict->set_key(mutation.key());
        // write_conflict->set_primary_key(lock_info.primary_lock());

        DINGO_LOG_IF(INFO, FLAGS_dingo_log_switch_txn_detail)
            << fmt::format("[txn][region({})] Prewrite", region->Id()) << ", write_conflict, start_ts: " << start_ts
            << ", commit_ts: " << commit_ts << ", write_info: " << write_info.ShortDebugString();
        break;
      } else {
        DINGO_LOG_IF(INFO, FLAGS_dingo_log_switch_txn_detail)
            << "Pessimistic Prewrite find this transaction is committed after start_ts, it's ok. start_ts: " << start_ts
            << ", commit_ts: " << commit_ts;
      }
    }

    // 3.check special mutation op.
    if (mutation.op() == pb::store::Op::PutIfAbsent) {
      // check if key is exist
      if (write_info.op() == pb::store::Op::Put) {
        response->add_keys_already_exist()->set_key(mutation.key());
        DINGO_LOG_IF(INFO, FLAGS_dingo_log_switch_txn_detail)
            << fmt::format("[txn][region({})] Prewrite", region->Id()) << ", put_if_absent, start_ts: " << start_ts
            << ", key: " << Helper::StringToHex(mutation.key()) << ", write_info: " << write_info.ShortDebugString();
        break;
      }
    } else if (mutation.op() == pb::store::Op::CheckNotExists) {
      // For CheckNotExists, this op is equal to PutIfAbsent, but we do not need to write anything, just check if key
      // is exist. So it is more likely to be a get op in prewrite.

      DINGO_LOG_IF(INFO, FLAGS_dingo_log_switch_txn_detail)
          << fmt::format("[txn][region({})] Prewrite", region->Id()) << ", key: " << Helper::StringToHex(mutation.key())
          << " is CheckNotExists, start_ts: " << start_ts << ", region_epoch: " << ctx->RegionEpoch().ShortDebugString()
          << ", mutations_size: " << mutations.size() << ", prev_write_info is: " << write_info.ShortDebugString();
      // CheckNotExists should not appear in a pessimistic prewrite, so check this here
      if (need_check_pessimistic_lock) {
        DINGO_LOG(ERROR) << fmt::format("[txn][region({})] Prewrite", region->Id())
                         << ", CheckNotExists should not appear in a pessimistic prewrite, key: "
                         << Helper::StringToHex(mutation.key()) << ", start_ts: " << start_ts
                         << ", region_epoch: " << ctx->RegionEpoch().ShortDebugString()
                         << ", mutations_size: " << mutations.size()
                         << ", prev_write_info is: " << write_info.ShortDebugString();

        return butil::Status(pb::error::Errno::EILLEGAL_PARAMTETERS,
                             "CheckNotExists should not appear in a pessimistic prewrite");
      }

      // check if key is exist
      if (write_info.op() == pb::store::Op::Put) {
        response->add_keys_already_exist()->set_key(mutation.key());
      }
    }

    if (BAIDU_UNLIKELY(is_repeated_prewrite)) {
      DINGO_LOG_IF(INFO, FLAGS_dingo_log_switch_txn_detail)
          << fmt::format("[txn][region({})] Prewrite,", region->Id())
          << ", key: " << Helper::StringToHex(mutation.key())
          << " is locked by same start_ts, this is a repeated prewrite, skip it, lock_info: "
          << prev_lock_info.ShortDebugString() << ", mutation: " << mutation.ShortDebugString();
      // if enable 1pc need to fallback to 2pc
      try_one_pc = false;
      use_async_commit = false;
      continue;
    }

    std::string lock_extra_data = lock_extra_datas.find(i) != lock_extra_datas.end() ? lock_extra_datas.at(i) : "";
    int64_t for_update_ts = for_update_ts_checks.find(i) != for_update_ts_checks.end() ? for_update_ts_checks.at(i) : 0;
    int64_t temp_min_commit_ts = 0;
    // 3.1 write data and lock
    auto ret3 = GenPrewriteDataAndLock(region, mutation, prev_lock_info, write_info, primary_lock, start_ts,
                                       for_update_ts, lock_ttl, txn_size, lock_extra_data, min_commit_ts, max_commit_ts,
                                       need_check_pessimistic_lock, try_one_pc, use_async_commit, secondaries,
                                       kv_puts_data, kv_puts_lock, locks_for_1pc, temp_min_commit_ts);
    if (!ret3.ok()) {
      if (ret3.error_code() == pb::error::Errno::EVALUE_EMPTY) {
        error->set_errcode(pb::error::Errno::EVALUE_EMPTY);
        error->set_errmsg("value is empty");
        return ret3;
      }
      return ret3;
    }
    if (try_one_pc || use_async_commit) {
      if (final_min_commit_ts < temp_min_commit_ts) {
        final_min_commit_ts = temp_min_commit_ts;
      }
    } else {
      final_min_commit_ts = 0;
    }
  }

  if (use_async_commit) {
    response->set_min_commit_ts(final_min_commit_ts);
  }
  if (response->txn_result_size() > 0) {
    DINGO_LOG_IF(INFO, FLAGS_dingo_log_switch_txn_detail)
        << fmt::format("[txn][region({})] Prewrite return txn_result,", region->Id())
        << ", txn_result_size: " << response->txn_result_size() << ", start_ts: " << start_ts
        << ", region_epoch: " << ctx->RegionEpoch().ShortDebugString() << ", mutations_size: " << mutations.size();
    return ValidateRegionForReadOnlyResponse(ctx, region);
  }
  if (response->keys_already_exist_size() > 0) {
    DINGO_LOG_IF(INFO, FLAGS_dingo_log_switch_txn_detail)
        << fmt::format("[txn][region({})] Prewrite return already_exist,", region->Id())
        << ", already_exist_size: " << response->keys_already_exist_size() << ", start_ts: " << start_ts
        << ", region_epoch: " << ctx->RegionEpoch().ShortDebugString() << ", mutations_size: " << mutations.size();
    return ValidateRegionForReadOnlyResponse(ctx, region);
  }
  if (try_one_pc) {
    if (locks_for_1pc.empty() && kv_puts_data.empty()) {
      response->set_one_pc_commit_ts(final_min_commit_ts);
      return ValidateRegionForReadOnlyResponse(ctx, region);
    }
    auto ret4 = OnePCommit(raft_engine, ctx, region, start_ts, final_min_commit_ts, locks_for_1pc, kv_puts_data);
    if (!ret4.ok()) {
      return ret4;
    }
    DINGO_LOG_IF(INFO, FLAGS_dingo_log_switch_txn_detail)
        << fmt::format("[txn][region({})] Prewrite 1PC commit", region->Id()) << ", start_ts:" << start_ts
        << " ,final_min_commit_ts:" << final_min_commit_ts;
    response->set_one_pc_commit_ts(final_min_commit_ts);
    return ret4;
  }
  FallbackTo1PCLocks(kv_puts_lock, kv_puts_data, locks_for_1pc);
  if (kv_puts_data.empty() && kv_puts_lock.empty()) {
    return ValidateRegionForReadOnlyResponse(ctx, region);
  }
  return DoPreWrite(raft_engine, ctx, region->Id(), start_ts, mutations.size(), kv_puts_data, kv_puts_lock);
}

bvar::LatencyRecorder g_txn_commit_latency("dingo_txn_commit");

butil::Status TxnEngineHelper::Commit(RawEnginePtr raw_engine, std::shared_ptr<Engine> raft_engine,
                                      std::shared_ptr<Context> ctx, store::RegionPtr region, int64_t start_ts,
                                      int64_t commit_ts, const std::vector<std::string> &keys) {
  BvarLatencyGuard bvar_guard(&g_txn_commit_latency);
  TxnDecisionGuard decision_guard(ctx->RegionId(), start_ts, commit_ts);
  if (!decision_guard.Acquired()) {
    return TxnDecisionGuard::Busy();
  }

  DINGO_LOG_IF(INFO, FLAGS_dingo_log_switch_txn_detail)
      << fmt::format("[txn][region({})] Commit, start_ts: {}", ctx->RegionId(), start_ts)
      << ", region_epoch: " << ctx->RegionEpoch().ShortDebugString() << ", commit_ts: " << commit_ts
      << ", keys_size: " << keys.size() << ", keys[0]: " << Helper::StringToHex(keys[0]);

  // print keys and index
  for (int i = 0; i < keys.size(); i++) {
    DINGO_LOG_IF(INFO, FLAGS_dingo_log_switch_txn_detail)
        << fmt::format("[txn][region({})] Commit, start_ts: {}", ctx->RegionId(), start_ts)
        << ", region_epoch: " << ctx->RegionEpoch().ShortDebugString() << ", commit_ts: " << commit_ts << ", keys[" << i
        << "]: " << Helper::StringToHex(keys[i]);
  }

  if (BAIDU_UNLIKELY(keys.size() > FLAGS_max_commit_count)) {
    DINGO_LOG(ERROR) << fmt::format("[txn][region({})] Commit, start_ts: {}", ctx->RegionId(), start_ts)
                     << ", region_epoch: " << ctx->RegionEpoch().ShortDebugString() << ", commit_ts: " << commit_ts
                     << ", keys_size: " << keys.size() << ", keys.size() > FLAGS_max_commit_count";
    return butil::Status(pb::error::Errno::EILLEGAL_PARAMTETERS, "commit keys.size() > FLAGS_max_commit_count");
  }

  if (commit_ts <= start_ts) {
    DINGO_LOG(ERROR) << fmt::format("[txn][region({})] Commit", region->Id())
                     << ", commit_ts is less than start_ts, region_id: " << ctx->RegionId()
                     << ", start_ts: " << start_ts << ", commit_ts: " << commit_ts;
    return butil::Status(pb::error::Errno::EILLEGAL_PARAMTETERS, "commit_ts is less than start_ts");
  }

  // create reader and writer
  TxnReader txn_reader(raw_engine);
  auto ret_init = txn_reader.Init();
  if (!ret_init.ok()) {
    DINGO_LOG(ERROR) << fmt::format("[txn][region({})] Commit", region->Id())
                     << ", init txn_reader failed, status: " << ret_init.error_str();
    return butil::Status(pb::error::Errno::EINTERNAL, "init txn_reader failed");
  }

  std::vector<pb::common::KeyValue> kv_puts_write;
  std::vector<std::string> kv_deletes_lock;

  auto *response = dynamic_cast<pb::store::TxnCommitResponse *>(ctx->Response());
  if (response == nullptr) {
    DINGO_LOG(ERROR) << fmt::format("[txn][region({})] Commit, start_ts: {}, commit_ts: {}", region->Id(), start_ts,
                                    commit_ts)
                     << ", response is nullptr";
    return butil::Status(pb::error::Errno::EINTERNAL, "response is nullptr");
  }
  auto *error = response->mutable_error();
  auto *txn_result = response->mutable_txn_result();

  // for every key, check and do commit, if primary key is failed, the whole commit is failed
  const auto unique_keys = DeduplicateKeysPreservingOrder(keys);
  const auto region_range = region->Range(false);
  std::unordered_set<std::string> checked_primaries;
  std::vector<pb::store::LockInfo> lock_infos;
  std::vector<pb::store::LockInfo> reclaimed_candidates;
  std::vector<std::string> orphan_locks_to_delete;
  bool has_exact_commit_evidence = false;
  std::optional<int64_t> safe_point;

  auto set_self_rolled_back = [&](const std::string &conflict_key) {
    auto *write_conflict = txn_result->mutable_write_conflict();
    write_conflict->set_reason(::dingodb::pb::store::WriteConflict_Reason::WriteConflict_Reason_SelfRolledBack);
    write_conflict->set_start_ts(start_ts);
    write_conflict->set_conflict_ts(start_ts);
    write_conflict->set_key(conflict_key);
  };

  auto set_commit_ts_expired = [&](const std::string &expired_key, int64_t required_min_commit_ts) {
    auto *commit_ts_expired = txn_result->mutable_commit_ts_expired();
    commit_ts_expired->set_start_ts(start_ts);
    commit_ts_expired->set_attempted_commit_ts(commit_ts);
    commit_ts_expired->set_key(expired_key);
    commit_ts_expired->set_min_commit_ts(required_min_commit_ts);
  };

  for (const auto &key : unique_keys) {
    pb::store::LockInfo lock_info;
    auto ret = ReadLockForResolution(txn_reader, key, lock_info);
    if (!ret.ok()) {
      DINGO_LOG(ERROR) << fmt::format("[txn][region({})] Commit, start_Ts: {}, commit_ts: {}", region->Id(), start_ts,
                                      commit_ts)
                       << ", get lock info failed, status: " << ret.error_str();
      error->set_errcode(static_cast<pb::error::Errno>(ret.error_code()));
      error->set_errmsg(ret.error_str());
      return ret;
    }

    KeyTxnWriteState key_state;
    ret = InspectKeyTxnWriteState(raw_engine, txn_reader, key, start_ts, key_state);
    if (!ret.ok()) {
      error->set_errcode(static_cast<pb::error::Errno>(ret.error_code()));
      error->set_errmsg(ret.error_str());
      return ret;
    }

    if (lock_info.lock_ts() == start_ts && lock_info.primary_lock() != key &&
        IsKeyInRegionRange(region_range, lock_info.primary_lock()) &&
        checked_primaries.insert(lock_info.primary_lock()).second) {
      const auto &pk = lock_info.primary_lock();
      KeyTxnWriteState pk_state;
      ret = InspectKeyTxnWriteState(raw_engine, txn_reader, pk, start_ts, pk_state);
      if (!ret.ok()) {
        error->set_errcode(static_cast<pb::error::Errno>(ret.error_code()));
        error->set_errmsg(ret.error_str());
        return ret;
      }
      if (pk_state.rolled_back) {
        set_self_rolled_back(pk);
        return ValidateRegionForReadOnlyResponse(ctx, region);
      }
      if (pk_state.commit_ts > 0 && pk_state.commit_ts != commit_ts) {
        error->set_errcode(pb::error::Errno::EILLEGAL_PARAMTETERS);
        error->set_errmsg("conflicting commit_ts with committed in-region primary");
        return butil::Status(pb::error::Errno::EILLEGAL_PARAMTETERS,
                             "conflicting commit_ts with committed in-region primary");
      }
      has_exact_commit_evidence |= pk_state.commit_ts == commit_ts;
      if (pk_state.commit_ts == 0) {
        pb::store::LockInfo pk_lock;
        ret = ReadLockForResolution(txn_reader, pk, pk_lock);
        if (!ret.ok()) {
          error->set_errcode(static_cast<pb::error::Errno>(ret.error_code()));
          error->set_errmsg(ret.error_str());
          return ret;
        }
        if (pk_lock.lock_ts() != start_ts) {
          if (pk_lock.lock_ts() > 0) {
            *txn_result->mutable_locked() = pk_lock;
          } else {
            auto *txn_not_found = txn_result->mutable_txn_not_found();
            txn_not_found->set_start_ts(start_ts);
            txn_not_found->set_primary_key(pk);
            txn_not_found->set_key(key);
          }
          return ValidateRegionForReadOnlyResponse(ctx, region);
        }
        if (pk_lock.lock_type() == pb::store::Op::Lock) {
          *txn_result->mutable_locked() = pk_lock;
          return ValidateRegionForReadOnlyResponse(ctx, region);
        }
        if (pk_lock.min_commit_ts() > 0 && commit_ts < pk_lock.min_commit_ts()) {
          set_commit_ts_expired(pk, pk_lock.min_commit_ts());
          return ValidateRegionForReadOnlyResponse(ctx, region);
        }
        ret = ValidateAsyncSecondaries(raw_engine, txn_reader, region_range, pk_lock, commit_ts, txn_result);
        if (!ret.ok()) {
          error->set_errcode(static_cast<pb::error::Errno>(ret.error_code()));
          error->set_errmsg(ret.error_str());
          return ret;
        }
        if (txn_result->has_write_conflict() || txn_result->has_commit_ts_expired()) {
          return ValidateRegionForReadOnlyResponse(ctx, region);
        }
      }
    }

    if (key_state.commit_ts > 0) {
      if (key_state.commit_ts != commit_ts) {
        error->set_errcode(pb::error::Errno::EILLEGAL_PARAMTETERS);
        error->set_errmsg("key already committed with different commit_ts");
        return butil::Status(pb::error::Errno::EILLEGAL_PARAMTETERS, "key already committed with different commit_ts");
      }
      has_exact_commit_evidence = true;
      if (lock_info.lock_ts() == start_ts) {
        orphan_locks_to_delete.push_back(key);
      }
      continue;
    }

    if (key_state.rolled_back) {
      set_self_rolled_back(key);
      return ValidateRegionForReadOnlyResponse(ctx, region);
    }

    if (lock_info.lock_ts() == start_ts) {
      if (lock_info.lock_type() == pb::store::Op::Lock) {
        DINGO_LOG(ERROR) << fmt::format("[txn][region({})] Commit, start_Ts: {}, commit_ts: {}", region->Id(), start_ts,
                                        commit_ts)
                         << ", meet a pessimistic lock, there must BUG in executor, key: " << Helper::StringToHex(key)
                         << ", lock_info: " << lock_info.ShortDebugString();
        *txn_result->mutable_locked() = lock_info;
        return ValidateRegionForReadOnlyResponse(ctx, region);
      } else if (lock_info.lock_type() != pb::store::Op::Put && lock_info.lock_type() != pb::store::Op::Delete &&
                 lock_info.lock_type() != pb::store::Op::PutIfAbsent) {
        DINGO_LOG(ERROR) << fmt::format("[txn][region({})] Commit, start_Ts: {}, commit_ts: {}", region->Id(), start_ts,
                                        commit_ts)
                         << ", meet a invalid lock_type, there must BUG in executor, key: " << Helper::StringToHex(key)
                         << ", lock_info: " << lock_info.ShortDebugString();
        *txn_result->mutable_locked() = lock_info;
        return ValidateRegionForReadOnlyResponse(ctx, region);
      }

      if (lock_info.min_commit_ts() > 0 && commit_ts < lock_info.min_commit_ts()) {
        set_commit_ts_expired(key, lock_info.min_commit_ts());
        return ValidateRegionForReadOnlyResponse(ctx, region);
      }

      ret = ValidateAsyncSecondaries(raw_engine, txn_reader, region_range, lock_info, commit_ts, txn_result);
      if (!ret.ok()) {
        return ret;
      }
      if (txn_result->has_write_conflict() || txn_result->has_commit_ts_expired()) {
        return ValidateRegionForReadOnlyResponse(ctx, region);
      }
    } else {
      if (lock_info.lock_ts() > 0) {
        DINGO_LOG(WARNING) << fmt::format("[txn][region({})] Commit, start_Ts: {}, commit_ts: {}", region->Id(),
                                          start_ts, commit_ts)
                           << ", txn_not_found with lock_info.lock_ts not equal to start_ts, key: "
                           << Helper::StringToHex(key) << ", lock_info: " << lock_info.ShortDebugString();

        *txn_result->mutable_locked() = lock_info;
        return ValidateRegionForReadOnlyResponse(ctx, region);
      }

      auto *txn_not_found = txn_result->mutable_txn_not_found();
      txn_not_found->set_start_ts(start_ts);
      txn_not_found->set_key(key);

      DINGO_LOG(ERROR) << fmt::format("[txn][region({})] Commit, start_Ts: {}, commit_ts: {}", region->Id(), start_ts,
                                      commit_ts)
                       << ", no committed and no rollbacked, there may be BUG, key: " << Helper::StringToHex(key)
                                      << ", start_ts: " << start_ts;

      return ValidateRegionForReadOnlyResponse(ctx, region);
    }
    if ((lock_info.lock_type() == pb::store::Op::Put || lock_info.lock_type() == pb::store::Op::Delete) &&
        key_state.newest_commit_ts >= commit_ts) {
      if (key_state.newest_commit_ts == commit_ts) {
        auto status = butil::Status(pb::error::EILLEGAL_PARAMTETERS,
                                    "commit_ts collides with another transaction's write");
        error->set_errcode(static_cast<pb::error::Errno>(status.error_code()));
        error->set_errmsg(status.error_str());
        return status;
      }
      reclaimed_candidates.push_back(std::move(lock_info));
    } else {
      lock_infos.push_back(std::move(lock_info));
    }
  }

  // A caller-supplied commit_ts and a successor are not proof that this
  // transaction committed. Gather exact evidence across the whole request
  // before classifying any reclaimed candidate, regardless of key order.
  for (const auto &lock_info : reclaimed_candidates) {
    auto status = VerifyReclaimedOrphanLock(raw_engine, txn_reader, region, lock_info.key(), start_ts, commit_ts,
                                            safe_point);
    if (!status.ok()) {
      error->set_errcode(static_cast<pb::error::Errno>(status.error_code()));
      error->set_errmsg(status.error_str());
      return status;
    }
    if (!has_exact_commit_evidence) {
      auto status = butil::Status(pb::error::Errno::EILLEGAL_PARAMTETERS,
                                  "reclaimed commit lacks exact commit evidence");
      error->set_errcode(static_cast<pb::error::Errno>(status.error_code()));
      error->set_errmsg(status.error_str());
      return status;
    }
    orphan_locks_to_delete.push_back(lock_info.key());
  }

  if (lock_infos.empty() && orphan_locks_to_delete.empty()) {
    return ValidateRegionForReadOnlyResponse(ctx, region);
  }
  auto ret = DoTxnCommit(raw_engine, raft_engine, ctx, region, lock_infos, start_ts, commit_ts,
                         orphan_locks_to_delete, txn_reader.GetSnapshot());
  if (!ret.ok()) {
    DINGO_LOG(ERROR) << fmt::format("[txn][region({})] Commit, commit_ts: {}, start_ts: {}", region->Id(), commit_ts,
                                    start_ts)
                     << ", do txn commit failed, status: " << ret.error_str();
    error->set_errcode(static_cast<pb::error::Errno>(ret.error_code()));
    error->set_errmsg(ret.error_str());
    return ret;
  }
  return butil::Status::OK();
}

bvar::LatencyRecorder g_txn_do_commit_latency("dingo_txn_do_commit");

butil::Status TxnEngineHelper::DoTxnCommit(RawEnginePtr raw_engine, std::shared_ptr<Engine> raft_engine,
                                           std::shared_ptr<Context> ctx, store::RegionPtr region,
                                           const std::vector<pb::store::LockInfo> &lock_infos, int64_t start_ts,
                                           int64_t commit_ts, const std::vector<std::string> &orphan_locks,
                                           const SnapshotPtr &snapshot) {
  BvarLatencyGuard bvar_guard(&g_txn_do_commit_latency);

  DINGO_LOG_IF(INFO, FLAGS_dingo_log_switch_txn_detail)
      << fmt::format("[txn][region({})] DoTxnCommit, start_ts: {}", region->Id(), start_ts)
      << ", region_epoch: " << ctx->RegionEpoch().ShortDebugString() << ", commit_ts: " << commit_ts
      << ", lock_infos_size: " << lock_infos.size();

  // create reader and writer
  auto reader = raw_engine->Reader();
  if (snapshot == nullptr) {
    return butil::Status(pb::error::EINTERNAL, "missing transaction snapshot for commit");
  }

  std::vector<pb::common::KeyValue> kv_puts_write;
  std::vector<std::string> kv_deletes_lock;
  std::vector<std::string> pending_inline_data;
  for (const auto &key : orphan_locks) {
    kv_deletes_lock.push_back(mvcc::Codec::EncodeKey(key, Constant::kLockVer));
  }

  pb::raft::TxnRaftRequest txn_raft_request;
  auto *cf_put_delete = txn_raft_request.mutable_multi_cf_put_and_delete();

  // for vector index region, commit to vector index
  auto *vector_add = cf_put_delete->mutable_vector_add();
  auto *vector_del = cf_put_delete->mutable_vector_del();

  // for document index region, commit to document index
  auto *document_add = cf_put_delete->mutable_document_add();
  auto *document_del = cf_put_delete->mutable_document_del();

  std::optional<int64_t> safe_point;
  // for every key, check and do commit, if primary key is failed, the whole commit is failed
  for (const auto &lock_info : lock_infos) {
    // 1.delete lock from lock_cf
    { kv_deletes_lock.push_back(mvcc::Codec::EncodeKey(lock_info.key(), Constant::kLockVer)); }

    if (lock_info.lock_type() == pb::store::Op::PutIfAbsent) {
      DINGO_LOG_IF(INFO, FLAGS_dingo_log_switch_txn_detail)
          << fmt::format("[txn][region({})] DoTxnCommit, start_ts: {} commit_ts: {}", region->Id(), start_ts, commit_ts)
          << ", lock_type is PutIfAbsent, skip it, lock_info: " << lock_info.ShortDebugString();
      continue;
    }

    // 2.put data to write_cf
    std::string data_value;
    auto value_status = LoadPendingValue(reader, snapshot, region, lock_info, commit_ts, safe_point, data_value);
    if (!value_status.ok()) {
      return value_status;
    }
    if (lock_info.lock_type() == pb::store::Op::Put || lock_info.lock_type() == pb::store::Op::Delete) {
      TxnReader txn_reader(raw_engine, snapshot);
      auto status = txn_reader.Init();
      if (!status.ok()) {
        return status;
      }
      KeyTxnWriteState state;
      status = InspectKeyTxnWriteState(raw_engine, txn_reader, lock_info.key(), start_ts, state);
      if (!status.ok()) {
        return status;
      }
      if (state.newest_commit_ts > commit_ts) {
        return butil::Status(pb::error::EINTERNAL, "unverified stale mutation cannot be committed over a successor");
      }
      // Writes not newer than commit_ts are not successors of this mutation.
    }

    {
      pb::common::KeyValue kv;
      std::string write_key = mvcc::Codec::EncodeKey(lock_info.key(), commit_ts);
      kv.set_key(write_key);

      pb::store::WriteInfo write_info;
      write_info.set_start_ts(start_ts);
      write_info.set_op(lock_info.lock_type());
      if (!lock_info.short_value().empty()) {
        write_info.set_short_value(data_value);
      } else if (lock_info.lock_type() == pb::store::Op::Put &&
                 data_value.size() <= FLAGS_max_short_value_in_write_cf) {
        // Move the temporary value into write_cf in the same Raft command.
        write_info.set_short_value(data_value);
        pending_inline_data.push_back(mvcc::Codec::EncodeKey(lock_info.key(), start_ts));
      }
      kv.set_value(write_info.SerializeAsString());

      kv_puts_write.push_back(kv);

      if (region->Type() == pb::common::INDEX_REGION &&
          region->Definition().index_parameter().has_vector_index_parameter()) {
        if (lock_info.lock_type() == pb::store::Op::Put) {
          pb::common::VectorWithId vector_with_id;
          auto ret = vector_with_id.ParseFromString(data_value);
          if (!ret) {
            DINGO_LOG(ERROR) << fmt::format("[txn][region({})] DoTxnCommit, start_ts: {} commit_ts: {}", region->Id(),
                                            start_ts, commit_ts)
                             << ", parse vector_with_id failed, key: " << Helper::StringToHex(lock_info.key())
                             << ", data_value: " << Helper::StringToHex(data_value)
                             << ", lock_info: " << lock_info.ShortDebugString();
            return butil::Status(pb::error::Errno::EINTERNAL, "parse vector_with_id failed");
          }

          *(vector_add->add_vectors()) = vector_with_id;
        } else if (lock_info.lock_type() == pb::store::Op::Delete) {
          auto vector_id = VectorCodec::UnPackageVectorId(lock_info.key());
          if (vector_id == 0) {
            DINGO_LOG(FATAL) << fmt::format("[txn][region({})] DoTxnCommit, start_ts: {} commit_ts: {}", region->Id(),
                                            start_ts, commit_ts)
                             << ", decode vector_id failed, key: " << Helper::StringToHex(lock_info.key())
                             << ", lock_info: " << lock_info.ShortDebugString();
          }

          vector_del->add_ids(vector_id);
        } else {
          DINGO_LOG(FATAL) << fmt::format("[txn][region({})] DoTxnCommit, start_ts: {} commit_ts: {}", region->Id(),
                                          start_ts, commit_ts)
                           << ", invalid lock_type, key: " << Helper::StringToHex(lock_info.key())
                           << ", lock_info: " << lock_info.ShortDebugString();
        }
      }

      if (region->Type() == pb::common::DOCUMENT_REGION &&
          region->Definition().index_parameter().has_document_index_parameter()) {
        if (lock_info.lock_type() == pb::store::Op::Put) {
          pb::common::DocumentWithId document_with_id;
          auto ret = document_with_id.ParseFromString(data_value);
          if (!ret) {
            DINGO_LOG(ERROR) << fmt::format("[txn][region({})] DoTxnCommit, start_ts: {} commit_ts: {}", region->Id(),
                                            start_ts, commit_ts)
                             << ", parse document_with_id failed, key: " << Helper::StringToHex(lock_info.key())
                             << ", data_value: " << Helper::StringToHex(data_value)
                             << ", lock_info: " << lock_info.ShortDebugString();
            return butil::Status(pb::error::Errno::EINTERNAL, "parse document_with_id failed");
          }

          *(document_add->add_documents()) = document_with_id;
        } else if (lock_info.lock_type() == pb::store::Op::Delete) {
          auto document_id = DocumentCodec::UnPackageDocumentId(lock_info.key());
          if (document_id == 0) {
            DINGO_LOG(FATAL) << fmt::format("[txn][region({})] DoTxnCommit, start_ts: {} commit_ts: {}", region->Id(),
                                            start_ts, commit_ts)
                             << ", decode document_id failed, key: " << Helper::StringToHex(lock_info.key())
                             << ", lock_info: " << lock_info.ShortDebugString();
          }

          document_del->add_ids(document_id);
        } else {
          DINGO_LOG(FATAL) << fmt::format("[txn][region({})] DoTxnCommit, start_ts: {} commit_ts: {}", region->Id(),
                                          start_ts, commit_ts)
                           << ", invalid lock_type, key: " << Helper::StringToHex(lock_info.key())
                           << ", lock_info: " << lock_info.ShortDebugString();
        }
      }
    }
  }

  if (kv_puts_write.empty() && kv_deletes_lock.empty()) {
    DINGO_LOG_IF(INFO, FLAGS_dingo_log_switch_txn_detail)
        << fmt::format("[txn][region({})] DoTxnCommit, start_ts: {} commit_ts: {}", region->Id(), start_ts, commit_ts)
        << ", kv_puts_write is empty and kv_deletes_lock is empty";
    return butil::Status::OK();
  }

  // after all mutations is processed, write into raft engine
  if (!kv_puts_write.empty()) {
    auto *write_puts = cf_put_delete->add_puts_with_cf();
    write_puts->set_cf_name(Constant::kTxnWriteCF);
    for (auto &kv_put : kv_puts_write) {
      auto *kv = write_puts->add_kvs();
      kv->set_key(kv_put.key());
      kv->set_value(kv_put.value());
    }
  }

  if (!kv_deletes_lock.empty()) {
    auto *lock_dels = cf_put_delete->add_deletes_with_cf();
    lock_dels->set_cf_name(Constant::kTxnLockCF);
    for (auto &kv_del : kv_deletes_lock) {
      lock_dels->add_keys(kv_del);
    }
  }

  if (!pending_inline_data.empty()) {
    auto *deletes = cf_put_delete->add_deletes_with_cf();
    deletes->set_cf_name(Constant::kTxnDataCF);
    for (const auto &key : pending_inline_data) {
      deletes->add_keys(key);
    }
  }
  auto ret = raft_engine->Write(ctx, WriteDataBuilder::BuildWrite(txn_raft_request));
  if (ret.error_code() == EPERM) {
    DINGO_LOG(ERROR) << fmt::format("[txn][region({})] DoTxnCommit, start_ts: {} commit_ts: {}", region->Id(), start_ts,
                                    commit_ts)
                     << ", write to raft engine failed, status: " << ret.error_str();
    return butil::Status(pb::error::Errno::ERAFT_NOTLEADER, ret.error_str());
  }

  return ret;
}

bvar::LatencyRecorder g_txn_check_txn_status_latency("dingo_txn_check_txn_status");

butil::Status TxnEngineHelper::CheckTxnStatus(RawEnginePtr raw_engine, std::shared_ptr<Engine> raft_engine,
                                              std::shared_ptr<Context> ctx, const std::string &primary_key,
                                              int64_t lock_ts, int64_t caller_start_ts, int64_t current_ts,
                                              bool force_sync_commit, bool rollback_if_not_exist) {
  BvarLatencyGuard bvar_guard(&g_txn_check_txn_status_latency);
  TxnDecisionGuard decision_guard(ctx->RegionId(), lock_ts);
  if (!decision_guard.Acquired()) {
    return TxnDecisionGuard::Busy();
  }

  DINGO_LOG_IF(INFO, FLAGS_dingo_log_switch_txn_detail)
      << fmt::format("[txn][region({})] CheckTxnStatus, primary_key: {}", ctx->RegionId(),
                     Helper::StringToHex(primary_key))
      << ", region_epoch: " << ctx->RegionEpoch().ShortDebugString() << ", lock_ts: " << lock_ts
      << ", caller_start_ts: " << caller_start_ts << ", current_ts: " << current_ts
      << ", force_sync_commit: " << force_sync_commit << ", rollback_if_not_exist: " << rollback_if_not_exist;

  // we need to do if primay_key is in this region'range in service before apply to raft state machine
  // use reader to get if the lock is exists, if lock is exists, check if the lock is expired its ttl, if expired do
  // rollback and return if not expired, return conflict if the lock is not exists, return commited the the lock's
  // ts is matched, but it is not a primary_key, return PrimaryMismatch
  // In the read-write conflict scenario, we may need to update the min_commit_ts of the primary_lock to reduce the
  // read-write confict. The executor will receive MinCommitTSPushed in CheckTxnStatus response, and will add the
  // lock_ts to Get and Scan requests's context, after this, the read-write conflict will be resolved. And the store
  // will bypass the lock conflict for the lock_ts. And if the executor commit lock in a commit_ts smaller than the
  // new min_commit_ts, it will received CommitTsExpired in TxnResultInfo. Executor need to get a new tso from
  // coordinator, then retry the commit.

  auto region = Server::GetInstance().GetRegion(ctx->RegionId());
  if (region == nullptr) {
    DINGO_LOG(ERROR) << fmt::format("[txn][region({})] CheckTxnStatus", ctx->RegionId())
                     << ", region is not found, region_id: " << ctx->RegionId();
    return butil::Status(pb::error::Errno::EREGION_NOT_FOUND, "region is not found");
  }

  // create reader and writer
  TxnReader txn_reader(raw_engine);
  auto ret_init = txn_reader.Init();
  if (!ret_init.ok()) {
    DINGO_LOG(ERROR) << fmt::format("[txn][region({})] CheckTxnStatus", region->Id()) << ", init txn_reader failed";
    return butil::Status(pb::error::Errno::EINTERNAL, "init txn_reader failed");
  }

  auto *response = dynamic_cast<pb::store::TxnCheckTxnStatusResponse *>(ctx->Response());
  if (response == nullptr) {
    DINGO_LOG(ERROR) << fmt::format("[txn][region({})] CheckTxnStatus, primary_key: {}", region->Id(), primary_key)
                     << ", response is nullptr";
    return butil::Status(pb::error::Errno::EINTERNAL, "response is nullptr");
  }
  auto *error = response->mutable_error();
  auto *txn_result = response->mutable_txn_result();

  // get lock info
  pb::store::LockInfo lock_info;
  auto ret = ReadLockForResolution(txn_reader, primary_key, lock_info);
  if (!ret.ok()) {
    return ret;
  }
  const bool matching_lock = lock_info.lock_ts() == lock_ts;
  if (matching_lock && lock_info.key() != lock_info.primary_lock()) {
    *txn_result->mutable_primary_mismatch()->mutable_lock_info() = lock_info;
    return ValidateRegionForReadOnlyResponse(ctx, region);
  }

  KeyTxnWriteState state;
  ret = InspectKeyTxnWriteState(raw_engine, txn_reader, primary_key, lock_ts, state);
  if (!ret.ok()) {
    return ret;
  }
  if (state.commit_ts > 0) {
    if (matching_lock) {
      ret = DeleteOrphanLocks(raft_engine, ctx, {primary_key});
      if (!ret.ok()) {
        return ret;
      }
    }
    response->set_lock_ttl(0);
    response->set_commit_ts(state.commit_ts);
    response->set_action(pb::store::Action::LockNotExistDoNothing);
    return matching_lock ? butil::Status::OK() : ValidateRegionForReadOnlyResponse(ctx, region);
  }

  if (state.rolled_back) {
    if (matching_lock) {
      std::vector<std::string> with_data, without_data, missing;
      (lock_info.short_value().empty() ? with_data : without_data).push_back(primary_key);
      ret = DoRollback(raw_engine, raft_engine, ctx, with_data, without_data, missing, lock_ts);
      if (!ret.ok()) {
        return ret;
      }
    }
    response->set_lock_ttl(0);
    response->set_commit_ts(0);
    response->set_action(pb::store::Action::LockNotExistRollback);
    return matching_lock ? butil::Status::OK() : ValidateRegionForReadOnlyResponse(ctx, region);
  }

  if (matching_lock) {
    // for async commit
    if (lock_info.use_async_commit()) {
      if (force_sync_commit) {
        DINGO_LOG_IF(INFO, FLAGS_dingo_log_switch_txn_detail)
            << fmt::format("[txn][region({})] CheckTxnStatus,", region->Id())
            << "fallback is set, check_txn_status treats it as a non-async-commit txn"
            << "primary_key: " << primary_key << ", lock_info: " << lock_info.ShortDebugString()
            << ", lock_ts: " << lock_ts << ", caller_start_ts: " << caller_start_ts << ", current_ts: " << current_ts;
      } else {
        *txn_result->mutable_locked() = lock_info;
        // async-commit locks can't be resolved until they expire.
        response->set_lock_ttl(0);
        return ValidateRegionForReadOnlyResponse(ctx, region);
      }
    }

    // for pessimistic lock, we just return lock_info, let executor decide to backoff or unlock
    if (lock_info.lock_type() == pb::store::Op::Lock) {
      DINGO_LOG(WARNING) << fmt::format("[txn][region({})] CheckTxnStatus,", region->Id())
                         << ", pessimistic lock, found locked for executor, primary_key: " << primary_key
                         << ", lock_info: " << lock_info.ShortDebugString() << ", lock_ts: " << lock_ts
                         << ", caller_start_ts: " << caller_start_ts << ", current_ts: " << current_ts;
      ;
      *txn_result->mutable_locked() = lock_info;

      // if the lock is not expired, try to update the min_commit_ts in the next code block, so we cannot return
      // now.

    } else if (lock_info.lock_type() != pb::store::Op::Put && lock_info.lock_type() != pb::store::Op::Delete &&
               lock_info.lock_type() != pb::store::Op::PutIfAbsent) {
      DINGO_LOG(ERROR) << fmt::format("[txn][region({})] CheckTxnStatus,", region->Id())
                       << ", invalid lock_type, key: " << lock_info.key() << ", caller_start_ts: " << caller_start_ts
                       << ", current_ts: " << current_ts << ", lock_info: " << lock_info.ShortDebugString();

      *txn_result->mutable_locked() = lock_info;
      response->set_action(pb::store::Action::NoAction);
      response->set_lock_ttl(lock_info.lock_ttl());

      return ValidateRegionForReadOnlyResponse(ctx, region);
    }

    int64_t current_ms = current_ts >> 18;

    DINGO_LOG_IF(INFO, FLAGS_dingo_log_switch_txn_detail)
        << fmt::format("[txn][region({})] CheckTxnStatus,", region->Id())
        << "lock is exists, check ttl, lock_info: " << lock_info.ShortDebugString() << ", current_ms: " << current_ms;

    if (lock_info.lock_ttl() >= current_ms) {
      DINGO_LOG_IF(INFO, FLAGS_dingo_log_switch_txn_detail)
          << fmt::format("[txn][region({})] CheckTxnStatus,", region->Id())
          << "lock is not expired, return conflict, lock_info: " << lock_info.ShortDebugString()
          << ", current_ms: " << current_ms;

      response->set_lock_ttl(lock_info.lock_ttl());
      response->set_commit_ts(0);

      // check if we need to update the min_commit_ts
      // for valid lock, we can update min_commit_ts to reduce read-write conflict.
      bool min_commit_ts_pushed = false;
      if (lock_info.min_commit_ts() < caller_start_ts) {
        lock_info.set_min_commit_ts(caller_start_ts);

        auto ret = DoUpdateLock(raft_engine, ctx, lock_info);
        if (!ret.ok()) {
          DINGO_LOG(ERROR) << fmt::format("[txn][region({})] CheckTxnStatus,", region->Id())
                           << ", update lock failed, primary_key: " << Helper::StringToHex(primary_key)
                           << ", lock_ts: " << lock_ts << ", status: " << ret.error_str();
          error->set_errcode(static_cast<pb::error::Errno>(ret.error_code()));
          error->set_errmsg(ret.error_str());
          return ret;
        }

        response->set_action(pb::store::Action::MinCommitTSPushed);
        min_commit_ts_pushed = true;

        DINGO_LOG_IF(INFO, FLAGS_dingo_log_switch_txn_detail)
            << fmt::format("[txn][region({})] CheckTxnStatus,", region->Id())
            << ", update min_commit_ts, primary_key: " << Helper::StringToHex(primary_key)
            << ", Action: " << pb::store::Action_Name(pb::store::Action::MinCommitTSPushed);
      } else {
        response->set_action(pb::store::Action::NoAction);

        DINGO_LOG_IF(INFO, FLAGS_dingo_log_switch_txn_detail)
            << fmt::format("[txn][region({})] CheckTxnStatus,", region->Id())
            << ", no need to update min_commit_ts, primary_key: " << Helper::StringToHex(primary_key)
            << ", Action: " << pb::store::Action_Name(pb::store::Action::NoAction);
      }

      return min_commit_ts_pushed ? butil::Status::OK() : ValidateRegionForReadOnlyResponse(ctx, region);
    }

    DINGO_LOG_IF(INFO, FLAGS_dingo_log_switch_txn_detail)
        << fmt::format("[txn][region({})] CheckTxnStatus,", region->Id())
        << "lock is expired, do rollback, lock_info: " << lock_info.ShortDebugString()
        << ", current_ms: " << current_ms;

    // lock is expired, do rollback
    std::vector<std::string> keys_to_rollback_with_data;
    std::vector<std::string> keys_to_rollback_without_data;
    std::vector<std::string> keys_miss_lock_to_rollback;
    if (lock_info.short_value().empty()) {
      keys_to_rollback_with_data.push_back(primary_key);
    } else {
      keys_to_rollback_without_data.push_back(primary_key);
    }
    DINGO_LOG(INFO) << fmt::format("[txn][region({})] CheckTxnStatus,", region->Id())
                    << ", do rollback, primary_key: " << Helper::StringToHex(primary_key) << ", lock_ts: " << lock_ts
                    << ", lock_info: " << lock_info.ShortDebugString();
    int64_t known_commit_ts = 0;
    auto ret = DoRollbackInternal(raw_engine, raft_engine, ctx, keys_to_rollback_with_data,
                                  keys_to_rollback_without_data, keys_miss_lock_to_rollback, lock_ts,
                                  &known_commit_ts, nullptr, false, false, false);
    if (!ret.ok()) {
      DINGO_LOG(ERROR) << fmt::format("[txn][region({})] CheckTxnStatus,", region->Id())
                       << ", rollback failed, primary_key: " << Helper::StringToHex(primary_key)
                       << ", lock_ts: " << lock_ts << ", status: " << ret.error_str();
      return ret;
    }

    response->set_lock_ttl(0);
    response->set_commit_ts(known_commit_ts);
    response->set_action(known_commit_ts > 0 ? ::dingodb::pb::store::Action::LockNotExistDoNothing
                                             : ::dingodb::pb::store::Action::TTLExpireRollback);
    return butil::Status::OK();
  }

  if (!rollback_if_not_exist) {
    auto *txn_not_found = txn_result->mutable_txn_not_found();
    txn_not_found->set_primary_key(primary_key);
    txn_not_found->set_start_ts(lock_ts);
    return ValidateRegionForReadOnlyResponse(ctx, region);
  }
  ret = MarkRollBackOnMissingLock(raw_engine, raft_engine, ctx, primary_key, lock_ts);
  if (!ret.ok()) {
    return ret;
  }
  response->set_lock_ttl(0);
  response->set_commit_ts(0);
  response->set_action(pb::store::Action::LockNotExistRollback);
  return butil::Status::OK();
}

bvar::LatencyRecorder g_txn_batch_rollback_latency("dingo_txn_batch_rollback");

butil::Status TxnEngineHelper::BatchRollback(RawEnginePtr raw_engine, std::shared_ptr<Engine> raft_engine,
                                             std::shared_ptr<Context> ctx, int64_t start_ts,
                                             const std::vector<std::string> &keys) {
  BvarLatencyGuard bvar_guard(&g_txn_batch_rollback_latency);
  TxnDecisionGuard decision_guard(ctx->RegionId(), start_ts, /*decision=*/0);
  if (!decision_guard.Acquired()) {
    return TxnDecisionGuard::Busy();
  }

  DINGO_LOG_IF(INFO, FLAGS_dingo_log_switch_txn_detail)
      << fmt::format("[txn][region({})] BatchRollback, start_ts: {}", ctx->RegionId(), start_ts)
      << ", region_epoch: " << ctx->RegionEpoch().ShortDebugString() << ", keys_size: " << keys.size();

  if (BAIDU_UNLIKELY(keys.size() > FLAGS_max_rollback_count)) {
    DINGO_LOG(ERROR) << fmt::format("[txn][region({})] BatchRollback, start_ts: {}", ctx->RegionId(), start_ts)
                     << ", region_epoch: " << ctx->RegionEpoch().ShortDebugString() << ", keys_size: " << keys.size()
                     << ", keys.size() > FLAGS_max_rollback_count";
    return butil::Status(pb::error::Errno::EILLEGAL_PARAMTETERS, "rollback keys.size() > FLAGS_max_rollback_count");
  }

  auto region = Server::GetInstance().GetRegion(ctx->RegionId());
  if (region == nullptr) {
    DINGO_LOG(ERROR) << fmt::format("[txn][region({})] BatchRollback", ctx->RegionId())
                     << ", region is not found, region_id: " << ctx->RegionId();
    return butil::Status(pb::error::Errno::EREGION_NOT_FOUND, "region is not found");
  }

  // create reader and writer
  TxnReader txn_reader(raw_engine);
  auto ret_init = txn_reader.Init();
  if (!ret_init.ok()) {
    DINGO_LOG(ERROR) << fmt::format("[txn][region({})] BatchRollback", region->Id())
                     << ", init txn_reader failed, status: " << ret_init.error_str();
    return butil::Status(pb::error::Errno::EINTERNAL, "init txn_reader failed");
  }

  auto *response = dynamic_cast<pb::store::TxnBatchRollbackResponse *>(ctx->Response());
  if (response == nullptr) {
    DINGO_LOG(ERROR) << fmt::format("[txn][region({})] BatchRollback, start_ts: {}", region->Id(), start_ts)
                     << ", response is nullptr";
    return butil::Status(pb::error::Errno::EINTERNAL, "response is nullptr");
  }
  auto *txn_result = response->mutable_txn_result();

  // if keys is not empty, we only do resolve lock for these keys
  if (keys.empty()) {
    DINGO_LOG(WARNING) << fmt::format("[txn][region({})] BatchRollback, ", region->Id()) << ", nothing to do";
    return ValidateRegionForReadOnlyResponse(ctx, region);
  }

  std::vector<std::string> keys_to_rollback_with_data;
  std::vector<std::string> keys_to_rollback_without_data;
  std::vector<std::string> keys_miss_lock_to_rollback;
  for (const auto &key : DeduplicateKeysPreservingOrder(keys)) {
    pb::store::LockInfo lock_info;
    auto ret = ReadLockForResolution(txn_reader, key, lock_info);
    if (!ret.ok()) {
      return ret;
    }

    // A failed primary prewrite can leave only secondary locks. DoRollback
    // checks the missing key for a commit before writing a rollback marker.
    if (lock_info.primary_lock().empty()) {
      keys_miss_lock_to_rollback.push_back(key);
      continue;
    }

    if (lock_info.lock_ts() != start_ts || lock_info.lock_type() == pb::store::Op::Lock) {
      KeyTxnWriteState state;
      auto status = InspectKeyTxnWriteState(raw_engine, txn_reader, key, start_ts, state);
      if (!status.ok()) {
        return status;
      }
      if (state.commit_ts > 0) {
        return CannotRollbackCommitted();
      }
      if (lock_info.lock_ts() != start_ts && !state.rolled_back) {
        std::optional<int64_t> safe_point;
        if (GetTenantGcSafePoint(region, safe_point) > start_ts) {
          return RollbackDecisionMayBeReclaimed();
        }
      }
    }

    if (lock_info.lock_ts() != start_ts) {
      DINGO_LOG(WARNING) << fmt::format("[txn][region({})] BatchRollback, ", region->Id())
                         << ", txn_not_found with lock_info.lock_ts not equal to start_ts, key: "
                         << Helper::StringToHex(key) << ", start_ts: " << start_ts
                         << ", lock_info: " << lock_info.ShortDebugString();

      // it's not a legal rollback, return lock_info
      auto *locked = txn_result->mutable_locked();
      *locked = lock_info;
      return ValidateRegionForReadOnlyResponse(ctx, region);
    }

    // if the lock is a pessimistic lock, can't do rollback
    if (lock_info.lock_type() == pb::store::Op::Lock) {
      DINGO_LOG(ERROR) << fmt::format("[txn][region({})] BatchRollback, ", region->Id())
                       << ", pessimistic lock, can't do rollback, key: " << Helper::StringToHex(key)
                       << ", start_ts: " << start_ts << ", lock_info: " << lock_info.ShortDebugString();

      // it's not a legal rollback, return lock_info
      auto *locked = txn_result->mutable_locked();
      *locked = lock_info;
      return ValidateRegionForReadOnlyResponse(ctx, region);
    } else if (lock_info.lock_type() != pb::store::Op::Put && lock_info.lock_type() != pb::store::Op::Delete &&
               lock_info.lock_type() != pb::store::Op::PutIfAbsent) {
      DINGO_LOG(ERROR) << fmt::format("[txn][region({})] ResolveLock,", region->Id())
                       << ", invalid lock_type, key: " << lock_info.key() << ", start_ts: " << start_ts
                       << ", lock_info: " << lock_info.ShortDebugString();
      *txn_result->mutable_locked() = lock_info;
      return ValidateRegionForReadOnlyResponse(ctx, region);
    }

    if (lock_info.short_value().empty()) {
      keys_to_rollback_with_data.push_back(key);
    } else {
      keys_to_rollback_without_data.push_back(key);
    }
  }

  // do rollback
  auto ret = DoRollbackWithOptions(raw_engine, raft_engine, ctx, keys_to_rollback_with_data,
                                   keys_to_rollback_without_data, keys_miss_lock_to_rollback, start_ts,
                                   /*reject_committed=*/true);
  if (!ret.ok()) {
    DINGO_LOG(ERROR) << fmt::format("[txn][region({})] BatchRollback, ", region->Id())
                     << ", rollback failed, status: " << ret.error_str();
    return ret;
  }

  return butil::Status::OK();
}

bvar::LatencyRecorder g_txn_do_rollback_latency("dingo_txn_do_rollback");

namespace {

butil::Status DoRollbackInternal(RawEnginePtr raw_engine, std::shared_ptr<Engine> raft_engine,
                                 std::shared_ptr<Context> ctx,
                                 const std::vector<std::string> &keys_to_rollback_with_data,
                                 const std::vector<std::string> &keys_to_rollback_without_data,
                                 const std::vector<std::string> &keys_miss_lock_to_rollback, int64_t start_ts,
                                 int64_t *known_commit_ts_io = nullptr, bool *known_rolled_back_io = nullptr,
                                 bool possible_gc = false, bool known_primary_rollback = false,
                                 bool reject_committed = false) {
  if (keys_to_rollback_without_data.empty() && keys_to_rollback_with_data.empty() &&
      keys_miss_lock_to_rollback.empty()) {
    if (possible_gc && !known_primary_rollback && (known_commit_ts_io == nullptr || *known_commit_ts_io <= 0)) {
      return butil::Status(pb::error::EILLEGAL_PARAMTETERS, "rollback decision may have been reclaimed by GC");
    }
    DINGO_LOG_IF(INFO, FLAGS_dingo_log_switch_txn_detail) << "[txn]Rollback nothing to do, start_ts: " << start_ts;
    const auto region = Server::GetInstance().GetRegion(ctx->RegionId());
    if (region == nullptr) {
      return butil::Status(pb::error::Errno::EREGION_NOT_FOUND, "region is not found");
    }
    return ValidateRegionForReadOnlyResponse(ctx, region);
  }

  // Every rollback entry point holds the actual key latches (plus any in-region primary).
  // Recheck all keys before building any data delete or rollback marker.
  TxnReader reader(raw_engine);
  auto status = reader.Init();
  if (!status.ok()) {
    return status;
  }
  const auto region = Server::GetInstance().GetRegion(ctx->RegionId());
  if (region == nullptr) {
    return butil::Status(pb::error::Errno::EREGION_NOT_FOUND, "region is not found");
  }
  const auto range = region->Range(false);

  struct PreparedRollbackItem {
    std::string key;
    bool delete_lock{false};
    bool delete_data{false};
    bool verify_reclaimed{false};
    KeyTxnWriteState state;
  };

  std::vector<PreparedRollbackItem> items;
  items.reserve(keys_to_rollback_without_data.size() + keys_to_rollback_with_data.size() +
                keys_miss_lock_to_rollback.size());
  std::unordered_set<std::string> seen_keys;
  auto add_items = [&](const std::vector<std::string> &src, bool delete_lock, bool delete_data) {
    for (const auto &key : src) {
      if (seen_keys.insert(key).second) {
        items.push_back(PreparedRollbackItem{key, delete_lock, delete_data, false, KeyTxnWriteState{}});
      }
    }
  };
  add_items(keys_to_rollback_without_data, /*delete_lock=*/true, /*delete_data=*/false);
  add_items(keys_to_rollback_with_data, /*delete_lock=*/true, /*delete_data=*/true);
  add_items(keys_miss_lock_to_rollback, /*delete_lock=*/false, /*delete_data=*/false);

  RollbackDecisionTracker tracker;
  tracker.saw_possible_gc = possible_gc;
  tracker.saw_primary_rollback = known_primary_rollback;
  if (known_commit_ts_io != nullptr && *known_commit_ts_io > 0) {
    tracker.saw_committed = true;
    tracker.committed_ts = *known_commit_ts_io;
  }
  if (known_rolled_back_io != nullptr && *known_rolled_back_io) {
    if (tracker.saw_committed) {
      return butil::Status(pb::error::Errno::EILLEGAL_PARAMTETERS, "conflicting commit evidence during rollback");
    }
    tracker.saw_rolled_back = true;
  }

  std::unordered_set<std::string> checked_primaries;
  std::vector<std::string> extra_missing_lock_primaries;
  for (auto &item : items) {
    status = InspectKeyTxnWriteState(raw_engine, reader, item.key, start_ts, item.state);
    if (!status.ok()) {
      return status;
    }
    if (reject_committed && item.state.commit_ts > 0) {
      return CannotRollbackCommitted();
    }
    status = ObserveRollbackKey(tracker, item.state, region, start_ts);
    if (!status.ok()) {
      return status;
    }
    if (!item.delete_lock && item.state.commit_ts == 0 && !item.state.rolled_back &&
        GetTenantGcSafePoint(region, tracker.safe_point) > start_ts) {
      // A committed Delete and its decision can both be reclaimed without a
      // successor. Missing lock plus no exact write below the safe point is
      // therefore ambiguous even when no newer commit remains.
      tracker.saw_possible_gc = true;
    }
    if (item.delete_lock) {
      pb::store::LockInfo lock;
      status = ReadLockForResolution(reader, item.key, lock);
      if (!status.ok()) {
        return status;
      }
      if (lock.lock_ts() != start_ts) {
        return butil::Status(pb::error::Errno::EINTERNAL, "lock changed during rollback");
      }
      item.verify_reclaimed = lock.lock_type() == pb::store::Op::Put || lock.lock_type() == pb::store::Op::Delete;
      status = ObserveStaleLockForRollback(raw_engine, reader, region, lock, item.state, start_ts, tracker);
      if (!status.ok()) {
        return status;
      }
      const auto &primary = lock.primary_lock();
      if (primary == item.key && item.state.rolled_back) {
        tracker.saw_primary_rollback = true;
      }
      if (primary == item.key && lock.use_async_commit() && !item.state.rolled_back && item.state.commit_ts == 0) {
        // A successful secondary commit removes its lock. Re-read the listed
        // keys under the primary latch before making a durable rollback decision.
        for (const auto &secondary : lock.secondaries()) {
          if (!IsKeyInRegionRange(range, secondary)) {
            continue;
          }
          KeyTxnWriteState secondary_state;
          status = InspectKeyTxnWriteState(raw_engine, reader, secondary, start_ts, secondary_state);
          if (!status.ok()) {
            return status;
          }
          if (reject_committed && secondary_state.commit_ts > 0) {
            return CannotRollbackCommitted();
          }
          if (secondary_state.commit_ts > 0 || secondary_state.rolled_back || secondary_state.has_newer_commit) {
            status = ObserveRollbackKey(tracker, secondary_state, region, start_ts);
            if (!status.ok()) {
              return status;
            }
          }
          if (secondary_state.commit_ts == 0 && !secondary_state.rolled_back &&
              GetTenantGcSafePoint(region, tracker.safe_point) > start_ts) {
            pb::store::LockInfo secondary_lock;
            status = ReadLockForResolution(reader, secondary, secondary_lock);
            if (!status.ok()) {
              return status;
            }
            if (secondary_lock.lock_ts() != start_ts ||
                (secondary_lock.lock_type() != pb::store::Op::Put &&
                 secondary_lock.lock_type() != pb::store::Op::Delete &&
                 secondary_lock.lock_type() != pb::store::Op::PutIfAbsent)) {
              tracker.saw_possible_gc = true;
            } else {
              status = ObserveStaleLockForRollback(raw_engine, reader, region, secondary_lock, secondary_state,
                                                   start_ts, tracker);
              if (!status.ok()) {
                return status;
              }
            }
          }
        }
      }
      if (primary != item.key && IsKeyInRegionRange(range, primary) && checked_primaries.insert(primary).second) {
        KeyTxnWriteState primary_state;
        status = InspectKeyTxnWriteState(raw_engine, reader, primary, start_ts, primary_state);
        if (!status.ok()) {
          return status;
        }
        if (primary_state.rolled_back) {
          tracker.saw_primary_rollback = true;
        }
        if (reject_committed && primary_state.commit_ts > 0) {
          return CannotRollbackCommitted();
        }
        if (primary_state.commit_ts > 0 || primary_state.rolled_back || primary_state.has_newer_commit) {
          status = ObserveRollbackKey(tracker, primary_state, region, start_ts);
          if (!status.ok()) {
            return status;
          }
        }
        if (primary_state.commit_ts == 0 && seen_keys.find(primary) == seen_keys.end()) {
          pb::store::LockInfo primary_lock;
          status = ReadLockForResolution(reader, primary, primary_lock);
          if (!status.ok()) {
            return status;
          }
          if (primary_lock.lock_ts() == start_ts) {
            return butil::Status(pb::error::Errno::EILLEGAL_PARAMTETERS,
                                 "cannot rollback secondary while in-region primary lock is still uncommitted");
          }
          if (!primary_state.rolled_back && !primary_state.has_newer_commit) {
            if (GetTenantGcSafePoint(region, tracker.safe_point) > start_ts) {
              tracker.saw_possible_gc = true;
            } else {
              extra_missing_lock_primaries.push_back(primary);
            }
          }
        }
      }
    }
  }

  // A standalone status check must not manufacture a rollback marker on a
  // superseded primary and thereby authorize a later secondary rollback.
  if (tracker.saw_possible_gc && !tracker.saw_committed && !tracker.saw_primary_rollback) {
    return butil::Status(pb::error::EILLEGAL_PARAMTETERS, "rollback decision may have been reclaimed by GC");
  }

  if (tracker.saw_committed) {
    for (const auto &item : items) {
      if (!item.delete_lock || !item.verify_reclaimed || item.state.commit_ts > 0) {
        continue;
      }
      status = VerifyReclaimedOrphanLock(raw_engine, reader, region, item.key, start_ts, tracker.committed_ts,
                                         tracker.safe_point);
      if (!status.ok()) {
        return status;
      }
    }
  }

  if (known_commit_ts_io != nullptr && tracker.saw_committed) {
    *known_commit_ts_io = tracker.committed_ts;
  }
  if (known_rolled_back_io != nullptr && tracker.saw_rolled_back) {
    *known_rolled_back_io = true;
  }

  std::vector<pb::common::KeyValue> kv_puts_write;
  std::vector<std::string> kv_deletes_lock;
  std::vector<std::string> kv_deletes_data;

  for (const auto &item : items) {
    if (item.delete_lock) {
      kv_deletes_lock.push_back(mvcc::Codec::EncodeKey(item.key, Constant::kLockVer));
    }
    if (tracker.saw_committed || item.state.commit_ts > 0) {
      continue;  // Transaction committed: remove only stale locks, never delete data or write Rollback.
    }
    if (item.delete_data) {
      kv_deletes_data.push_back(mvcc::Codec::EncodeKey(item.key, start_ts));
    }
    if (!item.state.rolled_back) {
      pb::store::WriteInfo write;
      write.set_start_ts(start_ts);
      write.set_op(pb::store::Op::Rollback);
      auto &kv = kv_puts_write.emplace_back();
      kv.set_key(mvcc::Codec::EncodeKey(item.key, start_ts));
      kv.set_value(write.SerializeAsString());
    }
  }

  if (!tracker.saw_committed) {
    for (const auto &primary : extra_missing_lock_primaries) {
      pb::store::WriteInfo write;
      write.set_start_ts(start_ts);
      write.set_op(pb::store::Op::Rollback);
      auto &kv = kv_puts_write.emplace_back();
      kv.set_key(mvcc::Codec::EncodeKey(primary, start_ts));
      kv.set_value(write.SerializeAsString());
    }
  }

  if (kv_puts_write.empty() && kv_deletes_lock.empty() && kv_deletes_data.empty()) {
    DINGO_LOG_IF(INFO, FLAGS_dingo_log_switch_txn_detail) << "[txn]Rollback nothing to do, start_ts: " << start_ts;
    return ValidateRegionForReadOnlyResponse(ctx, region);
  }

  pb::raft::TxnRaftRequest txn_raft_request;
  auto *cf_put_delete = txn_raft_request.mutable_multi_cf_put_and_delete();

  if (!kv_puts_write.empty()) {
    auto *write_puts = cf_put_delete->add_puts_with_cf();
    write_puts->set_cf_name(Constant::kTxnWriteCF);
    for (auto &kv_put : kv_puts_write) {
      auto *kv = write_puts->add_kvs();
      kv->set_key(kv_put.key());
      kv->set_value(kv_put.value());
    }
  }

  if (!kv_deletes_lock.empty()) {
    auto *lock_dels = cf_put_delete->add_deletes_with_cf();
    lock_dels->set_cf_name(Constant::kTxnLockCF);
    for (auto &key_del : kv_deletes_lock) {
      lock_dels->add_keys(key_del);
    }
  }

  if (!kv_deletes_data.empty()) {
    auto *data_dels = cf_put_delete->add_deletes_with_cf();
    data_dels->set_cf_name(Constant::kTxnDataCF);
    for (auto &key_del : kv_deletes_data) {
      data_dels->add_keys(key_del);
    }
  }

  auto ret = raft_engine->Write(ctx, WriteDataBuilder::BuildWrite(txn_raft_request));
  if (ret.error_code() == EPERM) {
    DINGO_LOG(ERROR) << "[txn]Rollback failed, start_ts: " << start_ts << ", error_code: " << ret.error_code()
                     << ", error_msg: " << ret.error_str();
    return butil::Status(pb::error::Errno::ERAFT_NOTLEADER, ret.error_str());
  }

  // A superseded prewrite may have no exact decision before this write.
  // Propagate the Rollback we actually persisted, even for an all-superseded page.
  if (ret.ok() && known_rolled_back_io != nullptr && !kv_puts_write.empty()) {
    *known_rolled_back_io = true;
  }
  return ret;
}

}  // namespace

namespace {

butil::Status DoRollbackWithOptions(RawEnginePtr raw_engine, std::shared_ptr<Engine> raft_engine,
                                    std::shared_ptr<Context> ctx,
                                    std::vector<std::string> &keys_to_rollback_with_data,
                                    std::vector<std::string> &keys_to_rollback_without_data,
                                    std::vector<std::string> &keys_miss_lock_to_rollback, int64_t start_ts,
                                    bool reject_committed) {
  BvarLatencyGuard bvar_guard(&g_txn_do_rollback_latency);

  DINGO_LOG_IF(INFO, FLAGS_dingo_log_switch_txn_detail)
      << "[txn]Rollback start_ts: " << start_ts << ", keys_count_with_data: " << keys_to_rollback_with_data.size()
      << ", keys_count_without_data: " << keys_to_rollback_without_data.size()
      << ", keys_miss_lock_to_rollback:" << keys_miss_lock_to_rollback.size();

  return DoRollbackInternal(raw_engine, raft_engine, ctx, keys_to_rollback_with_data, keys_to_rollback_without_data,
                            keys_miss_lock_to_rollback, start_ts, nullptr, nullptr, false, false, reject_committed);
}

}  // namespace

// Internal resolution keeps its existing commit cleanup semantics. Only the
// direct BatchRollback entrypoint enables reject_committed.
butil::Status TxnEngineHelper::DoRollback(RawEnginePtr raw_engine, std::shared_ptr<Engine> raft_engine,
                                          std::shared_ptr<Context> ctx,
                                          std::vector<std::string> &keys_to_rollback_with_data,
                                          std::vector<std::string> &keys_to_rollback_without_data,
                                          std::vector<std::string> &keys_miss_lock_to_rollback, int64_t start_ts) {
  return DoRollbackWithOptions(raw_engine, raft_engine, ctx, keys_to_rollback_with_data,
                               keys_to_rollback_without_data, keys_miss_lock_to_rollback, start_ts,
                               /*reject_committed=*/false);
}

// MarkRollBackOnMissingLock
butil::Status TxnEngineHelper::MarkRollBackOnMissingLock(RawEnginePtr raw_engine, std::shared_ptr<Engine> raft_engine,
                                                         std::shared_ptr<Context> ctx, std::string primary_key,
                                                         int64_t start_ts) {
  DINGO_LOG_IF(INFO, FLAGS_dingo_log_switch_txn_detail) << "[txn]MarkRollBackOnMissingLock start_ts: " << start_ts
                                                        << ", primary_key: " << Helper::StringToHex(primary_key);

  std::vector<std::string> empty;
  std::vector<std::string> missing{std::move(primary_key)};
  return DoRollback(raw_engine, raft_engine, ctx, empty, empty, missing, start_ts);
}

bvar::LatencyRecorder g_txn_check_secondary_locks_latency("dingo_txn_check_secondary_locks");

/// Check secondary locks of an async commit transaction.
///
/// If all prewritten locks exist, the lock information is returned.
/// Otherwise, it returns the commit timestamp of the transaction.
butil::Status TxnEngineHelper::TxnCheckSecondaryLocks(RawEnginePtr raw_engine, std::shared_ptr<Engine> raft_engine,
                                                      std::shared_ptr<Context> ctx, store::RegionPtr region,
                                                      int64_t start_ts, const std::vector<std::string> &keys) {
  BvarLatencyGuard bvar_guard(&g_txn_check_secondary_locks_latency);
  TxnDecisionGuard decision_guard(ctx->RegionId(), start_ts);
  if (!decision_guard.Acquired()) {
    return TxnDecisionGuard::Busy();
  }

  DINGO_LOG_IF(INFO, FLAGS_dingo_log_switch_txn_detail)
      << fmt::format("[txn][region({})] CheckSecondaryLocks, start_ts: {}", ctx->RegionId(), start_ts)
      << ", region_epoch: " << ctx->RegionEpoch().ShortDebugString() << ", keys_size: " << keys.size();

  if (BAIDU_UNLIKELY(keys.size() > FLAGS_max_resolve_count)) {
    DINGO_LOG(ERROR) << fmt::format("[txn][region({})] CheckSecondaryLocks, start_ts: {}", ctx->RegionId(), start_ts)
                     << ", region_epoch: " << ctx->RegionEpoch().ShortDebugString() << ", keys_size: " << keys.size()
                     << ", keys.size() > FLAGS_max_resolve_count";
    return butil::Status(pb::error::Errno::EILLEGAL_PARAMTETERS, "resolve keys.size() > FLAGS_max_resolve_count");
  }

  TxnReader txn_reader(raw_engine);
  auto ret_init = txn_reader.Init();
  if (!ret_init.ok()) {
    DINGO_LOG(ERROR) << fmt::format("[txn][region({})] CheckSecondaryLocks", region->Id())
                     << ", init txn_reader failed, status: " << ret_init.error_str();
    return butil::Status(pb::error::Errno::EINTERNAL, "init txn_reader failed");
  }

  auto *response = dynamic_cast<pb::store::TxnCheckSecondaryLocksResponse *>(ctx->Response());
  if (response == nullptr) {
    DINGO_LOG(ERROR) << fmt::format("[txn][region({})] CheckSecondaryLocks, start_ts: {}", region->Id(), start_ts)
                     << ", response is nullptr";
    return butil::Status(pb::error::Errno::EINTERNAL, "response is nullptr");
  }
  auto *txn_result = response->mutable_txn_result();

  for (const auto &key : DeduplicateKeysPreservingOrder(keys)) {
    pb::store::LockInfo lock_info;
    auto ret = ReadLockForResolution(txn_reader, key, lock_info);
    if (!ret.ok()) {
      return ret;
    }

    KeyTxnWriteState state;
    ret = InspectKeyTxnWriteState(raw_engine, txn_reader, key, start_ts, state);
    if (!ret.ok()) {
      return ret;
    }

    if (state.commit_ts > 0) {
      if (lock_info.lock_ts() == start_ts) {
        ret = DeleteOrphanLocks(raft_engine, ctx, {key});
        if (!ret.ok()) {
          return ret;
        }
      }
      response->clear_locks();
      response->set_commit_ts(state.commit_ts);
      return lock_info.lock_ts() == start_ts ? butil::Status::OK()
                                             : ValidateRegionForReadOnlyResponse(ctx, region);
    }

    if (state.rolled_back) {
      if (lock_info.lock_ts() == start_ts) {
        std::vector<std::string> with_data;
        std::vector<std::string> without_data;
        std::vector<std::string> missing;
        (lock_info.short_value().empty() ? with_data : without_data).push_back(key);
        ret = DoRollback(raw_engine, raft_engine, ctx, with_data, without_data, missing, start_ts);
        if (!ret.ok()) {
          return ret;
        }
      }
      response->clear_locks();
      response->set_commit_ts(0);
      return lock_info.lock_ts() == start_ts ? butil::Status::OK()
                                             : ValidateRegionForReadOnlyResponse(ctx, region);
    }

    if (lock_info.lock_ts() == start_ts) {
      if (lock_info.lock_type() != pb::store::Op::Put && lock_info.lock_type() != pb::store::Op::Delete &&
          lock_info.lock_type() != pb::store::Op::PutIfAbsent) {
        DINGO_LOG(ERROR) << fmt::format("[txn][region({})] CheckSecondaryLocks, start_Ts: {}", region->Id(), start_ts)
                         << ", meet a invalid lock_type, there must BUG in executor, key: " << Helper::StringToHex(key)
                         << ", lock_info: " << lock_info.ShortDebugString();
        response->clear_locks();
        *txn_result->mutable_locked() = lock_info;
        return ValidateRegionForReadOnlyResponse(ctx, region);
      }
      response->add_locks()->Swap(&lock_info);
      continue;
    }

    auto ret3 = MarkRollBackOnMissingLock(raw_engine, raft_engine, ctx, key, start_ts);
    if (!ret3.ok()) {
      DINGO_LOG(ERROR) << fmt::format("[txn][region({})] CheckSecondaryLocks", region->Id())
                       << ", MarkRollBackOnMissingLock failed: " << ret3.error_str();
      return ret3;
    }

    response->clear_locks();
    auto *txn_not_found = txn_result->mutable_txn_not_found();
    txn_not_found->set_primary_key(key);
    txn_not_found->set_start_ts(start_ts);
    DINGO_LOG(WARNING)
        << fmt::format("[txn][region({})] CheckSecondaryLocks,", region->Id())
        << ", cannot found the transaction, mark rollback on missing lock, return txn_not_found, secondary_key: "
        << Helper::StringToHex(key) << ", start_ts: " << start_ts << ", lock_info: " << lock_info.ShortDebugString();
    return butil::Status::OK();
  }
  return ValidateRegionForReadOnlyResponse(ctx, region);
}

bvar::LatencyRecorder g_txn_resolve_lock_latency("dingo_txn_resolve_lock");

namespace {

// Explicit requests hold their latches in StoreService. For txn_infos the
// caller acquires the scanned keys first. Never act on a pre-latch LockInfo.
butil::Status ResolveLockKeys(RawEnginePtr raw_engine, std::shared_ptr<Engine> raft_engine,
                              std::shared_ptr<Context> ctx, store::RegionPtr region, int64_t start_ts,
                              int64_t commit_ts, const std::vector<std::string> &keys,
                              pb::store::TxnResultInfo *txn_result, int64_t *known_commit_ts_io = nullptr,
                              bool *known_rolled_back_io = nullptr, bool *unproven_reclaimed_io = nullptr,
                              bool validate_only = false, bool known_primary_rollback = false) {
  int64_t observed_commit_ts = known_commit_ts_io != nullptr ? *known_commit_ts_io : 0;
  bool observed_rolled_back = known_rolled_back_io != nullptr ? *known_rolled_back_io : false;
  if (observed_commit_ts > 0 && observed_rolled_back) {
    return butil::Status(pb::error::EILLEGAL_PARAMTETERS, "conflicting commit and rollback state");
  }

  TxnReader reader(raw_engine);
  auto status = reader.Init();
  if (!status.ok()) {
    return status;
  }

  const auto region_range = region->Range(false);
  enum class PrimaryState { kLocked, kCommitted, kSuperseded };
  std::map<std::string, PrimaryState> checked_primaries;
  std::optional<int64_t> safe_point;
  std::vector<pb::store::LockInfo> pending;
  std::vector<pb::store::LockInfo> reclaimed_candidates;
  std::vector<std::string> reclaimed_primaries;
  std::vector<std::string> orphan_locks;
  std::vector<std::string> with_data;
  std::vector<std::string> without_data;
  bool observed_possible_gc = false;
  for (const auto &key : DeduplicateKeysPreservingOrder(keys)) {
    pb::store::LockInfo lock;
    status = ReadLockForResolution(reader, key, lock);
    if (!status.ok()) {
      return status;
    }
    if (lock.lock_ts() != start_ts) {
      // A secondary may have committed or rolled back and lost its lock while we were waiting for latches.
      KeyTxnWriteState missing;
      status = InspectKeyTxnWriteState(raw_engine, reader, key, start_ts, missing);
      if (!status.ok()) {
        return status;
      }
      if (missing.rolled_back) {
        if (commit_ts > 0 || observed_commit_ts > 0) {
          return butil::Status(pb::error::EILLEGAL_PARAMTETERS, "resolve conflicts with rolled back key");
        }
        observed_rolled_back = true;
      }
      if (missing.commit_ts > 0) {
        if (observed_rolled_back || (commit_ts > 0 && missing.commit_ts != commit_ts) ||
            (observed_commit_ts > 0 && missing.commit_ts != observed_commit_ts)) {
          return butil::Status(pb::error::EILLEGAL_PARAMTETERS, "resolve conflicts with committed key");
        }
        observed_commit_ts = missing.commit_ts;
      }
      if (commit_ts == 0 && missing.commit_ts == 0 && !missing.rolled_back &&
          GetTenantGcSafePoint(region, safe_point) > start_ts) {
        observed_possible_gc = true;
      }
      continue;
    }
    if (lock.lock_type() != pb::store::Op::Put && lock.lock_type() != pb::store::Op::Delete &&
        lock.lock_type() != pb::store::Op::PutIfAbsent) {
      *txn_result->mutable_locked() = lock;
      return ValidateRegionForReadOnlyResponse(ctx, region);
    }

    if (commit_ts == 0) {
      (lock.short_value().empty() ? with_data : without_data).push_back(key);
      continue;
    }

    // CheckTxnStatus can return the original commit timestamp for an
    // orphan primary. Do not rewrite an already committed secondary.
    KeyTxnWriteState state;
    status = InspectKeyTxnWriteState(raw_engine, reader, key, start_ts, state);
    if (!status.ok()) {
      return status;
    }
    if (state.rolled_back || (state.commit_ts > 0 && state.commit_ts != commit_ts)) {
      return butil::Status(pb::error::Errno::EILLEGAL_PARAMTETERS, "resolve conflicts with transaction write");
    }
    if (state.commit_ts > 0) {
      if (observed_rolled_back || (observed_commit_ts > 0 && observed_commit_ts != state.commit_ts)) {
        return butil::Status(pb::error::Errno::EILLEGAL_PARAMTETERS, "resolve conflicts with committed key");
      }
      observed_commit_ts = state.commit_ts;
    }
    if (lock.min_commit_ts() > 0 && commit_ts < lock.min_commit_ts()) {
      return butil::Status(pb::error::Errno::EILLEGAL_PARAMTETERS, "resolve commit_ts < lock.min_commit_ts");
    }
    if (state.commit_ts == 0) {
      status = ValidateAsyncSecondaries(raw_engine, reader, region_range, lock, commit_ts, nullptr);
      if (!status.ok()) {
        return status;
      }
    }
    const auto &primary = lock.primary_lock();
    auto pk = checked_primaries.find(primary);
    if (primary != key && IsKeyInRegionRange(region_range, primary) && pk == checked_primaries.end()) {
      KeyTxnWriteState pk_state;
      status = InspectKeyTxnWriteState(raw_engine, reader, primary, start_ts, pk_state);
      if (!status.ok()) {
        return status;
      }
      if (pk_state.rolled_back || (pk_state.commit_ts > 0 && pk_state.commit_ts != commit_ts)) {
        return butil::Status(pb::error::Errno::EILLEGAL_PARAMTETERS,
                             "resolve conflicts with in-region primary write state");
      }
      if (pk_state.commit_ts > 0) {
        if (observed_rolled_back || (observed_commit_ts > 0 && observed_commit_ts != pk_state.commit_ts)) {
          return butil::Status(pb::error::Errno::EILLEGAL_PARAMTETERS,
                               "resolve conflicts with committed in-region primary");
        }
        observed_commit_ts = pk_state.commit_ts;
        pk = checked_primaries.emplace(primary, PrimaryState::kCommitted).first;
      } else {
        pb::store::LockInfo pk_lock;
        status = ReadLockForResolution(reader, primary, pk_lock);
        if (!status.ok()) {
          return status;
        }
        if (pk_lock.lock_ts() != start_ts) {
          if (pk_state.newest_commit_ts <= commit_ts) {
            return butil::Status(pb::error::Errno::EILLEGAL_PARAMTETERS,
                                 "cannot commit-resolve secondary when in-region primary lacks commit and lock");
          }
          reclaimed_primaries.push_back(primary);
          pk = checked_primaries.emplace(primary, PrimaryState::kSuperseded).first;
        } else {
          if (pk_lock.lock_type() == pb::store::Op::Lock) {
            *txn_result->mutable_locked() = pk_lock;
            return ValidateRegionForReadOnlyResponse(ctx, region);
          }
          if (pk_lock.min_commit_ts() > 0 && commit_ts < pk_lock.min_commit_ts()) {
            return butil::Status(pb::error::Errno::EILLEGAL_PARAMTETERS,
                                 "resolve commit_ts < in-region primary min_commit_ts");
          }
          status = ValidateAsyncSecondaries(raw_engine, reader, region_range, pk_lock, commit_ts, nullptr);
          if (!status.ok()) {
            return status;
          }
          pk = checked_primaries.emplace(primary, PrimaryState::kLocked).first;
        }
      }
    }
    if (state.commit_ts > 0) {
      orphan_locks.push_back(key);
      continue;
    }
    if ((lock.lock_type() == pb::store::Op::Put || lock.lock_type() == pb::store::Op::Delete) &&
        state.newest_commit_ts >= commit_ts) {
      if (state.newest_commit_ts == commit_ts) {
        return butil::Status(pb::error::EILLEGAL_PARAMTETERS,
                             "commit_ts collides with another transaction's write");
      }
      reclaimed_candidates.push_back(std::move(lock));
      continue;
    }
    if (validate_only) {
      std::string value;
      status = LoadPendingValue(raw_engine->Reader(), reader.GetSnapshot(), region, lock, commit_ts, safe_point, value);
      if (!status.ok()) {
        return status;
      }
    } else {
      pending.push_back(std::move(lock));
    }
  }

  const bool has_exact_commit_evidence = observed_commit_ts == commit_ts;
  for (const auto &primary : reclaimed_primaries) {
    status = VerifyReclaimedOrphanLock(raw_engine, reader, region, primary, start_ts, commit_ts, safe_point);
    if (!status.ok()) {
      return status;
    }
    if (!has_exact_commit_evidence) {
      if (unproven_reclaimed_io != nullptr) {
        *unproven_reclaimed_io = true;
      }
      if (!validate_only) {
        return butil::Status(pb::error::Errno::EILLEGAL_PARAMTETERS,
                             "reclaimed commit lacks exact commit evidence");
      }
    }
  }
  for (const auto &lock : reclaimed_candidates) {
    status = VerifyReclaimedOrphanLock(raw_engine, reader, region, lock.key(), start_ts, commit_ts, safe_point);
    if (!status.ok()) {
      return status;
    }
    if (!has_exact_commit_evidence) {
      if (unproven_reclaimed_io != nullptr) {
        *unproven_reclaimed_io = true;
      }
      if (!validate_only) {
        return butil::Status(pb::error::Errno::EILLEGAL_PARAMTETERS,
                             "reclaimed commit lacks exact commit evidence");
      }
    } else {
      orphan_locks.push_back(lock.key());
    }
  }

  if (known_commit_ts_io != nullptr) {
    *known_commit_ts_io = observed_commit_ts;
  }
  if (known_rolled_back_io != nullptr) {
    *known_rolled_back_io = observed_rolled_back;
  }
  if (validate_only) {
    return ValidateRegionForReadOnlyResponse(ctx, region);
  }
  if (commit_ts == 0) {
    if (with_data.empty() && without_data.empty() &&
        (!observed_possible_gc || known_primary_rollback || observed_commit_ts > 0)) {
      return ValidateRegionForReadOnlyResponse(ctx, region);
    }
    return DoRollbackInternal(raw_engine, raft_engine, ctx, with_data, without_data, {}, start_ts,
                              known_commit_ts_io != nullptr ? known_commit_ts_io : &observed_commit_ts,
                              known_rolled_back_io != nullptr ? known_rolled_back_io : &observed_rolled_back,
                              observed_possible_gc, known_primary_rollback);
  }
  if (pending.empty() && orphan_locks.empty()) {
    return ValidateRegionForReadOnlyResponse(ctx, region);
  }
  return TxnEngineHelper::DoTxnCommit(raw_engine, raft_engine, ctx, region, pending, start_ts, commit_ts, orphan_locks,
                                      reader.GetSnapshot());
}

}  // namespace

butil::Status TxnEngineHelper::BatchResolveLock(RawEnginePtr raw_engine, std::shared_ptr<Engine> raft_engine,
                                                std::shared_ptr<Context> ctx, store::RegionPtr region,
                                                const std::map<int64_t, int64_t> &txn_infos,
                                                pb::store::TxnResultInfo *txn_result) {
  if (txn_infos.empty()) {
    return ValidateRegionForReadOnlyResponse(ctx, region);
  }
  for (const auto &[start_ts, commit_ts] : txn_infos) {
    TxnDecisionGuard decision_guard(ctx->RegionId(), start_ts, commit_ts);
    if (!decision_guard.Acquired()) {
      return TxnDecisionGuard::Busy();
    }
    const auto region_range = region->Range(false);
    bool has_more = false;
    std::vector<pb::store::LockInfo> locks;
    std::vector<std::string> keys;
    // Keep the original lock iterator for the entire pass. A secondary that
    // commits while we wait for the primary latch must stay in the candidate set.
    auto stream = Stream::New(FLAGS_max_resolve_count);
    auto validate_region = [&]() {
      auto status = ServiceHelper::ValidateRegionState(region);
      if (!status.ok()) {
        return status;
      }
      status = ServiceHelper::ValidateRegionEpoch(ctx->RegionEpoch(), region);
      if (!status.ok()) {
        return status;
      }
      return ServiceHelper::ValidateRange(region->Range(false));
    };
    auto scan_page = [&]() {
      auto status = validate_region();
      if (!status.ok()) {
        return status;
      }
      locks.clear();
      keys.clear();
      has_more = false;
      std::string end_key;
      status = ScanLockInfo(stream, raw_engine, start_ts, start_ts + 1, region_range, 0, locks, has_more, end_key);
      if (!status.ok()) {
        return status;
      }
      if (locks.empty()) {
        // Do not accept an empty page if Split/CommitMerge changed the region
        // after the first check but while the snapshot was being created.
        return validate_region();
      }
      if (has_more) {
        // ScanLockInfo leaves the iterator on the last result, even at the region boundary.
        if (end_key + '\0' >= region_range.end_key()) {
          has_more = false;
        } else {
          auto cursor = std::static_pointer_cast<TxnScanLockStreamState>(stream->StreamState());
          cursor->iter->Next();
          status = cursor->iter->Status();
          if (!status.ok()) {
            return status;
          }
          has_more = cursor->iter->Valid();
        }
      }
      for (const auto &lock : locks) {
        keys.push_back(lock.key());
      }
      return butil::Status::OK();
    };

    auto status = scan_page();
    if (!status.ok()) {
      return status;
    }
    if (locks.empty()) {
      continue;
    }

    const std::string primary = locks.front().primary_lock();
    const bool local_primary = IsKeyInRegionRange(region_range, primary);
    int64_t known_commit_ts = 0;
    bool known_rolled_back = false;
    bool known_primary_rollback = false;
    bool known_unproven_reclaimed = false;

    bool validate_pages = true;
    bool need_exclusive = true;
    int validation_pass = 0;  // 0: original, 1: original revalidation, 2: fresh snapshot.
    RollbackDecisionTracker tracker;
    while (validate_pages) {
      // Each pass uses a new snapshot and must observe the current safe point.
      // Decision evidence itself remains cumulative across all passes.
      tracker.safe_point.reset();
      // Decision evidence is cumulative across the original revalidation and
      // fresh snapshot. Only the candidate locks are replaced between passes.
      // Every local secondary commit also latches its primary. Acquire that
      // latch BEFORE checking any page and hold it through the primary decision.
      std::unique_ptr<LatchContext> decision_latches;
      if (local_primary) {
        status = ServiceHelper::AcquireLatchesWithInRegionPrimaries(region, ctx->RegionEpoch(), {primary}, primary,
                                                                    true, start_ts, decision_latches);
        if (!status.ok()) {
          return status;
        }
      }
      DEFER(if (decision_latches) { ServiceHelper::LatchesRelease(*decision_latches); });

      TxnReader reader(raw_engine);
      KeyTxnWriteState pk_state;
      if (commit_ts == 0) {
        status = reader.Init();
        if (!status.ok()) {
          return status;
        }
        if (local_primary) {
          status = InspectKeyTxnWriteState(raw_engine, reader, primary, start_ts, pk_state);
          if (!status.ok()) {
            return status;
          }
          if (pk_state.commit_ts > 0 || pk_state.rolled_back || pk_state.has_newer_commit) {
            tracker.saw_primary_rollback = pk_state.rolled_back;
            status = ObserveRollbackKey(tracker, pk_state, region, start_ts);
            if (!status.ok()) {
              return status;
            }
          }
          if (pk_state.commit_ts == 0 && !pk_state.rolled_back &&
              GetTenantGcSafePoint(region, tracker.safe_point) > start_ts) {
            pb::store::LockInfo primary_lock;
            status = ReadLockForResolution(reader, primary, primary_lock);
            if (!status.ok()) {
              return status;
            }
            if (primary_lock.lock_ts() != start_ts) {
              tracker.saw_possible_gc = true;
            }
          }
        }
      }
      // Validate the entire transaction before writing the first page. Keep
      // memory bounded by one page, even for transactions with millions of keys.
      bool has_uncommitted_mutation_candidate = false;
      while (!locks.empty()) {
        for (const auto &lock : locks) {
          if (lock.primary_lock() != primary) {
            return butil::Status(pb::error::EILLEGAL_PARAMTETERS, "inconsistent primary during batch resolution");
          }
          if (commit_ts == 0) {
            KeyTxnWriteState state;
            status = InspectKeyTxnWriteState(raw_engine, reader, lock.key(), start_ts, state);
            if (!status.ok()) {
              return status;
            }
            status = ObserveRollbackKey(tracker, state, region, start_ts);
            if (!status.ok()) {
              return status;
            }
            pb::store::LockInfo current_lock;
            status = ReadLockForResolution(reader, lock.key(), current_lock);
            if (!status.ok()) {
              return status;
            }
            if (current_lock.lock_ts() != start_ts) {
              if (state.commit_ts == 0 && !state.rolled_back &&
                  GetTenantGcSafePoint(region, tracker.safe_point) > start_ts) {
                tracker.saw_possible_gc = true;
              }
            } else {
              has_uncommitted_mutation_candidate |=
                  state.commit_ts == 0 && (current_lock.lock_type() == pb::store::Op::Put ||
                                           current_lock.lock_type() == pb::store::Op::Delete);
              status = ObserveStaleLockForRollback(raw_engine, reader, region, current_lock, state, start_ts, tracker);
              if (!status.ok()) {
                return status;
              }
            }
          }
        }
        if (commit_ts > 0) {
          status = ResolveLockKeys(raw_engine, raft_engine, ctx, region, start_ts, commit_ts, keys, txn_result,
                                   &known_commit_ts, &known_rolled_back, &known_unproven_reclaimed,
                                   /*validate_only=*/true);
          if (!status.ok() || txn_result->has_locked()) {
            return status;
          }
        }
        if (!has_more) {
          break;
        }
        status = scan_page();
        if (!status.ok()) {
          return status;
        }
      }
      if (commit_ts == 0 && tracker.saw_committed && has_uncommitted_mutation_candidate) {
        // The final commit timestamp may have been discovered on a later page.
        // Rewind the original candidate stream and validate every remaining
        // uncommitted mutation before the primary or first page is written.
        auto cursor = std::dynamic_pointer_cast<TxnScanLockStreamState>(stream->StreamState());
        if (cursor == nullptr || cursor->iter == nullptr) {
          return butil::Status(pb::error::EINTERNAL, "missing lock scan iterator");
        }
        cursor->iter->Seek(mvcc::Codec::EncodeKey(region_range.start_key(), Constant::kLockVer));
        status = cursor->iter->Status();
        if (!status.ok()) {
          return status;
        }
        status = scan_page();
        if (!status.ok()) {
          return status;
        }
        while (!locks.empty()) {
          for (const auto &lock : locks) {
            pb::store::LockInfo current_lock;
            status = ReadLockForResolution(reader, lock.key(), current_lock);
            if (!status.ok()) {
              return status;
            }
            if (current_lock.lock_ts() != start_ts ||
                (current_lock.lock_type() != pb::store::Op::Put &&
                 current_lock.lock_type() != pb::store::Op::Delete)) {
              continue;
            }
            KeyTxnWriteState state;
            status = InspectKeyTxnWriteState(raw_engine, reader, lock.key(), start_ts, state);
            if (!status.ok()) {
              return status;
            }
            if (state.commit_ts == 0) {
              status = VerifyReclaimedOrphanLock(raw_engine, reader, region, lock.key(), start_ts,
                                                 tracker.committed_ts, tracker.safe_point);
              if (!status.ok()) {
                return status;
              }
            }
          }
          if (!has_more) {
            break;
          }
          status = scan_page();
          if (!status.ok()) {
            return status;
          }
        }
      }
      if (commit_ts > 0 && known_unproven_reclaimed && known_commit_ts != commit_ts) {
        return butil::Status(pb::error::Errno::EILLEGAL_PARAMTETERS,
                             "reclaimed commit lacks exact commit evidence");
      }
      if (commit_ts == 0 && tracker.saw_possible_gc && !tracker.saw_committed && !tracker.saw_primary_rollback) {
        return butil::Status(pb::error::EILLEGAL_PARAMTETERS, "rollback decision may have been reclaimed by GC");
      }
      if (commit_ts == 0) {
        if (tracker.saw_committed) {
          known_commit_ts = tracker.committed_ts;
        }
        known_rolled_back = known_rolled_back || tracker.saw_rolled_back;
        known_primary_rollback = known_primary_rollback || tracker.saw_primary_rollback;
      }
      // Freeze local decisions before the primary or first page is written.
      // On overlap, re-read the original candidates with fresh readers, then
      // validate a newly created lock stream and apply from that fresh snapshot.
      validate_pages = false;
      if (need_exclusive) {
        bool revalidate = false;
        status = decision_guard.TryMakeExclusive(revalidate);
        if (!status.ok()) {
          return status;
        }
        need_exclusive = false;
        if (revalidate) {
          validation_pass = 1;
          validate_pages = true;
        }
      } else if (validation_pass == 1) {
        if (commit_ts == 0 && tracker.saw_committed) {
          return butil::Status(pb::error::EILLEGAL_PARAMTETERS,
                               "concurrent transaction decision, recheck primary status before resolving");
        }
        stream = Stream::New(FLAGS_max_resolve_count);
        status = scan_page();
        if (!status.ok()) {
          return status;
        }
        validation_pass = 2;
        validate_pages = true;
        continue;
      }
      if (!validate_pages && local_primary) {
        bool primary_rolled_back = false;
        status = ResolveLockKeys(raw_engine, raft_engine, ctx, region, start_ts, commit_ts, {primary}, txn_result,
                                 &known_commit_ts, &primary_rolled_back);
        if (!status.ok() || txn_result->has_locked()) {
          return status;
        }
        if (commit_ts == 0 && known_commit_ts == 0 && primary_rolled_back) {
          known_rolled_back = true;
          known_primary_rollback = true;
        }
        if (commit_ts == 0 && known_commit_ts == 0 && !pk_state.rolled_back && !pk_state.has_newer_commit) {
          pb::store::LockInfo pk_lock;
          status = ReadLockForResolution(reader, primary, pk_lock);
          if (!status.ok()) {
            return status;
          }
          if (pk_lock.lock_ts() != start_ts) {
            status = MarkRollBackOnMissingLock(raw_engine, raft_engine, ctx, primary, start_ts);
            if (!status.ok()) {
              return status;
            }
            known_rolled_back = true;
            known_primary_rollback = true;
          }
        }
      }
      auto cursor = std::dynamic_pointer_cast<TxnScanLockStreamState>(stream->StreamState());
      if (cursor == nullptr || cursor->iter == nullptr) {
        return butil::Status(pb::error::EINTERNAL, "missing lock scan iterator");
      }
      cursor->iter->Seek(mvcc::Codec::EncodeKey(region_range.start_key(), Constant::kLockVer));
      status = cursor->iter->Status();
      if (!status.ok()) {
        return status;
      }
      status = scan_page();
      if (!status.ok()) {
        return status;
      }
    }

    while (!locks.empty()) {
      {
        std::unique_ptr<LatchContext> page_latches;
        status = ServiceHelper::AcquireLatchesWithInRegionPrimaries(region, ctx->RegionEpoch(), keys, primary, true,
                                                                    start_ts, page_latches);
        if (!status.ok()) {
          return status;
        }
        DEFER(ServiceHelper::LatchesRelease(*page_latches));
        status = ResolveLockKeys(raw_engine, raft_engine, ctx, region, start_ts, commit_ts, keys, txn_result,
                                 &known_commit_ts, &known_rolled_back, &known_unproven_reclaimed,
                                 /*validate_only=*/false, known_primary_rollback);
        if (!status.ok() || txn_result->has_locked()) {
          return status;
        }
      }
      if (!has_more) {
        break;
      }
      status = scan_page();
      if (!status.ok()) {
        return status;
      }
    }
  }
  return butil::Status::OK();
}

butil::Status TxnEngineHelper::ResolveLock(RawEnginePtr raw_engine, std::shared_ptr<Engine> raft_engine,
                                           std::shared_ptr<Context> ctx, int64_t start_ts, int64_t commit_ts,
                                           const std::vector<std::string> &keys,
                                           const std::map<int64_t, int64_t> &txn_infos) {
  BvarLatencyGuard bvar_guard(&g_txn_resolve_lock_latency);

  DINGO_LOG_IF(INFO, FLAGS_dingo_log_switch_txn_detail)
      << fmt::format("[txn][region({})] ResolveLock, start_ts: {}", ctx->RegionId(), start_ts)
      << ", region_epoch: " << ctx->RegionEpoch().ShortDebugString() << ", commit_ts: " << commit_ts
      << ", keys_size: " << keys.size();

  if (BAIDU_UNLIKELY(keys.size() > FLAGS_max_resolve_count)) {
    return butil::Status(pb::error::Errno::EILLEGAL_PARAMTETERS, "resolve keys.size() > FLAGS_max_resolve_count");
  }
  auto region = Server::GetInstance().GetRegion(ctx->RegionId());
  if (region == nullptr) {
    return butil::Status(pb::error::Errno::EREGION_NOT_FOUND, "region is not found");
  }
  auto *response = dynamic_cast<pb::store::TxnResolveLockResponse *>(ctx->Response());
  if (response == nullptr) {
    return butil::Status(pb::error::Errno::EINTERNAL, "response is nullptr");
  }
  auto *txn_result = response->mutable_txn_result();
  auto valid_timestamps = [](int64_t start, int64_t commit) {
    return start > 0 && start < Constant::kMaxVer && (commit == 0 || commit > start);
  };
  if (!keys.empty()) {
    if (!valid_timestamps(start_ts, commit_ts)) {
      return butil::Status(pb::error::Errno::EILLEGAL_PARAMTETERS, "invalid resolve timestamps");
    }
    TxnDecisionGuard decision_guard(ctx->RegionId(), start_ts, commit_ts);
    if (!decision_guard.Acquired()) {
      return TxnDecisionGuard::Busy();
    }
    return ResolveLockKeys(raw_engine, raft_engine, ctx, region, start_ts, commit_ts, keys, txn_result);
  }
  for (const auto &[start, commit] : txn_infos) {
    if (!valid_timestamps(start, commit)) {
      return butil::Status(pb::error::Errno::EILLEGAL_PARAMTETERS, "invalid resolve timestamps");
    }
  }
  return BatchResolveLock(raw_engine, raft_engine, ctx, region, txn_infos, txn_result);
}

bvar::LatencyRecorder g_txn_hearbeat_latency("dingo_txn_heartbeat");

butil::Status TxnEngineHelper::HeartBeat(RawEnginePtr raw_engine, std::shared_ptr<Engine> raft_engine,
                                         std::shared_ptr<Context> ctx, const std::string &primary_lock,
                                         int64_t start_ts, int64_t advise_lock_ttl) {
  BvarLatencyGuard bvar_guard(&g_txn_hearbeat_latency);

  DINGO_LOG_IF(INFO, FLAGS_dingo_log_switch_txn_detail)
      << fmt::format("[txn][region({})] HeartBeat, primary_lock: {}", ctx->RegionId(),
                     Helper::StringToHex(primary_lock))
      << ", region_epoch: " << ctx->RegionEpoch().ShortDebugString() << ", start_ts: " << start_ts
      << ", advise_lock_ttl: " << advise_lock_ttl;

  auto region = Server::GetInstance().GetRegion(ctx->RegionId());
  if (region == nullptr) {
    DINGO_LOG(ERROR) << fmt::format("[txn][region({})] HeartBeat", region->Id())
                     << ", region is not found, region_id: " << ctx->RegionId();
    return butil::Status(pb::error::Errno::EREGION_NOT_FOUND, "region is not found");
  }

  auto *response = dynamic_cast<pb::store::TxnHeartBeatResponse *>(ctx->Response());
  if (response == nullptr) {
    DINGO_LOG(ERROR) << fmt::format("[txn][region({})] HeartBeat, primary_lock: {}", region->Id(),
                                    Helper::StringToHex(primary_lock))
                     << ", response is nullptr";
    return butil::Status(pb::error::Errno::EINTERNAL, "response is nullptr");
  }
  auto *error = response->mutable_error();
  auto *txn_result = response->mutable_txn_result();

  TxnReader txn_reader(raw_engine);
  auto ret_init = txn_reader.Init();
  if (!ret_init.ok()) {
    DINGO_LOG(ERROR) << fmt::format("[txn][region({})] HeartBeat", region->Id())
                     << ", init txn_reader failed, status: " << ret_init.error_str();
    return butil::Status(pb::error::Errno::EINTERNAL, "init txn_reader failed");
  }

  pb::store::LockInfo lock_info;
  auto ret = txn_reader.GetLockInfo(primary_lock, lock_info);
  if (!ret.ok()) {
    DINGO_LOG(ERROR) << fmt::format("[txn][region({})] HeartBeat, primary_lock: {}", region->Id(),
                                    Helper::StringToHex(primary_lock))
                     << ", get lock info failed, start_ts: " << start_ts << ", status: " << ret.error_str();
    return ret;
  }

  if (lock_info.primary_lock().empty()) {
    DINGO_LOG(WARNING) << fmt::format("[txn][region({})] HeartBeat, primary_lock: {}", region->Id(),
                                      Helper::StringToHex(primary_lock))
                       << ", txn_not_found with lock_info empty, primary_lock: " << Helper::StringToHex(primary_lock)
                       << ", start_ts: " << start_ts;

    auto *txn_not_found = txn_result->mutable_txn_not_found();
    txn_not_found->set_start_ts(start_ts);
    return butil::Status::OK();
  }

  if (lock_info.lock_ts() != start_ts) {
    DINGO_LOG(WARNING) << fmt::format("[txn][region({})] HeartBeat, primary_lock: {}", region->Id(),
                                      Helper::StringToHex(primary_lock))
                       << ", txn_not_found with lock_info.lock_ts not equal to start_ts, primary_lock: "
                       << Helper::StringToHex(primary_lock) << ", start_ts: " << start_ts
                       << ", lock_info: " << lock_info.ShortDebugString();

    auto *txn_not_found = txn_result->mutable_txn_not_found();
    txn_not_found->set_start_ts(start_ts);
    return butil::Status::OK();
  }

  if (lock_info.lock_ttl() >= advise_lock_ttl) {
    DINGO_LOG(WARNING)
        << fmt::format("[txn][region({})] HeartBeat, primary_lock: {}", region->Id(), Helper::StringToHex(primary_lock))
        << ", lock_info.lock_ttl greater than advise_lock_ttl, no need to update lock_ttl, lock_info.lock_ttl: "
        << lock_info.lock_ttl() << ", advise_lock_ttl: " << advise_lock_ttl
        << ", lock_info: " << lock_info.ShortDebugString();
    response->set_lock_ttl(lock_info.lock_ttl());
    return butil::Status::OK();
  }

  // update lock_info
  lock_info.set_lock_ttl(advise_lock_ttl);

  // after all mutations is processed, write into raft engine
  pb::raft::TxnRaftRequest txn_raft_request;
  auto *cf_put_delete = txn_raft_request.mutable_multi_cf_put_and_delete();
  auto *lock_puts = cf_put_delete->add_puts_with_cf();
  lock_puts->set_cf_name(Constant::kTxnLockCF);
  auto *kv_lock = lock_puts->add_kvs();
  kv_lock->set_key(mvcc::Codec::EncodeKey(primary_lock, Constant::kLockVer));
  kv_lock->set_value(lock_info.SerializeAsString());

  if (txn_raft_request.ByteSizeLong() == 0) {
    return butil::Status::OK();
  }

  ret = raft_engine->Write(ctx, WriteDataBuilder::BuildWrite(txn_raft_request));
  if (ret.error_code() == EPERM) {
    DINGO_LOG(ERROR) << fmt::format("[txn][region({})] HeartBeat, primary_lock: {}", region->Id(),
                                    Helper::StringToHex(primary_lock))
                     << ", write failed, start_ts: " << start_ts << ", status: " << ret.error_str();
    return butil::Status(pb::error::Errno::ERAFT_NOTLEADER, ret.error_str());
  }

  // return new lock_ttl
  response->set_lock_ttl(advise_lock_ttl);

  return ret;
}

bvar::LatencyRecorder g_txn_delete_range_latency("dingo_txn_delete_range");

butil::Status TxnEngineHelper::DeleteRange(RawEnginePtr /*raw_engine*/, std::shared_ptr<Engine> raft_engine,
                                           std::shared_ptr<Context> ctx, const std::string &start_key,
                                           const std::string &end_key) {
  BvarLatencyGuard bvar_guard(&g_txn_delete_range_latency);

  DINGO_LOG_IF(INFO, FLAGS_dingo_log_switch_txn_detail)
      << fmt::format("[txn][region({})] DeleteRange, start_key: {}", ctx->RegionId(), Helper::StringToHex(start_key))
      << ", region_epoch: " << ctx->RegionEpoch().ShortDebugString() << ", end_key: " << end_key;

  auto region = Server::GetInstance().GetRegion(ctx->RegionId());
  if (region == nullptr) {
    DINGO_LOG(ERROR) << fmt::format("[txn][region({})] DeleteRange", region->Id())
                     << ", region is not found, region_id: " << ctx->RegionId();
    return butil::Status(pb::error::Errno::EREGION_NOT_FOUND, "region is not found");
  }

  auto *response = dynamic_cast<pb::store::TxnDeleteRangeResponse *>(ctx->Response());
  if (response == nullptr) {
    DINGO_LOG(ERROR) << fmt::format("[txn][region({})] DeleteRange, start_key: {}", region->Id(),
                                    Helper::StringToHex(start_key))
                     << ", response is nullptr";
    return butil::Status(pb::error::Errno::EINTERNAL, "response is nullptr");
  }
  auto *error = response->mutable_error();

  pb::raft::TxnRaftRequest txn_raft_request;
  auto *delete_range_request = txn_raft_request.mutable_mvcc_delete_range();
  delete_range_request->set_start_key(start_key);
  delete_range_request->set_end_key(end_key);

  if (txn_raft_request.ByteSizeLong() == 0) {
    return butil::Status::OK();
  }

  auto ret = raft_engine->Write(ctx, WriteDataBuilder::BuildWrite(txn_raft_request));
  if (ret.error_code() == EPERM) {
    DINGO_LOG(ERROR) << fmt::format("[txn][region({})] DeleteRange, start_key: {}", region->Id(),
                                    Helper::StringToHex(start_key))
                     << ", write failed, status: " << ret.error_str();
    return butil::Status(pb::error::Errno::ERAFT_NOTLEADER, ret.error_str());
  }

  return ret;
}

butil::Status TxnEngineHelper::Gc(RawEnginePtr raw_engine, std::shared_ptr<Engine> raft_engine,
                                  std::shared_ptr<Context> ctx, int64_t safe_point_ts) {
  DINGO_LOG_IF(INFO, FLAGS_dingo_log_switch_txn_gc_detail)
      << fmt::format("[txn_gc][region({})] Gc, safe_point_ts: {}", ctx->RegionId(), safe_point_ts)
      << ", region_epoch: " << ctx->RegionEpoch().ShortDebugString();

  store::RegionPtr region = Server::GetInstance().GetRegion(ctx->RegionId());
  if (region == nullptr) {
    DINGO_LOG(ERROR) << fmt::format("[txn_gc][region({})] Gc", region->Id())
                     << ", region is not found, region_id: " << ctx->RegionId();
    return butil::Status(pb::error::Errno::EREGION_NOT_FOUND, "region is not found");
  }

  auto *response = dynamic_cast<pb::store::TxnGcResponse *>(ctx->Response());
  if (response == nullptr) {
    DINGO_LOG(ERROR) << fmt::format("[txn_gc][region({})] Gc, safe_point_ts: {}", region->Id(), safe_point_ts)
                     << ", response is nullptr";
    return butil::Status(pb::error::Errno::EINTERNAL, "response is nullptr");
  }

  [[maybe_unused]] auto *error = response->mutable_error();

  std::shared_ptr<StoreMetaManager> store_meta_manager = Server::GetInstance().GetStoreMetaManager();
  std::shared_ptr<GCSafePointManager> gc_safe_point_manager = store_meta_manager->GetGCSafePointManager();

  auto range = region->Range(false);

  auto definition = region->Definition();
  int64_t tenant_id = definition.tenant_id();

  auto gc_safe_point = gc_safe_point_manager->FindSafePoint(tenant_id);

  return DoGc(raw_engine, raft_engine, ctx, safe_point_ts, gc_safe_point, range.start_key(), range.end_key());
}

butil::Status TxnEngineHelper::DoGc(RawEnginePtr raw_engine, std::shared_ptr<Engine> raft_engine,
                                    std::shared_ptr<Context> ctx, int64_t safe_point_ts,
                                    std::shared_ptr<GCSafePoint> gc_safe_point, const std::string &region_start_key,
                                    const std::string &region_end_key) {
  store::RegionPtr region = Server::GetInstance().GetRegion(ctx->RegionId());
  if (region == nullptr) {
    std::string s = fmt::format("[txn_gc][tenant({})][region({})]  region not found.", gc_safe_point->GetTenantId(),
                                ctx->RegionId());
    DINGO_LOG(ERROR) << s;
    return butil::Status(pb::error::Errno::EREGION_NOT_FOUND, s);
  }

  pb::common::RegionType type = region->Type();

  bool is_txn = region->IsTxn();

  if (type == pb::common::RegionType::STORE_REGION && is_txn) {
    return DoGcForStoreTxn(raw_engine, raft_engine, ctx, type, safe_point_ts, gc_safe_point, region_start_key,
                           region_end_key);
  } else if (type == pb::common::RegionType::STORE_REGION && !is_txn) {
    return DoGcForStoreNonTxn(raw_engine, raft_engine, ctx, type, safe_point_ts, gc_safe_point, region_start_key,
                              region_end_key);
  } else if (type == pb::common::RegionType::INDEX_REGION && is_txn) {
    return DoGcForIndexTxn(raw_engine, raft_engine, ctx, type, safe_point_ts, gc_safe_point, region_start_key,
                           region_end_key);
  } else if (type == pb::common::RegionType::INDEX_REGION && !is_txn) {
    return DoGcForIndexNonTxn(raw_engine, raft_engine, ctx, type, safe_point_ts, gc_safe_point, region_start_key,
                              region_end_key);
  } else if (type == pb::common::RegionType::DOCUMENT_REGION && is_txn) {
    return DoGcForDocumentTxn(raw_engine, raft_engine, ctx, type, safe_point_ts, gc_safe_point, region_start_key,
                              region_end_key);
  } else if (type == pb::common::RegionType::DOCUMENT_REGION && !is_txn) {
    return DoGcForDocumentNonTxn(raw_engine, raft_engine, ctx, type, safe_point_ts, gc_safe_point, region_start_key,
                                 region_end_key);
  }

  std::string s = fmt::format(
      "[txn_gc][tenant({})][region({})][type({})] Gc invalid region type and txn,  safe_point_ts: {} txn : {}",
      gc_safe_point->GetTenantId(), region->Id(), pb::common::RegionType_Name(type), safe_point_ts,
      (is_txn ? "true" : "false"));
  DINGO_LOG(ERROR) << s;
  return butil::Status(pb::error::Errno::ENOT_SUPPORT, s);
}

butil::Status TxnEngineHelper::DoGcCoreTxn(RawEnginePtr raw_engine, std::shared_ptr<Engine> raft_engine,
                                           std::shared_ptr<Context> ctx, pb::common::RegionType type,
                                           int64_t safe_point_ts, std::shared_ptr<GCSafePoint> gc_safe_point,
                                           const std::string &region_start_key, const std::string &region_end_key) {
  int64_t start_time_ms = Helper::TimestampMs();
  int64_t end_time_ms = 0;
  int64_t total_delete_count = 0;
  int64_t total_iter_count = 0;
  int64_t region_id = ctx->RegionId();

  DINGO_LOG_IF(INFO, FLAGS_dingo_log_switch_txn_gc_detail) << fmt::format(
      "[txn_gc][statics][tenant({})][region({})][type({})][txn] start region start_key: {} end_key: {} "
      "safe_point_ts : {}",
      gc_safe_point->GetTenantId(), region_id, pb::common::RegionType_Name(type), Helper::StringToHex(region_start_key),
      Helper::StringToHex(region_end_key), safe_point_ts);

  std::vector<std::string> kv_deletes_lock;
  std::vector<std::string> kv_deletes_data;
  std::vector<std::string> kv_deletes_write;

  std::string lock_start_key;
  std::string lock_end_key;

  std::string last_lock_start_key;
  std::string last_lock_end_key;

  RawEngine::ReaderPtr reader = raw_engine->Reader();
  std::shared_ptr<Snapshot> snapshot = raw_engine->GetSnapshot();

  IteratorOptions write_iter_options;
  write_iter_options.lower_bound = mvcc::Codec::EncodeKey(region_start_key, Constant::kMaxVer);
  write_iter_options.upper_bound = mvcc::Codec::EncodeKey(region_end_key, Constant::kMaxVer);

  auto write_iter = reader->NewIterator(Constant::kTxnWriteCF, snapshot, write_iter_options);
  if (nullptr == write_iter) {
    std::string s = fmt::format(
        "[txn_gc][write][tenant({})][region({})][type({})][txn] NewIterator failed.  start_key: {} end_key: {} ",
        gc_safe_point->GetTenantId(), region_id, pb::common::RegionType_Name(type),
        Helper::StringToHex(region_start_key), Helper::StringToHex(region_end_key));
    DINGO_LOG(ERROR) << s;
    return butil::Status(pb::error::Errno::EINTERNAL, s);
  }

  write_iter->Seek(write_iter_options.lower_bound);

  // this var is too long. this is important var. do not cut down it.
  bool is_exist_put_or_delete_key_if_write_ts_gt_safe_point_ts = false;
  // this var is too long. this is important var. do not cut down it.
  bool is_first_put_key_if_write_ts_le_safe_point_ts = true;

  std::string write_key;
  std::string last_write_key;

  while (write_iter->Valid()) {
    total_iter_count++;
    std::string_view write_iter_key = write_iter->Key();
    std::string_view write_iter_value = write_iter->Value();

    int64_t write_ts = 0;

    auto ret = mvcc::Codec::DecodeKey(write_iter_key, write_key, write_ts);
    if (!ret) {
      std::string s = fmt::format(
          "[txn_gc][write][tenant({})][region({})][type({})][txn] decode txn key failed, write_iter->key : {} ",
          gc_safe_point->GetTenantId(), region_id, pb::common::RegionType_Name(type),
          Helper::StringToHex(write_iter_key));
      DINGO_LOG(FATAL) << s;
    }

    pb::store::WriteInfo write_info;
    bool parse_success = write_info.ParseFromArray(write_iter_value.data(), write_iter_value.size());
    if (!parse_success) {
      std::string s = fmt::format(
          "[txn_gc][write][tenant({})][region({})][type({})][txn] ParseFromArray failed, write_iter->key : {}  "
          "write_key : {}  write_ts : {}, write_iter->value : {} ",
          gc_safe_point->GetTenantId(), region_id, pb::common::RegionType_Name(type),
          Helper::StringToHex(write_iter_key), Helper::StringToHex(write_key), write_ts,
          Helper::StringToHex(write_iter_value));
      DINGO_LOG(FATAL) << s;
    }

    // reset for first put
    if (last_write_key != write_key) {
      is_exist_put_or_delete_key_if_write_ts_gt_safe_point_ts = false;
      last_write_key = write_key;
      is_first_put_key_if_write_ts_le_safe_point_ts = true;
    }

    // update lock_start_key
    if (lock_start_key != write_key) {
      if (lock_start_key == last_lock_start_key || lock_start_key.empty()) {
        lock_start_key = write_key;
      }
    }

    pb::store::Op op = write_info.op();

    // write_ts > safe_point_ts key value
    if (write_ts > safe_point_ts) {
      if (!is_exist_put_or_delete_key_if_write_ts_gt_safe_point_ts) {
        if (pb::store::Op::Put == op || pb::store::Op::Delete == op) {
          is_exist_put_or_delete_key_if_write_ts_gt_safe_point_ts = true;
        }
      }
      write_iter->Next();
      continue;
    }

    // handle write_ts <= safe_point_ts key value
    switch (op) {
      case pb::store::Put: {
        // caution!!!
        // if write_ts > safe_point_ts. not exist delete or put key.
        // if write_ts <= safe_point_ts. first is put key. this first put key can not be delete !!!
        if (!is_exist_put_or_delete_key_if_write_ts_gt_safe_point_ts) {
          if (is_first_put_key_if_write_ts_le_safe_point_ts) {
            // others put key can be delete. clear this flag.
            is_first_put_key_if_write_ts_le_safe_point_ts = false;
            write_iter->Next();
            continue;
          }
        }
        kv_deletes_write.emplace_back(write_iter_key);
        if (write_info.short_value().empty()) {
          // try get key from data column family. if not exist , do not delete.
          std::string data_key = mvcc::Codec::EncodeKey(write_key, write_info.start_ts());
          std::string data_value;
          auto status = reader->KvGet(Constant::kTxnDataCF, snapshot, data_key, data_value);
          if (status.ok()) {
            kv_deletes_data.emplace_back(data_key);
          } else {
            if (pb::error::Errno::EKEY_NOT_FOUND == status.error_code()) {
              std::string s = fmt::format(
                  "[txn_gc][data][tenant({})][region({})][type({})][txn] key not found.  maybe key already deleted "
                  "or txn error. ignore. key: {} raw_key : {}  start_ts : {} status : {} write_info: {}",
                  gc_safe_point->GetTenantId(), region_id, pb::common::RegionType_Name(type),
                  Helper::StringToHex(data_key), Helper::StringToHex(write_key), write_info.start_ts(),
                  status.error_cstr(), write_info.ShortDebugString());
              DINGO_LOG_IF(INFO, FLAGS_dingo_log_switch_txn_gc_detail) << s;
            } else {  // other error
              std::string s = fmt::format(
                  "[txn_gc][data][tenant({})][region({})][type({})][txn] get key failed. key: {} raw_key : {}  "
                  "start_ts : {} status : {} write_info: {}",
                  gc_safe_point->GetTenantId(), region_id, pb::common::RegionType_Name(type),
                  Helper::StringToHex(data_key), Helper::StringToHex(write_key), write_info.start_ts(),
                  status.error_cstr(), write_info.ShortDebugString());
              DINGO_LOG(ERROR) << s;
            }
          }
        }
        break;
      }
      case pb::store::Delete: {
        // caution!!!
        // if write_ts > safe_point_ts. not exist delete or put key.
        // if write_ts <= safe_point_ts. first is delete key. this first put key actually can be delete.
        if (!is_exist_put_or_delete_key_if_write_ts_gt_safe_point_ts) {
          if (is_first_put_key_if_write_ts_le_safe_point_ts) {
            is_first_put_key_if_write_ts_le_safe_point_ts = false;
          }
        }
        kv_deletes_write.emplace_back(write_iter_key);
        break;
      }

      case pb::store::Rollback: {
        kv_deletes_write.emplace_back(write_iter_key);
        break;
      }
      case pb::store::Lock:
        [[fallthrough]];
      case pb::store::PutIfAbsent:
        [[fallthrough]];
      case pb::store::None:
        [[fallthrough]];
      case pb::store::Op_INT_MIN_SENTINEL_DO_NOT_USE_:
        [[fallthrough]];
      case pb::store::Op_INT_MAX_SENTINEL_DO_NOT_USE_:
        [[fallthrough]];
      default: {
        std::string s = fmt::format(
            "[txn_gc][write][tenant({})][region({})][type({})][txn] invalid pb::store::Op type : {} type string : "
            "{} , write_iter->key : {}  write_key : {}  write_ts : {} write_iter->value : {} ignore. ",
            gc_safe_point->GetTenantId(), region_id, pb::common::RegionType_Name(type), static_cast<int>(op),
            pb::store::Op_Name(op), Helper::StringToHex(write_iter_key), Helper::StringToHex(write_key), write_ts,
            write_info.ShortDebugString());
        DINGO_LOG(ERROR) << s;
        break;
      }
    }

    if ((kv_deletes_lock.size() + kv_deletes_write.size() + kv_deletes_data.size()) >= FLAGS_gc_delete_batch_count) {
      auto [internal_gc_stop, internal_safe_point_ts] = gc_safe_point->GetGcFlagAndSafePointTs();
      if (internal_gc_stop) {
        DINGO_LOG_IF(INFO, FLAGS_dingo_log_switch_txn_gc_detail) << fmt::format(
            "[txn_gc][tenant({})][region({})][type({})][txn] gc_stop set stop.  start_key : {} end_key : {}. return",
            gc_safe_point->GetTenantId(), ctx->RegionId(), pb::common::RegionType_Name(type),
            Helper::StringToHex(region_start_key), Helper::StringToHex(region_end_key));
        goto _interrupt1;
      }

      if (safe_point_ts < internal_safe_point_ts) {
        DINGO_LOG_IF(INFO, FLAGS_dingo_log_switch_txn_gc_detail) << fmt::format(
            "[txn_gc][tenant({})][region({})][type({})][txn] current safe_point_ts : {}. newest safe_point_ts : {}. "
            "Don't worry, we'll deal with it next time. ignore.  start_key : {} end_key : {}",
            gc_safe_point->GetTenantId(), ctx->RegionId(), pb::common::RegionType_Name(type), safe_point_ts,
            internal_safe_point_ts, Helper::StringToHex(region_start_key), Helper::StringToHex(region_end_key));
      }

      total_delete_count += (kv_deletes_lock.size() + kv_deletes_write.size() + kv_deletes_data.size());
      DoFinalWorkForTxnGc(raft_engine, ctx, reader, snapshot, write_key, gc_safe_point->GetTenantId(), type,
                          safe_point_ts, kv_deletes_lock, kv_deletes_data, kv_deletes_write, lock_start_key,
                          lock_end_key, last_lock_start_key, last_lock_end_key);
    }
    write_iter->Next();
  }

_interrupt1:

  auto [internal_gc_stop, internal_safe_point_ts] = gc_safe_point->GetGcFlagAndSafePointTs();
  if (internal_gc_stop) {
    DINGO_LOG_IF(INFO, FLAGS_dingo_log_switch_txn_gc_detail)
        << fmt::format("[txn_gc][tenant({})][region({})][type({})][txn] set internal_gc_stop stop, return",
                       gc_safe_point->GetTenantId(), ctx->RegionId(), pb::common::RegionType_Name(type));
    goto _interrupt2;
  }

  if (safe_point_ts < internal_safe_point_ts) {
    DINGO_LOG_IF(INFO, FLAGS_dingo_log_switch_txn_gc_detail) << fmt::format(
        "[txn_gc][tenant({})][region({})][type({})][txn] current safe_point_ts : {}. newest safe_point_ts : {}. "
        "Don't worry, we'll deal with it next time. ignore.",
        gc_safe_point->GetTenantId(), ctx->RegionId(), pb::common::RegionType_Name(type), safe_point_ts,
        internal_safe_point_ts);
  }

  total_delete_count += (kv_deletes_lock.size() + kv_deletes_write.size() + kv_deletes_data.size());
  DoFinalWorkForTxnGc(raft_engine, ctx, reader, snapshot, write_key, gc_safe_point->GetTenantId(), type, safe_point_ts,
                      kv_deletes_lock, kv_deletes_data, kv_deletes_write, lock_start_key, lock_end_key,
                      last_lock_start_key, last_lock_end_key);

_interrupt2:
  end_time_ms = Helper::TimestampMs();

  DINGO_LOG_IF(INFO, FLAGS_dingo_log_switch_txn_gc_detail) << fmt::format(
      "[txn_gc][statics][tenant({})][region({})][type({})][txn] end region start_key: {} end_key: {} safe_point_ts "
      ": {} time consuming : {} ms total_delete_count : {} total_iter_count : {} ",
      gc_safe_point->GetTenantId(), region_id, pb::common::RegionType_Name(type), Helper::StringToHex(region_start_key),
      Helper::StringToHex(region_end_key), safe_point_ts, (end_time_ms - start_time_ms), total_delete_count,
      total_iter_count);

  return butil::Status();
}

butil::Status TxnEngineHelper::DoGcCoreNonTxn(RawEnginePtr raw_engine, std::shared_ptr<Engine> raft_engine,
                                              std::shared_ptr<Context> ctx, pb::common::RegionType type,
                                              int64_t safe_point_ts, std::shared_ptr<GCSafePoint> gc_safe_point,
                                              const std::string &region_start_key, const std::string &region_end_key) {
  store::RegionPtr region = Server::GetInstance().GetRegion(ctx->RegionId());
  if (region == nullptr) {
    std::string s = fmt::format("[txn_gc][tenant({})][region({})][nontxn]  region not found.",
                                gc_safe_point->GetTenantId(), ctx->RegionId());
    DINGO_LOG(ERROR) << s;
    return butil::Status(pb::error::Errno::EREGION_NOT_FOUND, s);
  }

  int64_t start_time_ms = Helper::TimestampMs();
  int64_t end_time_ms = 0;
  int64_t total_delete_count = 0;
  int64_t total_iter_count = 0;
  int64_t region_id = ctx->RegionId();

  DINGO_LOG_IF(INFO, FLAGS_dingo_log_switch_txn_gc_detail) << fmt::format(
      "[txn_gc][statics][tenant({})][region({})][type({})][nontxn] start region start_key: {} end_key: {} "
      "safe_point_ts : {}",
      gc_safe_point->GetTenantId(), region_id, pb::common::RegionType_Name(type), Helper::StringToHex(region_start_key),
      Helper::StringToHex(region_end_key), safe_point_ts);

  std::vector<std::string> kv_deletes_default;
  std::vector<std::string> kv_deletes_scalar;
  std::vector<std::string> kv_deletes_table;
  std::vector<std::string> kv_deletes_scalar_speedup;
#if WITH_VECTOR_INDEX_USE_DOCUMENT_SPEEDUP
  std::vector<std::string> kv_deletes_use_document;
  bool enable_scalar_speed_up_with_document_wrap = false;
  if (type == pb::common::RegionType::INDEX_REGION) {
    const pb::common::RegionDefinition &definition = region->Definition();
    bool enable_scalar_speed_up_with_document =
        definition.index_parameter().vector_index_parameter().enable_scalar_speed_up_with_document();
    if (enable_scalar_speed_up_with_document && region->DocumentIndexWrapper()) {
      enable_scalar_speed_up_with_document_wrap = true;
    }
  }
#endif

  RawEngine::ReaderPtr reader = raw_engine->Reader();
  std::shared_ptr<Snapshot> snapshot = raw_engine->GetSnapshot();

  IteratorOptions default_iter_options;
  default_iter_options.lower_bound = mvcc::Codec::EncodeKey(region_start_key, Constant::kMaxVer);
  default_iter_options.upper_bound = mvcc::Codec::EncodeKey(region_end_key, Constant::kMaxVer);

  const std::string &cf_name =
      (type == pb::common::RegionType::INDEX_REGION ? Constant::kVectorDataCF : Constant::kStoreDataCF);

  auto default_iter = reader->NewIterator(cf_name, snapshot, default_iter_options);
  if (nullptr == default_iter) {
    std::string s = fmt::format(
        "[txn_gc][write][tenant({})][region({})][type({})][nontxn] NewIterator failed.  start_key: {} end_key: {} ",
        gc_safe_point->GetTenantId(), region_id, pb::common::RegionType_Name(type),
        Helper::StringToHex(region_start_key), Helper::StringToHex(region_end_key));
    DINGO_LOG(ERROR) << s;
    return butil::Status(pb::error::Errno::EINTERNAL, s);
  }

  default_iter->Seek(default_iter_options.lower_bound);

  // this var is too long. this is important var. do not cut down it.
  bool is_exist_default_key_if_ts_gt_safe_point_ts = false;
  // this var is too long. this is important var. do not cut down it.
  bool is_first_put_key_if_ts_le_safe_point_ts = true;

  std::string default_key;
  std::string last_default_key;

  char prefix = '\0';
  int64_t region_part_id = 0;
  if (type == pb::common::RegionType::INDEX_REGION) {
    prefix = region->GetKeyPrefix();
    region_part_id = region->PartitionId();
  }

#if WITH_VECTOR_INDEX_USE_DOCUMENT_SPEEDUP
  auto lambda_emplace_back_function =
      [&region, &prefix, &region_part_id, &kv_deletes_default, &kv_deletes_scalar, &kv_deletes_table,
       &kv_deletes_scalar_speedup, &kv_deletes_use_document, enable_scalar_speed_up_with_document_wrap](
#else
  auto lambda_emplace_back_function =
      [&region, &prefix, &region_part_id, &kv_deletes_default, &kv_deletes_scalar, &kv_deletes_table,
       &kv_deletes_scalar_speedup](
#endif
          pb::common::RegionType type, std::string_view default_iter_key, int64_t vector_id, int64_t default_ts) {
        kv_deletes_default.emplace_back(std::string(default_iter_key));
        if (type == pb::common::RegionType::INDEX_REGION) {
          kv_deletes_scalar.emplace_back(std::string(default_iter_key));
          kv_deletes_table.emplace_back(std::string(default_iter_key));
          pb::common::ScalarSchema scalar_schema = region->ScalarSchema();
          for (const auto &fields : scalar_schema.fields()) {
            if (fields.enable_speed_up()) {
              std::string encode_key_with_ts =
                  VectorCodec::EncodeVectorKey(prefix, region_part_id, vector_id, fields.key(), default_ts);
              kv_deletes_scalar_speedup.emplace_back(std::move(encode_key_with_ts));
            }
          }
#if WITH_VECTOR_INDEX_USE_DOCUMENT_SPEEDUP
          if (enable_scalar_speed_up_with_document_wrap) {
            kv_deletes_use_document.emplace_back(default_iter_key);
          }
#endif
        }
      };

  while (default_iter->Valid()) {
    total_iter_count++;
    std::string_view default_iter_key = default_iter->Key();
    std::string_view default_iter_value = default_iter->Value();
    int64_t default_ts = 0;

    auto ret = mvcc::Codec::DecodeKey(default_iter_key, default_key, default_ts);
    if (!ret) {
      std::string s =
          fmt::format("[txn_gc][decode][tenant({})][region({})][type({})][nontxn] decode key failed, key : {} ",
                      gc_safe_point->GetTenantId(), region_id, pb::common::RegionType_Name(type),
                      Helper::StringToHex(default_iter_key));
      DINGO_LOG(FATAL) << s;
    }

    int64_t vector_id = 0;
    int64_t partition_id = 0;

    if (type == pb::common::RegionType::INDEX_REGION) {
      VectorCodec::DecodeFromEncodeKeyWithTs(std::string(default_iter_key), partition_id, vector_id);
      if (region_part_id != partition_id) {
        std::string s = fmt::format(
            "[txn_gc][decode][tenant({})][region({})][type({})][nontxn] decode  region_part_id({}) != "
            "partition_id({}), "
            "key : {} ",
            gc_safe_point->GetTenantId(), region_id, pb::common::RegionType_Name(type), region_part_id, partition_id,
            Helper::StringToHex(default_iter_key));
        DINGO_LOG(FATAL) << s;
      }
    }

    if (last_default_key != default_key) {
      last_default_key = default_key;
      is_exist_default_key_if_ts_gt_safe_point_ts = false;
      is_first_put_key_if_ts_le_safe_point_ts = true;

      if (default_ts > safe_point_ts) {
        is_exist_default_key_if_ts_gt_safe_point_ts = true;
        is_first_put_key_if_ts_le_safe_point_ts = false;
      }
    }

    if (default_ts > safe_point_ts) {
      default_iter->Next();
      continue;
    }

    mvcc::ValueFlag value_flag = mvcc::Codec::GetValueFlag(default_iter_value);
    switch (value_flag) {
      case mvcc::ValueFlag::kPut: {
        if (!is_exist_default_key_if_ts_gt_safe_point_ts) {
          if (is_first_put_key_if_ts_le_safe_point_ts) {
            is_first_put_key_if_ts_le_safe_point_ts = false;
            is_exist_default_key_if_ts_gt_safe_point_ts = true;
            default_iter->Next();
            continue;
          }
        }

        lambda_emplace_back_function(type, default_iter_key, vector_id, default_ts);
        break;
      }
      case mvcc::ValueFlag::kPutTTL: {
        // note: The first occurrence of the expired key has been deleted.
        if (!is_exist_default_key_if_ts_gt_safe_point_ts) {
          if (is_first_put_key_if_ts_le_safe_point_ts) {
            is_first_put_key_if_ts_le_safe_point_ts = false;
            is_exist_default_key_if_ts_gt_safe_point_ts = true;
            int64_t ttl = mvcc::Codec::GetValueTTL(default_iter_value);
            if (start_time_ms <= ttl) {
              // ttl not expired
              default_iter->Next();
              continue;
            }
          }
        }
        lambda_emplace_back_function(type, default_iter_key, vector_id, default_ts);
        break;
      }

      case mvcc::ValueFlag::kDelete: {
        if (!is_exist_default_key_if_ts_gt_safe_point_ts) {
          if (is_first_put_key_if_ts_le_safe_point_ts) {
            is_first_put_key_if_ts_le_safe_point_ts = false;
            is_exist_default_key_if_ts_gt_safe_point_ts = true;
          }
        }
        lambda_emplace_back_function(type, default_iter_key, vector_id, default_ts);
        break;
      }

      default: {
        std::string s =
            fmt::format("[txn_gc][tenant({})][region({})][type({})][nontxn] invalid mvcc value flag : {}, value : {} ",
                        gc_safe_point->GetTenantId(), region_id, pb::common::RegionType_Name(type),
                        static_cast<int>(value_flag), Helper::StringToHex(default_iter_value));
        DINGO_LOG(FATAL) << s;
      }
    }

#if WITH_VECTOR_INDEX_USE_DOCUMENT_SPEEDUP
    if ((kv_deletes_default.size() + kv_deletes_scalar.size() + kv_deletes_table.size() +
         kv_deletes_scalar_speedup.size() + kv_deletes_use_document.size()) >= FLAGS_gc_delete_batch_count) {
#else
    if ((kv_deletes_default.size() + kv_deletes_scalar.size() + kv_deletes_table.size() +
         kv_deletes_scalar_speedup.size()) >= FLAGS_gc_delete_batch_count) {
#endif
      auto [internal_gc_stop, internal_safe_point_ts] = gc_safe_point->GetGcFlagAndSafePointTs();
      if (internal_gc_stop) {
        DINGO_LOG_IF(INFO, FLAGS_dingo_log_switch_txn_gc_detail) << fmt::format(
            "[txn_gc][tenant({})][region({})][type({})][nontxn] gc_stop set stop.  start_key : {} end_key : {}. "
            "return",
            gc_safe_point->GetTenantId(), ctx->RegionId(), pb::common::RegionType_Name(type),
            Helper::StringToHex(region_start_key), Helper::StringToHex(region_end_key));
        goto _interrupt1;
      }

      if (safe_point_ts < internal_safe_point_ts) {
        DINGO_LOG_IF(INFO, FLAGS_dingo_log_switch_txn_gc_detail) << fmt::format(
            "[txn_gc][tenant({})][region({})][type({})][nontxn] current safe_point_ts : {}. newest safe_point_ts "
            ": "
            "{}. "
            "Don't worry, we'll deal with it next time. ignore.  start_key : {} end_key : {}",
            gc_safe_point->GetTenantId(), ctx->RegionId(), pb::common::RegionType_Name(type), safe_point_ts,
            internal_safe_point_ts, Helper::StringToHex(region_start_key), Helper::StringToHex(region_end_key));
      }

#if WITH_VECTOR_INDEX_USE_DOCUMENT_SPEEDUP
      total_delete_count += kv_deletes_default.size() + kv_deletes_scalar.size() + kv_deletes_table.size() +
                            kv_deletes_scalar_speedup.size() + kv_deletes_use_document.size();
      DoFinalWorkForNonTxnGc(raft_engine, ctx, gc_safe_point->GetTenantId(), type, kv_deletes_default,
                             kv_deletes_scalar, kv_deletes_table, kv_deletes_scalar_speedup, kv_deletes_use_document);
#else
      total_delete_count += kv_deletes_default.size() + kv_deletes_scalar.size() + kv_deletes_table.size() +
                            kv_deletes_scalar_speedup.size();
      DoFinalWorkForNonTxnGc(raft_engine, ctx, gc_safe_point->GetTenantId(), type, kv_deletes_default,
                             kv_deletes_scalar, kv_deletes_table, kv_deletes_scalar_speedup);
#endif
    }

    default_iter->Next();
  }

_interrupt1:

  auto [internal_gc_stop, internal_safe_point_ts] = gc_safe_point->GetGcFlagAndSafePointTs();
  if (internal_gc_stop) {
    DINGO_LOG_IF(INFO, FLAGS_dingo_log_switch_txn_gc_detail)
        << fmt::format("[txn_gc][tenant({})][region({})][type({})][nontxn] set internal_gc_stop stop, return",
                       gc_safe_point->GetTenantId(), ctx->RegionId(), pb::common::RegionType_Name(type));

    goto _interrupt2;
  }

  if (safe_point_ts < internal_safe_point_ts) {
    DINGO_LOG_IF(INFO, FLAGS_dingo_log_switch_txn_gc_detail) << fmt::format(
        "[txn_gc][tenant({})][region({})][type({})][nontxn] current safe_point_ts : {}. newest safe_point_ts : "
        "{}. "
        "Don't worry, we'll deal with it next time. ignore.",
        gc_safe_point->GetTenantId(), ctx->RegionId(), pb::common::RegionType_Name(type), safe_point_ts,
        internal_safe_point_ts);
  }

#if WITH_VECTOR_INDEX_USE_DOCUMENT_SPEEDUP
  total_delete_count += kv_deletes_default.size() + kv_deletes_scalar.size() + kv_deletes_table.size() +
                        kv_deletes_scalar_speedup.size() + kv_deletes_use_document.size();
  DoFinalWorkForNonTxnGc(raft_engine, ctx, gc_safe_point->GetTenantId(), type, kv_deletes_default, kv_deletes_scalar,
                         kv_deletes_table, kv_deletes_scalar_speedup, kv_deletes_use_document);
#else
  total_delete_count +=
      kv_deletes_default.size() + kv_deletes_scalar.size() + kv_deletes_table.size() + kv_deletes_scalar_speedup.size();
  DoFinalWorkForNonTxnGc(raft_engine, ctx, gc_safe_point->GetTenantId(), type, kv_deletes_default, kv_deletes_scalar,
                         kv_deletes_table, kv_deletes_scalar_speedup);

#endif

_interrupt2:
  end_time_ms = Helper::TimestampMs();

  DINGO_LOG_IF(INFO, FLAGS_dingo_log_switch_txn_gc_detail) << fmt::format(
      "[txn_gc][statics][tenant({})][region({})][type({})][nontxn] end region start_key: {} end_key: {} "
      "safe_point_ts "
      ": {} time  consuming : {} ms total_delete_count : {} total_iter_count : {}",
      gc_safe_point->GetTenantId(), region_id, pb::common::RegionType_Name(type), Helper::StringToHex(region_start_key),
      Helper::StringToHex(region_end_key), safe_point_ts, (end_time_ms - start_time_ms), total_delete_count,
      total_iter_count);

  return butil::Status();
}

butil::Status TxnEngineHelper::DoGcForStoreTxn(RawEnginePtr raw_engine, std::shared_ptr<Engine> raft_engine,
                                               std::shared_ptr<Context> ctx, pb::common::RegionType type,
                                               int64_t safe_point_ts, std::shared_ptr<GCSafePoint> gc_safe_point,
                                               const std::string &region_start_key, const std::string &region_end_key) {
  return DoGcCoreTxn(raw_engine, raft_engine, ctx, type, safe_point_ts, gc_safe_point, region_start_key,
                     region_end_key);
}

butil::Status TxnEngineHelper::DoGcForStoreNonTxn(RawEnginePtr raw_engine, std::shared_ptr<Engine> raft_engine,
                                                  std::shared_ptr<Context> ctx, pb::common::RegionType type,
                                                  int64_t safe_point_ts, std::shared_ptr<GCSafePoint> gc_safe_point,
                                                  const std::string &region_start_key,
                                                  const std::string &region_end_key) {
  return DoGcCoreNonTxn(raw_engine, raft_engine, ctx, type, safe_point_ts, gc_safe_point, region_start_key,
                        region_end_key);
}

butil::Status TxnEngineHelper::DoGcForIndexTxn(RawEnginePtr raw_engine, std::shared_ptr<Engine> raft_engine,
                                               std::shared_ptr<Context> ctx, pb::common::RegionType type,
                                               int64_t safe_point_ts, std::shared_ptr<GCSafePoint> gc_safe_point,
                                               const std::string &region_start_key, const std::string &region_end_key) {
  return DoGcCoreTxn(raw_engine, raft_engine, ctx, type, safe_point_ts, gc_safe_point, region_start_key,
                     region_end_key);
}
butil::Status TxnEngineHelper::DoGcForIndexNonTxn(RawEnginePtr raw_engine, std::shared_ptr<Engine> raft_engine,
                                                  std::shared_ptr<Context> ctx, pb::common::RegionType type,
                                                  int64_t safe_point_ts, std::shared_ptr<GCSafePoint> gc_safe_point,
                                                  const std::string &region_start_key,
                                                  const std::string &region_end_key) {
  return DoGcCoreNonTxn(raw_engine, raft_engine, ctx, type, safe_point_ts, gc_safe_point, region_start_key,
                        region_end_key);
}

butil::Status TxnEngineHelper::DoGcForDocumentTxn(RawEnginePtr raw_engine, std::shared_ptr<Engine> raft_engine,
                                                  std::shared_ptr<Context> ctx, pb::common::RegionType type,
                                                  int64_t safe_point_ts, std::shared_ptr<GCSafePoint> gc_safe_point,
                                                  const std::string &region_start_key,
                                                  const std::string &region_end_key) {
  return DoGcCoreTxn(raw_engine, raft_engine, ctx, type, safe_point_ts, gc_safe_point, region_start_key,
                     region_end_key);
}
butil::Status TxnEngineHelper::DoGcForDocumentNonTxn(RawEnginePtr raw_engine, std::shared_ptr<Engine> raft_engine,
                                                     std::shared_ptr<Context> ctx, pb::common::RegionType type,
                                                     int64_t safe_point_ts, std::shared_ptr<GCSafePoint> gc_safe_point,
                                                     const std::string &region_start_key,
                                                     const std::string &region_end_key) {
  return DoGcCoreNonTxn(raw_engine, raft_engine, ctx, type, safe_point_ts, gc_safe_point, region_start_key,
                        region_end_key);
}

bvar::LatencyRecorder g_txn_check_lock_for_gc_latency("dingo_txn_check_lock_for_gc");

butil::Status TxnEngineHelper::CheckLockForTxnGc(RawEngine::ReaderPtr reader, std::shared_ptr<Snapshot> snapshot,
                                                 const std::string &start_key, const std::string &end_key,
                                                 int64_t safe_point_ts, int64_t region_id, int64_t tenant_id,
                                                 pb::common::RegionType type) {
  BvarLatencyGuard bvar_guard(&g_txn_check_lock_for_gc_latency);

  auto lambda_get_raw_key_function = [](std::string_view lock_iter_key) {
    std::string lock_key;
    int64_t ts = 0;
    mvcc::Codec::DecodeKey(lock_iter_key, lock_key, ts);
    return lock_key;
  };

  int64_t total_count = 0;
  int64_t failed_count = 0;

  auto lambda_add_error_statics_function = [&total_count, &failed_count]() {
    failed_count++;
    total_count++;
  };

  IteratorOptions lock_iter_options;
  lock_iter_options.lower_bound = mvcc::Codec::EncodeKey(start_key, Constant::kLockVer);
  lock_iter_options.upper_bound = mvcc::Codec::EncodeKey(end_key, 0);

  std::shared_ptr<dingodb::Iterator> lock_iter = reader->NewIterator(Constant::kTxnLockCF, snapshot, lock_iter_options);
  if (nullptr == lock_iter) {
    std::string s = fmt::format(
        "[txn_gc][lock][tenant({})][region({})][type({})][txn] NewIterator failed, start_key: {} end_key : {} "
        "safe_point_ts : {}",
        tenant_id, region_id, pb::common::RegionType_Name(type), Helper::StringToHex(start_key),
        Helper::StringToHex(end_key), safe_point_ts);
    DINGO_LOG(ERROR) << s;
    return butil::Status(pb::error::Errno::EINTERNAL, s);
  }

  lock_iter->Seek(lock_iter_options.lower_bound);
  constexpr int64_t kMaxLoggedLocksPerGcScan = 16;

  while (lock_iter->Valid()) {
    std::string_view lock_iter_key = lock_iter->Key();
    std::string_view lock_iter_value = lock_iter->Value();

    if (lock_iter_value.empty()) {
      if (failed_count < kMaxLoggedLocksPerGcScan) {
        std::string s = fmt::format(
            "[txn_gc][lock][tenant({})][region({})][type({})][txn] lock info empty. lock_iter_key: {} lock_key : {} "
            "safe_point_ts : {}",
            tenant_id, region_id, pb::common::RegionType_Name(type), Helper::StringToHex(lock_iter_key),
            Helper::StringToHex(lambda_get_raw_key_function(lock_iter_key)), safe_point_ts);
        DINGO_LOG(ERROR) << s;
      }
      lambda_add_error_statics_function();
      lock_iter->Next();
      continue;
    }

    pb::store::LockInfo lock_info;
    bool parse_success = lock_info.ParseFromString(std::string(lock_iter_value));
    if (!parse_success) {
      if (failed_count < kMaxLoggedLocksPerGcScan) {
        std::string s = fmt::format(
            "[txn_gc][lock][tenant({})][region({})][type({})][txn] parse lock info failed, lock_iter_key : {} "
            "lock_key: "
            "{} , lock_value : {} safe_point_ts : {}",
            tenant_id, region_id, pb::common::RegionType_Name(type), Helper::StringToHex(lock_iter_key),
            Helper::StringToHex(lambda_get_raw_key_function(lock_iter_key)), Helper::StringToHex(lock_iter_value),
            safe_point_ts);
        DINGO_LOG(ERROR) << s;
      }
      lambda_add_error_statics_function();
      lock_iter->Next();
      continue;
    }

    int64_t lock_ts = lock_info.lock_ts();
    if (lock_ts <= safe_point_ts) {
      if (failed_count < kMaxLoggedLocksPerGcScan) {
        std::string s = fmt::format(
            "[txn_gc][lock][tenant({})][region({})][type({})][txn] find lock error. exist lock_ts : {} <= "
            "safe_point_ts "
            ": {}, lock_iter_key : {} lock_key: {}  , safe_point_ts : {} lock_value : {}",
            tenant_id, region_id, pb::common::RegionType_Name(type), lock_ts, safe_point_ts,
            Helper::StringToHex(lock_iter_key), Helper::StringToHex(lambda_get_raw_key_function(lock_iter_key)),
            safe_point_ts, lock_info.ShortDebugString());
        DINGO_LOG(ERROR) << s;
      }
      lambda_add_error_statics_function();
      lock_iter->Next();
      continue;
    }

    lock_iter->Next();
    total_count++;
  }

  if (failed_count > kMaxLoggedLocksPerGcScan) {
    DINGO_LOG(ERROR) << fmt::format(
        "[txn_gc][lock][tenant({})][region({})][type({})][txn] scan lock summary: total_stale_or_invalid={} "
        "(suppressed {} repetitive lock error logs), start_key: {} end_key: {} safe_point_ts: {}",
        tenant_id, region_id, pb::common::RegionType_Name(type), failed_count,
        failed_count - kMaxLoggedLocksPerGcScan, Helper::StringToHex(start_key), Helper::StringToHex(end_key),
        safe_point_ts);
  }

  std::string s = fmt::format(
      "[txn_gc][lock][tenant({})][region({})][type({})][txn] scan lock column family. start_key : {} end_key : {} "
      "safe_point_ts : {} total : {} success : {} failed : {}",
      tenant_id, region_id, pb::common::RegionType_Name(type), Helper::StringToHex(start_key),
      Helper::StringToHex(end_key), safe_point_ts, total_count, (total_count - failed_count), failed_count);
  DINGO_LOG_IF(INFO, FLAGS_dingo_log_switch_txn_gc_detail) << s;

  return butil::Status();
}

bvar::LatencyRecorder g_txn_raft_engine_write_for_gc_latency("dingo_txn_raft_engine_write_for_gc");

butil::Status TxnEngineHelper::RaftEngineWriteForTxnGc(std::shared_ptr<Engine> raft_engine,
                                                       std::shared_ptr<Context> ctx,
                                                       const std::vector<std::string> &kv_deletes_lock,
                                                       const std::vector<std::string> &kv_deletes_data,
                                                       const std::vector<std::string> &kv_deletes_write,
                                                       int64_t tenant_id, pb::common::RegionType type) {
  BvarLatencyGuard bvar_guard(&g_txn_raft_engine_write_for_gc_latency);

  pb::raft::TxnRaftRequest txn_raft_request;
  auto *cf_put_delete = txn_raft_request.mutable_multi_cf_put_and_delete();

  pb::raft::DeletesWithCf *write_dels = nullptr;
  if (!kv_deletes_write.empty()) {
    write_dels = cf_put_delete->add_deletes_with_cf();
    write_dels->set_cf_name(Constant::kTxnWriteCF);
    for (const auto &key_del : kv_deletes_write) {
      write_dels->add_keys(key_del);
    }
  }

  pb::raft::DeletesWithCf *lock_dels = nullptr;
  if (!kv_deletes_lock.empty()) {
    lock_dels = cf_put_delete->add_deletes_with_cf();
    lock_dels->set_cf_name(Constant::kTxnLockCF);
    for (const auto &key_del : kv_deletes_lock) {
      lock_dels->add_keys(key_del);
    }
  }

  pb::raft::DeletesWithCf *data_dels = nullptr;
  if (!kv_deletes_data.empty()) {
    data_dels = cf_put_delete->add_deletes_with_cf();
    data_dels->set_cf_name(Constant::kTxnDataCF);
    for (const auto &key_del : kv_deletes_data) {
      data_dels->add_keys(key_del);
    }
  }

  if (nullptr == write_dels && nullptr == lock_dels && nullptr == data_dels) {
    return butil::Status::OK();
  }

  if (txn_raft_request.ByteSizeLong() == 0) {
    return butil::Status::OK();
  }
#if defined(ENABLE_GC_MOCK)
  if (!kv_deletes_write.empty()) ctx->Writer()->KvBatchPutAndDelete(Constant::kTxnWriteCF, {}, kv_deletes_write);
  if (!kv_deletes_lock.empty()) ctx->Writer()->KvBatchPutAndDelete(Constant::kTxnLockCF, {}, kv_deletes_lock);
  if (!kv_deletes_data.empty()) ctx->Writer()->KvBatchPutAndDelete(Constant::kTxnDataCF, {}, kv_deletes_data);
  return butil::Status::OK();
#else
  if (nullptr == raft_engine) {
    return butil::Status::OK();
  }

  return RaftEngineWrite(raft_engine, ctx, txn_raft_request, tenant_id, type, "RaftEngineWriteForTxnGc");
#endif
}

butil::Status TxnEngineHelper::RaftEngineWriteForNonTxnStoreAndDocumentGc(
    std::shared_ptr<Engine> raft_engine, std::shared_ptr<Context> ctx,
    const std::vector<std::string> &kv_deletes_default, int64_t tenant_id, pb::common::RegionType type) {
  BvarLatencyGuard bvar_guard(&g_txn_raft_engine_write_for_gc_latency);

  pb::raft::TxnRaftRequest txn_raft_request;
  auto *cf_put_delete = txn_raft_request.mutable_multi_cf_put_and_delete();

  pb::raft::DeletesWithCf *default_dels = nullptr;
  if (!kv_deletes_default.empty()) {
    default_dels = cf_put_delete->add_deletes_with_cf();
    default_dels->set_cf_name(Constant::kStoreDataCF);
    for (const auto &key_del : kv_deletes_default) {
      default_dels->add_keys(key_del);
    }
  }

  if (nullptr == default_dels) {
    return butil::Status::OK();
  }

  if (txn_raft_request.ByteSizeLong() == 0) {
    return butil::Status::OK();
  }
#if defined(ENABLE_GC_MOCK)
  if (!kv_deletes_default.empty()) ctx->Writer()->KvBatchPutAndDelete(Constant::kStoreDataCF, {}, kv_deletes_default);

  return butil::Status::OK();
#else

  if (nullptr == raft_engine) {
    return butil::Status::OK();
  }

  return RaftEngineWrite(raft_engine, ctx, txn_raft_request, tenant_id, type,
                         "RaftEngineWriteForNonTxnStoreAndDocumentGc");
#endif
}

#if WITH_VECTOR_INDEX_USE_DOCUMENT_SPEEDUP
butil::Status TxnEngineHelper::RaftEngineWriteForNonTxnIndexGc(
    std::shared_ptr<Engine> raft_engine, std::shared_ptr<Context> ctx,
    const std::vector<std::string> &kv_deletes_default, const std::vector<std::string> &kv_deletes_scalar,
    const std::vector<std::string> &kv_deletes_table, const std::vector<std::string> &kv_deletes_scalar_speedup,
    const std::vector<std::string> &kv_deletes_use_document, int64_t tenant_id, pb::common::RegionType type) {
#else
butil::Status TxnEngineHelper::RaftEngineWriteForNonTxnIndexGc(
    std::shared_ptr<Engine> raft_engine, std::shared_ptr<Context> ctx,
    const std::vector<std::string> &kv_deletes_default, const std::vector<std::string> &kv_deletes_scalar,
    const std::vector<std::string> &kv_deletes_table, const std::vector<std::string> &kv_deletes_scalar_speedup,
    int64_t tenant_id, pb::common::RegionType type) {
#endif
  BvarLatencyGuard bvar_guard(&g_txn_raft_engine_write_for_gc_latency);

  pb::raft::TxnRaftRequest txn_raft_request;
  auto *cf_put_delete = txn_raft_request.mutable_multi_cf_put_and_delete();

  pb::raft::DeletesWithCf *default_dels = nullptr;
  if (!kv_deletes_default.empty()) {
    default_dels = cf_put_delete->add_deletes_with_cf();
    default_dels->set_cf_name(Constant::kVectorDataCF);
    for (const auto &key_del : kv_deletes_default) {
      default_dels->add_keys(key_del);
    }
  }

  pb::raft::DeletesWithCf *scalar_dels = nullptr;
  if (!kv_deletes_scalar.empty()) {
    scalar_dels = cf_put_delete->add_deletes_with_cf();
    scalar_dels->set_cf_name(Constant::kVectorScalarCF);
    for (const auto &key_del : kv_deletes_scalar) {
      scalar_dels->add_keys(key_del);
    }
  }

  pb::raft::DeletesWithCf *table_dels = nullptr;
  if (!kv_deletes_table.empty()) {
    table_dels = cf_put_delete->add_deletes_with_cf();
    table_dels->set_cf_name(Constant::kVectorTableCF);
    for (const auto &key_del : kv_deletes_table) {
      table_dels->add_keys(key_del);
    }
  }

  pb::raft::DeletesWithCf *scalar_speedup_dels = nullptr;
  if (!kv_deletes_scalar_speedup.empty()) {
    scalar_speedup_dels = cf_put_delete->add_deletes_with_cf();
    scalar_speedup_dels->set_cf_name(Constant::kVectorScalarKeySpeedUpCF);
    for (const auto &key_del : kv_deletes_scalar_speedup) {
      scalar_speedup_dels->add_keys(key_del);
    }
  }

#if WITH_VECTOR_INDEX_USE_DOCUMENT_SPEEDUP
  pb::raft::DeletesWithCf *use_document_dels = nullptr;
  if (!kv_deletes_use_document.empty()) {
    use_document_dels = cf_put_delete->add_deletes_with_cf();
    use_document_dels->set_cf_name(Constant::kVectorScalarUseDocumentCF);
    for (const auto &key_del : kv_deletes_use_document) {
      use_document_dels->add_keys(key_del);
    }
  }
#endif

#if WITH_VECTOR_INDEX_USE_DOCUMENT_SPEEDUP
  if (nullptr == default_dels && nullptr == scalar_dels && nullptr == table_dels && nullptr == scalar_speedup_dels &&
      nullptr == use_document_dels) {
    return butil::Status::OK();
  }
#else
  if (nullptr == default_dels && nullptr == scalar_dels && nullptr == table_dels && nullptr == scalar_speedup_dels) {
    return butil::Status::OK();
  }
#endif

  if (txn_raft_request.ByteSizeLong() == 0) {
    return butil::Status::OK();
  }

#if defined(ENABLE_GC_MOCK)
  if (!kv_deletes_default.empty()) ctx->Writer()->KvBatchPutAndDelete(Constant::kVectorDataCF, {}, kv_deletes_default);
  if (!kv_deletes_scalar.empty()) ctx->Writer()->KvBatchPutAndDelete(Constant::kVectorScalarCF, {}, kv_deletes_scalar);
  if (!kv_deletes_table.empty()) ctx->Writer()->KvBatchPutAndDelete(Constant::kVectorTableCF, {}, kv_deletes_table);
  if (!kv_deletes_scalar_speedup.empty())
    ctx->Writer()->KvBatchPutAndDelete(Constant::kVectorScalarKeySpeedUpCF, {}, kv_deletes_scalar_speedup);
  return butil::Status::OK();
#else
  if (nullptr == raft_engine) {
    return butil::Status::OK();
  }

  return RaftEngineWrite(raft_engine, ctx, txn_raft_request, tenant_id, type, "RaftEngineWriteForNonTxnIndexGc");
#endif
}

butil::Status TxnEngineHelper::RaftEngineWrite(std::shared_ptr<Engine> raft_engine, std::shared_ptr<Context> ctx,
                                               pb::raft::TxnRaftRequest &txn_raft_request, int64_t tenant_id,
                                               pb::common::RegionType type, const std::string &name) {
  auto ret = raft_engine->Write(ctx, WriteDataBuilder::BuildWrite(txn_raft_request));
  if (ret.error_code() == EPERM) {
    std::string s = fmt::format("[txn_gc][tenant({})][region({})][type({})][nontxn] {}, write failed, status: {}",
                                tenant_id, ctx->RegionId(), pb::common::RegionType_Name(type), name, ret.error_str());
    DINGO_LOG(ERROR) << s;
    return butil::Status(pb::error::Errno::ERAFT_NOTLEADER, s);
  }

  return ret;
}

bvar::LatencyRecorder g_txn_do_final_work_for_gc_latency("dingo_txn_do_final_work_for_gc");

butil::Status TxnEngineHelper::DoFinalWorkForTxnGc(
    std::shared_ptr<Engine> raft_engine, std::shared_ptr<Context> ctx, RawEngine::ReaderPtr reader,
    std::shared_ptr<Snapshot> snapshot, const std::string &write_key, int64_t tenant_id, pb::common::RegionType type,
    int64_t safe_point_ts, std::vector<std::string> &kv_deletes_lock, std::vector<std::string> &kv_deletes_data,
    std::vector<std::string> &kv_deletes_write, std::string &lock_start_key, std::string &lock_end_key,
    std::string &last_lock_start_key, std::string &last_lock_end_key) {
  BvarLatencyGuard bvar_guard(&g_txn_do_final_work_for_gc_latency);

  butil::Status status;
  lock_end_key = write_key;
  // optimization . already checked Ignore.
  if (lock_start_key != last_lock_start_key && lock_end_key != last_lock_end_key) {
    status = CheckLockForTxnGc(reader, snapshot, lock_start_key, lock_end_key, safe_point_ts, ctx->RegionId(),
                               tenant_id, type);
    if (!status.ok()) {
      std::string s = fmt::format(
          "[txn_gc][lock][tenant({})][region({})][type({})][txn] CheckLockForTxnGc failed. lock_start_key : {} "
          "lock_end_key : {} safe_point_ts : {}. ignore.",
          tenant_id, ctx->RegionId(), pb::common::RegionType_Name(type), Helper::StringToHex(lock_start_key),
          Helper::StringToHex(lock_end_key), safe_point_ts);
      DINGO_LOG(ERROR) << s + status.error_str();
    }
  }

  status =
      RaftEngineWriteForTxnGc(raft_engine, ctx, kv_deletes_lock, kv_deletes_data, kv_deletes_write, tenant_id, type);
  if (!status.ok()) {
    std::string s = fmt::format(
        "[txn_gc][write][tenant({})][region({})][type({})][txn] RaftEngineWriteForTxnGc failed. kv_deletes_lock size "
        ": "
        "{} kv_deletes_data size : {} kv_deletes_write : {} safe_point_ts : {}. ignore.",
        tenant_id, ctx->RegionId(), pb::common::RegionType_Name(type), kv_deletes_lock.size(), kv_deletes_data.size(),
        kv_deletes_write.size(), safe_point_ts);
    DINGO_LOG(ERROR) << s + status.error_str();
  }

  last_lock_start_key = lock_start_key;
  last_lock_end_key = lock_end_key;
  lock_start_key = lock_end_key;
  lock_end_key = "";
  kv_deletes_lock.resize(0);
  kv_deletes_data.resize(0);
  kv_deletes_write.resize(0);

  return butil::Status();
}

#if WITH_VECTOR_INDEX_USE_DOCUMENT_SPEEDUP
butil::Status TxnEngineHelper::DoFinalWorkForNonTxnGc(std::shared_ptr<Engine> raft_engine, std::shared_ptr<Context> ctx,
                                                      int64_t tenant_id, pb::common::RegionType type,
                                                      std::vector<std::string> &kv_deletes_default,
                                                      std::vector<std::string> &kv_deletes_scalar,
                                                      std::vector<std::string> &kv_deletes_table,
                                                      std::vector<std::string> &kv_deletes_scalar_speedup,
                                                      std::vector<std::string> &kv_deletes_use_document) {
#else
butil::Status TxnEngineHelper::DoFinalWorkForNonTxnGc(std::shared_ptr<Engine> raft_engine, std::shared_ptr<Context> ctx,
                                                      int64_t tenant_id, pb::common::RegionType type,
                                                      std::vector<std::string> &kv_deletes_default,
                                                      std::vector<std::string> &kv_deletes_scalar,
                                                      std::vector<std::string> &kv_deletes_table,
                                                      std::vector<std::string> &kv_deletes_scalar_speedup) {
#endif
  BvarLatencyGuard bvar_guard(&g_txn_do_final_work_for_gc_latency);

  butil::Status status;

  if (type == pb::common::RegionType::INDEX_REGION) {
#if WITH_VECTOR_INDEX_USE_DOCUMENT_SPEEDUP
    status = RaftEngineWriteForNonTxnIndexGc(raft_engine, ctx, kv_deletes_default, kv_deletes_scalar, kv_deletes_table,
                                             kv_deletes_scalar_speedup, kv_deletes_use_document, tenant_id, type);
    if (!status.ok()) {
      std::string s = fmt::format(
          "[txn_gc][write][tenant({})][region({})][type({})][nontxn] RaftEngineWriteForNonTxnIndexGc failed. "
          "kv_deletes_default size : {}  kv_deletes_scalar size : {}  kv_deletes_table size : {} "
          "kv_deletes_scalar_speedup size : {}  kv_deletes_use_document size : {}. "
          "ignore.",
          tenant_id, ctx->RegionId(), pb::common::RegionType_Name(type), kv_deletes_default.size(),
          kv_deletes_scalar.size(), kv_deletes_table.size(), kv_deletes_scalar_speedup.size(),
          kv_deletes_use_document.size());
      DINGO_LOG(ERROR) << s + status.error_str();
    }
#else
    status = RaftEngineWriteForNonTxnIndexGc(raft_engine, ctx, kv_deletes_default, kv_deletes_scalar, kv_deletes_table,
                                             kv_deletes_scalar_speedup, tenant_id, type);
    if (!status.ok()) {
      std::string s = fmt::format(
          "[txn_gc][write][tenant({})][region({})][type({})][nontxn] RaftEngineWriteForNonTxnIndexGc failed. "
          "kv_deletes_default size : {}  kv_deletes_scalar size : {}  kv_deletes_table size : {} "
          "kv_deletes_scalar_speedup size : {}. "
          "ignore.",
          tenant_id, ctx->RegionId(), pb::common::RegionType_Name(type), kv_deletes_default.size(),
          kv_deletes_scalar.size(), kv_deletes_table.size(), kv_deletes_scalar_speedup.size());
      DINGO_LOG(ERROR) << s + status.error_str();
    }
#endif

  } else {
    status = RaftEngineWriteForNonTxnStoreAndDocumentGc(raft_engine, ctx, kv_deletes_default, tenant_id, type);
    if (!status.ok()) {
      std::string s = fmt::format(
          "[txn_gc][write][tenant({})][region({})][type({})][nontxn] RaftEngineWriteForNonTxnStoreAndDocumentGc "
          "failed. kv_deletes_default size : {}. ignore.",
          tenant_id, ctx->RegionId(), pb::common::RegionType_Name(type), kv_deletes_default.size());
      DINGO_LOG(ERROR) << s + status.error_str();
    }
  }

  kv_deletes_default.resize(0);
  kv_deletes_scalar.resize(0);
  kv_deletes_table.resize(0);
  kv_deletes_scalar_speedup.resize(0);
#if WITH_VECTOR_INDEX_USE_DOCUMENT_SPEEDUP
  kv_deletes_use_document.resize(0);
#endif

  return butil::Status();
}

void TxnEngineHelper::RegularUpdateSafePointTsHandler(void * /*arg*/) {
  static std::atomic<bool> g_regular_update_safe_point_ts_handler_running(false);

  if (g_regular_update_safe_point_ts_handler_running.load(std::memory_order_relaxed)) {
    DINGO_LOG_IF(INFO, FLAGS_dingo_log_switch_txn_gc_detail)
        << "RegularUpdateSafePointTsHandler... g_regular_update_safe_point_ts_handler_running is true, return";
    return;
  }

  AtomicGuard guard(g_regular_update_safe_point_ts_handler_running);

  int64_t start_time = 0;

  std::shared_ptr<CoordinatorInteraction> coordinator_interaction = Server::GetInstance().GetCoordinatorInteraction();
  std::shared_ptr<StoreMetaManager> store_meta_manager = Server::GetInstance().GetStoreMetaManager();

  pb::coordinator::GetGCSafePointRequest request;

  request.mutable_request_info()->set_request_id(Server::GetInstance().Id());
  request.set_get_all_tenant(true);

  start_time = Helper::TimestampMs();
  pb::coordinator::GetGCSafePointResponse response;
  butil::Status status = coordinator_interaction->SendRequest("GetGCSafePoint", request, response);
  if (!status.ok()) {
    DINGO_LOG(WARNING) << fmt::format("[GetGCSafePoint]  failed, error: {} {}",
                                      pb::error::Errno_Name(status.error_code()), status.error_str());
    return;
  }

  DINGO_LOG_IF(INFO, FLAGS_dingo_log_switch_txn_gc_detail)
      << fmt::format("[GetGCSafePoint] response size({}) elapsed time({} ms) response : {}", response.ByteSizeLong(),
                     Helper::TimestampMs() - start_time, response.ShortDebugString());

  std::shared_ptr<GCSafePointManager> gc_safe_point_manager = store_meta_manager->GetGCSafePointManager();

  bool gc_stop = response.gc_stop();
  int64_t safe_point_ts = response.safe_point();

  std::map<int64_t, int64_t> safe_point_ts_group;

  safe_point_ts_group.emplace(Constant::kDefaultTenantId, safe_point_ts);

  for (auto [tenant_id, internal_safe_point_ts] : response.tenant_safe_points()) {
    safe_point_ts_group.emplace(tenant_id, internal_safe_point_ts);
  }

  gc_safe_point_manager->SetGcFlagAndSafePointTs(safe_point_ts_group, gc_stop);
}

// readme .
// This macro handles the last safe_point_ts state.
// If it is started, there is no need to repeat the process.
// But the problem is that some regions may not be processed for a long time.
// This region cannot be processed due to leader switching or region state changes.
// In addition, the node's out-of-synchronization of data will also result in the inability to process it in time.
// Scenario 1: If we don’t care about the data processing of a certain region, we can enable it.
// Scenario 2: If the system is always busy and you don’t care that the data can be cleared in time. we can disable it.
// To be conservative, let's close him first. The consequence is a waste of system resources.
#ifndef ENABLE_TXN_GC_REMEMBER_LAST_ACCOMPLISHED_SAFE_POINT_TS
#define ENABLE_TXN_GC_REMEMBER_LAST_ACCOMPLISHED_SAFE_POINT_TS
#endif
#undef ENABLE_TXN_GC_REMEMBER_LAST_ACCOMPLISHED_SAFE_POINT_TS

void TxnEngineHelper::RegularDoGcHandler(void * /*arg*/) {
  static std::atomic<bool> g_regular_do_gc_handler_running(false);

  if (g_regular_do_gc_handler_running.load(std::memory_order_relaxed)) {
    DINGO_LOG_IF(INFO, FLAGS_dingo_log_switch_txn_gc_detail)
        << "RegularUpdateSafePointTsHandler... g_regular_do_gc_handler_running is true, return";
    return;
  }

  AtomicGuard guard(g_regular_do_gc_handler_running);

  DINGO_LOG_IF(INFO, FLAGS_dingo_log_switch_txn_gc_detail) << fmt::format("[txn_gc] gc task start.");

  std::shared_ptr<StoreMetaManager> store_meta_manager = Server::GetInstance().GetStoreMetaManager();

  std::shared_ptr<GCSafePointManager> gc_safe_point_manager = store_meta_manager->GetGCSafePointManager();

  std::map<int64_t, std::pair<bool, int64_t>> safe_point_ts_group;
  safe_point_ts_group = gc_safe_point_manager->GetAllGcFlagAndSafePointTs();

  bool all_gc_stop = true;
  for (auto [tenant_id, safe_point_ts_pair] : safe_point_ts_group) {
    if (!safe_point_ts_pair.first) {
      all_gc_stop = false;
    }
  }

  if (all_gc_stop) {
    DINGO_LOG_IF(INFO, FLAGS_dingo_log_switch_txn_gc_detail) << fmt::format("[txn_gc] set gc_flag stop, return.");
    for (auto [tenant_id, safe_point_ts_pair] : safe_point_ts_group) {
      DINGO_LOG_IF(INFO, FLAGS_dingo_log_switch_txn_gc_detail) << fmt::format(
          "[txn_gc][tenant({})][safe_point_ts({})] set gc_flag stop, return.", tenant_id, safe_point_ts_pair.second);
    }
    return;
  }

  DINGO_LOG_IF(INFO, FLAGS_dingo_log_switch_txn_gc_detail)
      << fmt::format("[txn_gc] tenant size : {}", safe_point_ts_group.size());

  DINGO_LOG_IF(INFO, FLAGS_dingo_log_switch_txn_gc_detail)
      << fmt::format("[txn_gc] =====================================");

  for (auto iter = safe_point_ts_group.begin(); iter != safe_point_ts_group.end();) {
    if (iter->second.second <= 0) {
      DINGO_LOG_IF(INFO, FLAGS_dingo_log_switch_txn_gc_detail) << fmt::format(
          "[txn_gc][tenant({})][safe_point_ts({})] <= 0, ignore. return.", iter->first, iter->second.second);
      gc_safe_point_manager->RemoveSafePoint(iter->first);
      iter = safe_point_ts_group.erase(iter);
    } else {
      ++iter;
    }
  }

  for (auto [tenant_id, safe_point_ts_pair] : safe_point_ts_group) {
    DINGO_LOG_IF(INFO, FLAGS_dingo_log_switch_txn_gc_detail)
        << fmt::format("[txn_gc][tenant({})][safe_point_ts({})] gc task start.", tenant_id, safe_point_ts_pair.second);
    gc_safe_point_manager->SetGcStop(tenant_id, false);
  }
  DINGO_LOG_IF(INFO, FLAGS_dingo_log_switch_txn_gc_detail)
      << fmt::format("[txn_gc] =====================================");

#if defined(ENABLE_TXN_GC_REMEMBER_LAST_ACCOMPLISHED_SAFE_POINT_TS)
  for (auto iter = safe_point_ts_group.begin(); iter != safe_point_ts_group.end();) {
    auto gc_safe_point = gc_safe_point_manager->FindSafePoint(iter->first);
    int64_t last_accomplished_safe_point_ts = gc_safe_point->GetLastAccomplishedSafePointTs();
    if (last_accomplished_safe_point_ts >= safe_point_ts_pair.second) {
      DINGO_LOG_IF(INFO, FLAGS_dingo_log_switch_txn_gc_detail)
          << fmt::format("[txn_gc][tenant({})][safe_point_ts({})] already accomplished. ignore", iter->first,
                         safe_point_ts_pair.second);
      gc_safe_point_manager->RemoveSafePoint(iter->first);
      iter = safe_point_ts_group.erase(iter);
    } else {
      ++iter;
    }
  }
#endif

  if (safe_point_ts_group.empty()) {
    DINGO_LOG_IF(INFO, FLAGS_dingo_log_switch_txn_gc_detail) << fmt::format("[txn_gc] tenant_ids empty, return.");
    return;
  }

  std::vector<store::RegionPtr> region_ptrs = Server::GetInstance().GetAllAliveRegion();

  std::vector<store::RegionPtr> leader_region_ptrs;
  leader_region_ptrs.reserve(region_ptrs.size());

  std::shared_ptr<Storage> storage = Server::GetInstance().GetStorage();

  for (auto &region_ptr : region_ptrs) {
    butil::Status status;
    status = storage->ValidateLeader(region_ptr);

    if (status.ok()) {
      // if (region_ptr->LeaderId() == self_id) {
      if (pb::common::StoreRegionState::NORMAL == region_ptr->State()) {
        auto definition = region_ptr->Definition();
        int64_t tenant_id = definition.tenant_id();
        if (safe_point_ts_group.find(tenant_id) != safe_point_ts_group.end()) {
          leader_region_ptrs.push_back(region_ptr);
        }
      }
    }
  }

  sort(leader_region_ptrs.begin(), leader_region_ptrs.end(),
       [](const store::RegionPtr &lhs, const store::RegionPtr &rhs) {
         return mvcc::Codec::EncodeBytes(lhs->Range().start_key()) < mvcc::Codec::EncodeBytes(rhs->Range().start_key());
       });

  for (auto &region_ptr : leader_region_ptrs) {
    if (FLAGS_dingo_log_switch_txn_gc_detail) {
      auto definition = region_ptr->Definition();
      int64_t tenant_id = definition.tenant_id();
      DINGO_LOG(INFO) << fmt::format("[txn_gc][tenant({})][region({})]  start_key : {} end_key : {}", tenant_id,
                                     region_ptr->Id(), Helper::StringToHex(region_ptr->Range().start_key()),
                                     Helper::StringToHex(region_ptr->Range().end_key()));
    }
  }

  // Caution !!!
  // We will not use a snapshot globally because it will affect other region compaction.
  for (const auto &region_ptr : leader_region_ptrs) {
    butil::Status status;

    auto definition = region_ptr->Definition();
    int64_t tenant_id = definition.tenant_id();

    status = storage->ValidateLeader(region_ptr);
    if (!status.ok()) {
      DINGO_LOG_IF(INFO, FLAGS_dingo_log_switch_txn_gc_detail)
          << fmt::format("[txn_gc][tenant({})][region({})]  is not leader yet. start_key : {} end_key : {}. ignore.",
                         tenant_id, region_ptr->Id(), Helper::StringToHex(region_ptr->Range().start_key()),
                         Helper::StringToHex(region_ptr->Range().end_key()));
      continue;
    } else {
      if (pb::common::StoreRegionState::NORMAL != region_ptr->State()) {
        DINGO_LOG_IF(INFO, FLAGS_dingo_log_switch_txn_gc_detail) << fmt::format(
            "[txn_gc][tenant({})][region({})] is leader. but state is not normal : {}.  start_key : {} end_key : {}. "
            " "
            "ignore.",
            tenant_id, region_ptr->Id(), static_cast<int>(region_ptr->State()),
            Helper::StringToHex(region_ptr->Range().start_key()), Helper::StringToHex(region_ptr->Range().end_key()));
        continue;
      }
    }

    auto [internal_gc_stop, internal_safe_point_ts] = gc_safe_point_manager->GetGcFlagAndSafePointTs(tenant_id);
    auto gc_safe_point = gc_safe_point_manager->FindSafePoint(tenant_id);

    if (internal_gc_stop) {
      DINGO_LOG_IF(INFO, FLAGS_dingo_log_switch_txn_gc_detail) << fmt::format(
          "[txn_gc][tenant({})][region({})] set internal_gc_stop stop,  start_key : {} end_key : {} ignore.", tenant_id,
          region_ptr->Id(), Helper::StringToHex(region_ptr->Range().start_key()),
          Helper::StringToHex(region_ptr->Range().end_key()));
      gc_safe_point->SetGcStop(true);
      continue;
    }

    auto safe_point_ts = safe_point_ts_group[tenant_id].second;

    if (safe_point_ts < internal_safe_point_ts) {
      DINGO_LOG_IF(INFO, FLAGS_dingo_log_switch_txn_gc_detail) << fmt::format(
          "[txn_gc][tenant({})][region({})] current safe_point_ts : {}. newest safe_point_ts : {}. Don't worry, "
          "we'll "
          "deal with it next time. ignore.",
          tenant_id, region_ptr->Id(), safe_point_ts, internal_safe_point_ts);
    }

    dingodb::pb::store::TxnGcRequest request;
    dingodb::pb::store::TxnGcResponse response;

    std::shared_ptr<Context> ctx = std::make_shared<Context>(nullptr, nullptr, &request, &response);
    ctx->SetRegionId(region_ptr->Id());
    ctx->SetCfName(Constant::kStoreDataCF);
    ctx->SetRegionEpoch(region_ptr->Epoch());
    ctx->SetIsolationLevel(::dingodb::pb::store::IsolationLevel::ReadCommitted);
    ctx->SetRawEngineType(region_ptr->GetRawEngineType());
    ctx->SetStoreEngineType(region_ptr->GetStoreEngineType());

    auto writer = storage->GetEngineTxnWriter(ctx->StoreEngineType(), ctx->RawEngineType());

    status = writer->TxnGc(ctx, safe_point_ts);

    if (gc_safe_point->GetGcStop()) {
      DINGO_LOG_IF(INFO, FLAGS_dingo_log_switch_txn_gc_detail)
          << fmt::format("[txn_gc][tenant({})][region({})]  gc_stop stopped,  start_key : {} end_key : {}. ignore.",
                         tenant_id, ctx->RegionId(), Helper::StringToHex(region_ptr->Range().start_key()),
                         Helper::StringToHex(region_ptr->Range().end_key()));
      continue;
    }

#if defined(ENABLE_TXN_GC_REMEMBER_LAST_ACCOMPLISHED_SAFE_POINT_TS)
    gc_safe_point->SetLastAccomplishedSafePointTs(safe_point_ts);
#endif
  }

  DINGO_LOG_IF(INFO, FLAGS_dingo_log_switch_txn_gc_detail) << fmt::format("[txn_gc] gc task end.");
}

// backup & restore
butil::Status TxnEngineHelper::BackupData(std::shared_ptr<Context> ctx, RawEnginePtr raw_engine,
                                          store::RegionPtr region, const pb::common::RegionType &region_type,
                                          std::string backup_ts, int64_t backup_tso, const std::string &storage_path,
                                          const pb::common::StorageBackend &storage_backend,
                                          const pb::common::CompressionType &compression_type,
                                          int32_t compression_level, dingodb::pb::store::BackupDataResponse *response) {
  butil::Status status;

  DINGO_LOG_IF(INFO, FLAGS_dingo_log_switch_backup_detail) << fmt::format(
      "[backupdata][region({})][type({})] backup data. backup_ts : {}  backup_tso : {} storage_path : {} "
      "storage_backend : {} compression_type : {} compression_level : {}",
      ctx->RegionId(), pb::common::RegionType_Name(region_type), backup_ts, backup_tso, storage_path,
      storage_backend.DebugString(), pb::common::CompressionType_Name(compression_type), compression_level);

  if (region == nullptr) {
    std::string s = fmt::format("[backupdata][region({})]  region not found.", ctx->RegionId());
    DINGO_LOG(ERROR) << s;
    return butil::Status(pb::error::Errno::EREGION_NOT_FOUND, s);
  }

  bool is_txn = region->IsTxn();

  // txn
  std::map<std::string, std::string> kv_data;
  std::map<std::string, std::string> kv_write;

  // non txn
  std::map<std::string, std::string> kv_default;
  std::map<std::string, std::string> kv_scalar;
  std::map<std::string, std::string> kv_table;
  std::map<std::string, std::string> kv_scalar_speedup;

  std::string region_type_name;

  if (region_type == pb::common::RegionType::STORE_REGION && is_txn) {
    region_type_name = Constant::kStoreRegionName;
    status = DoBackupDataForStoreTxn(ctx, raw_engine, region, region_type, backup_tso, kv_data, kv_write);
  } else if (region_type == pb::common::RegionType::STORE_REGION && !is_txn) {
    region_type_name = Constant::kStoreRegionName;
    status = DoBackupDataForStoreNonTxn(ctx, raw_engine, region, region_type, backup_tso, kv_default, kv_scalar,
                                        kv_table, kv_scalar_speedup);
  } else if (region_type == pb::common::RegionType::INDEX_REGION && is_txn) {
    region_type_name = Constant::kIndexRegionName;
    status = DoBackupDataForIndexTxn(ctx, raw_engine, region, region_type, backup_tso, kv_data, kv_write);
  } else if (region_type == pb::common::RegionType::INDEX_REGION && !is_txn) {
    region_type_name = Constant::kIndexRegionName;
    status = DoBackupDataForIndexNonTxn(ctx, raw_engine, region, region_type, backup_tso, kv_default, kv_scalar,
                                        kv_table, kv_scalar_speedup);
  } else if (region_type == pb::common::RegionType::DOCUMENT_REGION && is_txn) {
    region_type_name = Constant::kDocumentRegionName;
    status = DoBackupDataForDocumentTxn(ctx, raw_engine, region, region_type, backup_tso, kv_data, kv_write);
  } else if (region_type == pb::common::RegionType::DOCUMENT_REGION && !is_txn) {
    region_type_name = Constant::kDocumentRegionName;
    status = DoBackupDataForDocumentNonTxn(ctx, raw_engine, region, region_type, backup_tso, kv_default, kv_scalar,
                                           kv_table, kv_scalar_speedup);
  } else {
    std::string s = fmt::format("[backupdata][region({})][region_type({})] BackupData invalid region type and txn",
                                region->Id(), pb::common::RegionType_Name(region_type), (is_txn ? "true" : "false"));
    DINGO_LOG(ERROR) << s;
    return butil::Status(pb::error::Errno::ENOT_SUPPORT, s);
  }

  if (!status.ok()) {
    DINGO_LOG(ERROR) << status.error_cstr();
    return status;
  }

  std::string hash_code;

  Helper::CalSha1CodeWithString(region->Range().start_key(), hash_code);

  // second timestamp
  int64_t second_timestamp = Helper::Timestamp();

  std::string backup_file_prefix =
      fmt::format("{}_{}_{}_{}", region->Id(), region->EpochToString(), hash_code, second_timestamp);

  pb::common::BackupDataFileValueSstMetaGroup *sst_meta_group = response->mutable_sst_metas();

  int64_t instance_id = Server::GetInstance().Id();

  if (is_txn) {
    status = WriteSstFileForTxn(region, instance_id, region_type, storage_backend, backup_file_prefix, region_type_name,
                                kv_data, kv_write, sst_meta_group);

  } else {
    status =
        WriteSstFileForNonTxn(region, instance_id, region_type, storage_backend, backup_file_prefix, region_type_name,
                              kv_default, kv_scalar, kv_table, kv_scalar_speedup, sst_meta_group);
  }

  if (!status.ok()) {
    DINGO_LOG(ERROR) << status.error_cstr();
    return status;
  }

  return butil::Status();
}

butil::Status TxnEngineHelper::DoBackupDataCoreTxn(std::shared_ptr<Context> ctx, RawEnginePtr raw_engine,
                                                   store::RegionPtr region, const pb::common::RegionType &region_type,
                                                   int64_t backup_tso, std::map<std::string, std::string> &kv_data,
                                                   std::map<std::string, std::string> &kv_write) {
  int64_t start_time_ms = Helper::TimestampMs();
  int64_t end_time_ms = 0;
  int64_t total_iter_count = 0;
  int64_t region_id = ctx->RegionId();
  std::string region_start_key = region->Range().start_key();
  std::string region_end_key = region->Range().end_key();

  DINGO_LOG_IF(INFO, FLAGS_dingo_log_switch_backup_detail)
      << fmt::format("[backupdata][region({})][type({})][txn] start region start_key: {} end_key: {} backup_tso : {}",
                     region_id, pb::common::RegionType_Name(region_type), Helper::StringToHex(region_start_key),
                     Helper::StringToHex(region_end_key), backup_tso);

  RawEngine::ReaderPtr reader = raw_engine->Reader();
  std::shared_ptr<Snapshot> snapshot = raw_engine->GetSnapshot();

  IteratorOptions write_iter_options;
  write_iter_options.lower_bound = mvcc::Codec::EncodeKey(region_start_key, Constant::kMaxVer);
  write_iter_options.upper_bound = mvcc::Codec::EncodeKey(region_end_key, Constant::kMaxVer);

  auto write_iter = reader->NewIterator(Constant::kTxnWriteCF, snapshot, write_iter_options);
  if (nullptr == write_iter) {
    std::string s =
        fmt::format("[backupdata][write][region({})][type({})][txn] NewIterator failed.  start_key: {} end_key: {} ",
                    region_id, pb::common::RegionType_Name(region_type), Helper::StringToHex(region_start_key),
                    Helper::StringToHex(region_end_key));
    DINGO_LOG(ERROR) << s;
    return butil::Status(pb::error::Errno::EINTERNAL, s);
  }

  write_iter->Seek(write_iter_options.lower_bound);

  // this var is too long. this is important var. do not cut down it.
  bool is_continue_scan_in_this_write_key = false;

  std::string write_key;
  std::string last_write_key;

  while (write_iter->Valid()) {
    total_iter_count++;
    std::string_view write_iter_key = write_iter->Key();
    std::string_view write_iter_value = write_iter->Value();

    int64_t write_ts = 0;

    auto ret = mvcc::Codec::DecodeKey(write_iter_key, write_key, write_ts);
    if (!ret) {
      std::string s =
          fmt::format("[backupdata][write][region({})][type({})][txn] decode txn key failed, write_iter->key : {} ",
                      region_id, pb::common::RegionType_Name(region_type), Helper::StringToHex(write_iter_key));
      DINGO_LOG(FATAL) << s;
    }

    // reset for first put
    if (last_write_key != write_key) {
      is_continue_scan_in_this_write_key = true;
      last_write_key = write_key;
    }

    // write_ts > backup_tso key value
    if (write_ts > backup_tso) {
      write_iter->Next();
      continue;
    }

    if (!is_continue_scan_in_this_write_key) {
      write_iter->Next();
      continue;
    }

    pb::store::WriteInfo write_info;
    bool parse_success = write_info.ParseFromArray(write_iter_value.data(), write_iter_value.size());
    if (!parse_success) {
      std::string s = fmt::format(
          "[backupdata][write][region({})][type({})][txn] ParseFromArray failed, write_iter->key : {}  "
          "write_key : {}  write_ts : {}, write_iter->value : {} ",
          region_id, pb::common::RegionType_Name(region_type), Helper::StringToHex(write_iter_key),
          Helper::StringToHex(write_key), write_ts, Helper::StringToHex(write_iter_value));
      DINGO_LOG(FATAL) << s;
    }

    int64_t start_ts = write_info.start_ts();
    pb::store::Op op = write_info.op();

    // handle write_ts <= backup_tso key value
    switch (op) {
      case pb::store::Put:
        [[fallthrough]];
      case pb::store::Delete: {
        butil::Status status =
            DoWriteDataAndCheckForTxn(reader, snapshot, region_id, region_type, write_info, write_iter_key,
                                      write_iter_value, write_key, start_ts, write_ts, kv_data, kv_write);
        if (!status.ok()) {
          DINGO_LOG(ERROR) << status.error_cstr();
          return status;
        }
        is_continue_scan_in_this_write_key = false;
        break;
      }
      case pb::store::Rollback: {
        // continue scan
        break;
      }
      case pb::store::Lock:
        [[fallthrough]];
      case pb::store::PutIfAbsent:
        [[fallthrough]];
      case pb::store::None:
        [[fallthrough]];
      case pb::store::Op_INT_MIN_SENTINEL_DO_NOT_USE_:
        [[fallthrough]];
      case pb::store::Op_INT_MAX_SENTINEL_DO_NOT_USE_:
        [[fallthrough]];
      default: {
        std::string s = fmt::format(
            "[backupdata][write][region({})][type({})][txn] invalid pb::store::Op type : {} type string : "
            "{} , write_iter->key : {}  write_key : {}  write_ts : {} write_iter->value : {} ignore. ",
            region_id, pb::common::RegionType_Name(region_type), static_cast<int>(op), pb::store::Op_Name(op),
            Helper::StringToHex(write_iter_key), Helper::StringToHex(write_key), write_ts,
            write_info.ShortDebugString());
        DINGO_LOG(ERROR) << s;
        break;
      }
    }

    write_iter->Next();
  }

  end_time_ms = Helper::TimestampMs();

  DINGO_LOG_IF(INFO, FLAGS_dingo_log_switch_backup_detail) << fmt::format(
      "[backupdata][region({})][type({})][txn] end region start_key: {} end_key: {} backup_tso "
      ": {} time consuming : {} ms total_data_count : {} total_write_count : {}  total_iter_count : {} ",
      region_id, pb::common::RegionType_Name(region_type), Helper::StringToHex(region_start_key),
      Helper::StringToHex(region_end_key), backup_tso, (end_time_ms - start_time_ms), kv_data.size(), kv_write.size(),
      total_iter_count);

  return butil::Status();
}

butil::Status TxnEngineHelper::DoBackupDataCoreNonTxn(std::shared_ptr<Context> ctx, RawEnginePtr raw_engine,
                                                      store::RegionPtr region,
                                                      const pb::common::RegionType &region_type, int64_t backup_tso,
                                                      std::map<std::string, std::string> &kv_default,
                                                      std::map<std::string, std::string> &kv_scalar,
                                                      std::map<std::string, std::string> &kv_table,
                                                      std::map<std::string, std::string> &kv_scalar_speedup) {
  int64_t start_time_ms = Helper::TimestampMs();
  int64_t end_time_ms = 0;
  int64_t total_delete_count = 0;
  int64_t total_iter_count = 0;
  int64_t region_id = ctx->RegionId();
  std::string region_start_key = region->Range().start_key();
  std::string region_end_key = region->Range().end_key();

  DINGO_LOG_IF(INFO, FLAGS_dingo_log_switch_backup_detail) << fmt::format(
      "[backupdata][region({})][type({})][nontxn] start region start_key: {} end_key: {} "
      "backup_tso : {}",
      region_id, pb::common::RegionType_Name(region_type), Helper::StringToHex(region_start_key),
      Helper::StringToHex(region_end_key), backup_tso);

  RawEngine::ReaderPtr reader = raw_engine->Reader();
  std::shared_ptr<Snapshot> snapshot = raw_engine->GetSnapshot();

  IteratorOptions default_iter_options;
  default_iter_options.lower_bound = mvcc::Codec::EncodeKey(region_start_key, Constant::kMaxVer);
  default_iter_options.upper_bound = mvcc::Codec::EncodeKey(region_end_key, Constant::kMaxVer);

  const std::string &cf_name =
      (region_type == pb::common::RegionType::INDEX_REGION ? Constant::kVectorDataCF : Constant::kStoreDataCF);

  auto default_iter = reader->NewIterator(cf_name, snapshot, default_iter_options);
  if (nullptr == default_iter) {
    std::string s = fmt::format(
        "[backupdata][default][region({})][type({})][nontxn] NewIterator failed.  start_key: {} end_key: {} ",
        region_id, pb::common::RegionType_Name(region_type), Helper::StringToHex(region_start_key),
        Helper::StringToHex(region_end_key));
    DINGO_LOG(ERROR) << s;
    return butil::Status(pb::error::Errno::EINTERNAL, s);
  }

  default_iter->Seek(default_iter_options.lower_bound);

  // this var is too long. this is important var. do not cut down it.
  bool is_continue_scan_in_this_default_key = false;

  std::string default_key;
  std::string last_default_key;

  char prefix = '\0';
  int64_t region_part_id = 0;
  if (region_type == pb::common::RegionType::INDEX_REGION) {
    prefix = region->GetKeyPrefix();
    region_part_id = region->PartitionId();
  }

  auto lambda_emplace_back_function = [&region, &prefix, &region_part_id, &kv_default, &kv_scalar, &kv_table,
                                       &kv_scalar_speedup, &snapshot, &reader](
                                          pb::common::RegionType type, std::string_view default_iter_key,
                                          std::string_view default_iter_value, int64_t vector_id, int64_t default_ts) {
    // push back to kv_default
    { kv_default.insert({std::string(default_iter_key), std::string(default_iter_value)}); }

    if (type == pb::common::RegionType::INDEX_REGION) {
      std::string scalar_key = std::string(default_iter_key);
      std::string scalar_value;
      auto status = reader->KvGet(Constant::kVectorScalarCF, snapshot, scalar_key, scalar_value);
      if (status.ok()) {
        kv_scalar.insert({scalar_key, scalar_value});
      }

      std::string table_key = std::string(default_iter_key);
      std::string table_value;
      status = reader->KvGet(Constant::kVectorTableCF, snapshot, table_key, table_value);
      if (status.ok()) {
        kv_table.insert({table_key, table_value});
      }

      pb::common::ScalarSchema scalar_schema = region->ScalarSchema();
      for (const auto &fields : scalar_schema.fields()) {
        if (fields.enable_speed_up()) {
          std::string scalar_speedup_key =
              VectorCodec::EncodeVectorKey(prefix, region_part_id, vector_id, fields.key(), default_ts);
          std::string scalar_speedup_value;
          status =
              reader->KvGet(Constant::kVectorScalarKeySpeedUpCF, snapshot, scalar_speedup_key, scalar_speedup_value);
          if (status.ok()) {
            kv_scalar_speedup.insert({scalar_speedup_key, scalar_speedup_value});
          }
        }
      }
    }
  };

  while (default_iter->Valid()) {
    total_iter_count++;
    std::string_view default_iter_key = default_iter->Key();
    std::string_view default_iter_value = default_iter->Value();
    int64_t default_ts = 0;

    auto ret = mvcc::Codec::DecodeKey(default_iter_key, default_key, default_ts);
    if (!ret) {
      std::string s =
          fmt::format("[backupdata][decode][region({})][type({})][nontxn] decode key failed, key : {} ", region_id,
                      pb::common::RegionType_Name(region_type), Helper::StringToHex(default_iter_key));
      DINGO_LOG(FATAL) << s;
    }

    int64_t vector_id = 0;
    int64_t partition_id = 0;

    if (region_type == pb::common::RegionType::INDEX_REGION) {
      VectorCodec::DecodeFromEncodeKeyWithTs(std::string(default_iter_key), partition_id, vector_id);
      if (region_part_id != partition_id) {
        std::string s = fmt::format(
            "[backupdata][decode][region({})][type({})][nontxn] decode  region_part_id({}) != "
            "partition_id({}), "
            "key : {} ",
            region_id, pb::common::RegionType_Name(region_type), region_part_id, partition_id,
            Helper::StringToHex(default_iter_key));
        DINGO_LOG(FATAL) << s;
      }
    }

    if (last_default_key != default_key) {
      is_continue_scan_in_this_default_key = true;
      last_default_key = default_key;
    }

    // write_ts > backup_tso key value
    if (default_ts > backup_tso) {
      default_iter->Next();
      continue;
    }

    if (!is_continue_scan_in_this_default_key) {
      default_iter->Next();
      continue;
    }

    mvcc::ValueFlag value_flag = mvcc::Codec::GetValueFlag(default_iter_value);

    switch (value_flag) {
      case mvcc::ValueFlag::kPut:
        [[fallthrough]];
      case mvcc::ValueFlag::kPutTTL:
        [[fallthrough]];
      case mvcc::ValueFlag::kDelete: {
        lambda_emplace_back_function(region_type, default_iter_key, default_iter_value, vector_id, default_ts);
        is_continue_scan_in_this_default_key = false;
        break;
      }

      default: {
        std::string s =
            fmt::format("[backupdata][region({})][type({})][nontxn] invalid mvcc value flag : {}, value : {} ",
                        region_id, pb::common::RegionType_Name(region_type), static_cast<int>(value_flag),
                        Helper::StringToHex(default_iter_value));
        DINGO_LOG(FATAL) << s;
      }
    }

    default_iter->Next();
  }

  end_time_ms = Helper::TimestampMs();

  DINGO_LOG_IF(INFO, FLAGS_dingo_log_switch_backup_detail) << fmt::format(
      "[backupdata][region({})][type({})][nontxn] end region start_key: {} end_key: {} "
      "backup_tso "
      ": {} time  consuming : {} ms total_default_count : {} total_scalar_count : {}  total_table_count : {} "
      "total_scalar_speedup_count : {} total_iter_count : {}",
      region_id, pb::common::RegionType_Name(region_type), Helper::StringToHex(region_start_key),
      Helper::StringToHex(region_end_key), backup_tso, (end_time_ms - start_time_ms), kv_default.size(),
      kv_scalar.size(), kv_table.size(), kv_scalar_speedup.size(), total_iter_count);

  return butil::Status();
}

butil::Status TxnEngineHelper::DoBackupDataForStoreTxn(std::shared_ptr<Context> ctx, RawEnginePtr raw_engine,
                                                       store::RegionPtr region,
                                                       const pb::common::RegionType &region_type, int64_t backup_tso,
                                                       std::map<std::string, std::string> &kv_data,
                                                       std::map<std::string, std::string> &kv_write) {
  return DoBackupDataCoreTxn(ctx, raw_engine, region, region_type, backup_tso, kv_data, kv_write);
}

butil::Status TxnEngineHelper::DoBackupDataForStoreNonTxn(std::shared_ptr<Context> ctx, RawEnginePtr raw_engine,
                                                          store::RegionPtr region,
                                                          const pb::common::RegionType &region_type, int64_t backup_tso,
                                                          std::map<std::string, std::string> &kv_default,
                                                          std::map<std::string, std::string> &kv_scalar,
                                                          std::map<std::string, std::string> &kv_table,
                                                          std::map<std::string, std::string> &kv_scalar_speedup) {
  return DoBackupDataCoreNonTxn(ctx, raw_engine, region, region_type, backup_tso, kv_default, kv_scalar, kv_table,
                                kv_scalar_speedup);
}

butil::Status TxnEngineHelper::DoBackupDataForIndexTxn(std::shared_ptr<Context> ctx, RawEnginePtr raw_engine,
                                                       store::RegionPtr region,
                                                       const pb::common::RegionType &region_type, int64_t backup_tso,
                                                       std::map<std::string, std::string> &kv_data,
                                                       std::map<std::string, std::string> &kv_write) {
  return DoBackupDataCoreTxn(ctx, raw_engine, region, region_type, backup_tso, kv_data, kv_write);
}

butil::Status TxnEngineHelper::DoBackupDataForIndexNonTxn(std::shared_ptr<Context> ctx, RawEnginePtr raw_engine,
                                                          store::RegionPtr region,
                                                          const pb::common::RegionType &region_type, int64_t backup_tso,
                                                          std::map<std::string, std::string> &kv_default,
                                                          std::map<std::string, std::string> &kv_scalar,
                                                          std::map<std::string, std::string> &kv_table,
                                                          std::map<std::string, std::string> &kv_scalar_speedup) {
  return DoBackupDataCoreNonTxn(ctx, raw_engine, region, region_type, backup_tso, kv_default, kv_scalar, kv_table,
                                kv_scalar_speedup);
}

butil::Status TxnEngineHelper::DoBackupDataForDocumentTxn(std::shared_ptr<Context> ctx, RawEnginePtr raw_engine,
                                                          store::RegionPtr region,
                                                          const pb::common::RegionType &region_type, int64_t backup_tso,
                                                          std::map<std::string, std::string> &kv_data,
                                                          std::map<std::string, std::string> &kv_write) {
  return DoBackupDataCoreTxn(ctx, raw_engine, region, region_type, backup_tso, kv_data, kv_write);
}

butil::Status TxnEngineHelper::DoBackupDataForDocumentNonTxn(
    std::shared_ptr<Context> ctx, RawEnginePtr raw_engine, store::RegionPtr region,
    const pb::common::RegionType &region_type, int64_t backup_tso, std::map<std::string, std::string> &kv_default,
    std::map<std::string, std::string> &kv_scalar, std::map<std::string, std::string> &kv_table,
    std::map<std::string, std::string> &kv_scalar_speedup) {
  return DoBackupDataCoreNonTxn(ctx, raw_engine, region, region_type, backup_tso, kv_default, kv_scalar, kv_table,
                                kv_scalar_speedup);
}

butil::Status TxnEngineHelper::DoWriteDataAndCheckForTxn(
    RawEngine::ReaderPtr reader, std::shared_ptr<Snapshot> snapshot, int64_t region_id,
    const pb::common::RegionType &region_type, const pb::store::WriteInfo &write_info, std::string_view write_iter_key,
    std::string_view write_iter_value, const std::string &write_key, int64_t start_ts, int64_t write_ts,
    std::map<std::string, std::string> &kv_data, std::map<std::string, std::string> &kv_write) {
  std::string lock_key = mvcc::Codec::EncodeKey(write_key, Constant::kLockVer);
  std::string lock_value;
  butil::Status status = reader->KvGet(Constant::kTxnLockCF, snapshot, lock_key, lock_value);
  if (status.ok()) {
    pb::store::LockInfo lock_info;

    if (!lock_value.empty()) {
      auto ret = lock_info.ParseFromString(lock_value);
      if (!ret) {
        DINGO_LOG(FATAL) << "[backupdata] GetLockInfo parse lock info failed, lock_key: "
                         << Helper::StringToHex(lock_key) << ", lock_value: " << Helper::StringToHex(lock_value);
      }

      if (lock_info.lock_ts() == start_ts) {
        // exist lock conflict
        std::string s = fmt::format(
            "[backupdata][write][region({})][type({})][txn] lock conflict, write_key : {}  "
            "write_ts : {} lock_key : {} lock_ts : {} lock_info : {}",
            region_id, pb::common::RegionType_Name(region_type), Helper::StringToHex(write_key), write_ts,
            Helper::StringToHex(lock_key), lock_info.lock_ts(), lock_info.ShortDebugString());
        DINGO_LOG(ERROR) << status.error_cstr();
        return butil::Status(pb::error::Errno::EBACKUP_TXN_FOUND_LOCK, s);
      }
    }

  } else if (status.error_code() != pb::error::Errno::EKEY_NOT_FOUND) {
    DINGO_LOG(ERROR) << status.error_cstr();
    return status;
  }

  { kv_write.insert({std::string(write_iter_key), std::string(write_iter_value)}); }

  // try get key from data column family. if not exist , ignore.
  std::string data_key = mvcc::Codec::EncodeKey(write_key, write_info.start_ts());
  std::string data_value;
  status = reader->KvGet(Constant::kTxnDataCF, snapshot, data_key, data_value);
  if (status.ok()) {
    kv_data.insert({data_key, data_value});
  } else {
    if (pb::error::Errno::EKEY_NOT_FOUND != status.error_code()) {
      // other error
      std::string s = fmt::format(
          "[backupdata][data][region({})][type({})][txn] get key failed. key: {} raw_key : {}  "
          "start_ts : {} status : {} write_info: {}",
          region_id, pb::common::RegionType_Name(region_type), Helper::StringToHex(data_key),
          Helper::StringToHex(write_key), write_info.start_ts(), status.error_cstr(), write_info.ShortDebugString());
      DINGO_LOG(ERROR) << s;
      return status;
    }
  }
  return butil::Status();
}

butil::Status TxnEngineHelper::WriteSstFileForTxn(
    store::RegionPtr region, int64_t instance_id, const pb::common::RegionType &region_type,
    const pb::common::StorageBackend &storage_backend, const std::string &backup_file_prefix,
    const std::string &region_type_name, const std::map<std::string, std::string> &kv_data,
    const std::map<std::string, std::string> &kv_write, pb::common::BackupDataFileValueSstMetaGroup *sst_meta_group) {
  butil::Status status;

  status = DoWriteSstFile(region, instance_id, region_type, storage_backend, backup_file_prefix, region_type_name,
                          Constant::kTxnWriteCF, kv_write, sst_meta_group);
  if (!status.ok()) {
    DINGO_LOG(ERROR) << status.error_cstr();
    return status;
  }

  status = DoWriteSstFile(region, instance_id, region_type, storage_backend, backup_file_prefix, region_type_name,
                          Constant::kTxnDataCF, kv_data, sst_meta_group);
  if (!status.ok()) {
    DINGO_LOG(ERROR) << status.error_cstr();
    return status;
  }

  return butil::Status();
}

butil::Status TxnEngineHelper::WriteSstFileForNonTxn(
    store::RegionPtr region, int64_t instance_id, const pb::common::RegionType &region_type,
    const pb::common::StorageBackend &storage_backend, const std::string &backup_file_prefix,
    const std::string &region_type_name, const std::map<std::string, std::string> &kv_default,
    const std::map<std::string, std::string> &kv_scalar, const std::map<std::string, std::string> &kv_table,
    const std::map<std::string, std::string> &kv_scalar_speedup,
    pb::common::BackupDataFileValueSstMetaGroup *sst_meta_group) {
  butil::Status status;

  status = DoWriteSstFile(
      region, instance_id, region_type, storage_backend, backup_file_prefix, region_type_name,
      (region_type == pb::common::RegionType::INDEX_REGION ? Constant::kVectorDataCF : Constant::kStoreDataCF),
      kv_default, sst_meta_group);
  if (!status.ok()) {
    DINGO_LOG(ERROR) << status.error_cstr();
    return status;
  }

  status = DoWriteSstFile(region, instance_id, region_type, storage_backend, backup_file_prefix, region_type_name,
                          Constant::kVectorScalarCF, kv_scalar, sst_meta_group);
  if (!status.ok()) {
    DINGO_LOG(ERROR) << status.error_cstr();
    return status;
  }

  status = DoWriteSstFile(region, instance_id, region_type, storage_backend, backup_file_prefix, region_type_name,
                          Constant::kVectorTableCF, kv_table, sst_meta_group);
  if (!status.ok()) {
    DINGO_LOG(ERROR) << status.error_cstr();
    return status;
  }

  status = DoWriteSstFile(region, instance_id, region_type, storage_backend, backup_file_prefix, region_type_name,
                          Constant::kVectorScalarKeySpeedUpCF, kv_scalar_speedup, sst_meta_group);
  if (!status.ok()) {
    DINGO_LOG(ERROR) << status.error_cstr();
    return status;
  }

  return butil::Status();
}

butil::Status TxnEngineHelper::DoWriteSstFile(store::RegionPtr region, int64_t instance_id,
                                              const pb::common::RegionType &region_type,
                                              const pb::common::StorageBackend &storage_backend,
                                              const std::string &backup_file_prefix,
                                              const std::string &region_type_name, const std::string &cf,
                                              const std::map<std::string, std::string> &kvs,
                                              pb::common::BackupDataFileValueSstMetaGroup *sst_meta_group) {
  butil::Status status;

  if (kvs.empty()) {
    std::string s = fmt::format("[backupdata][region({})][region_type({})] empty. ignore.", region->Id(),
                                pb::common::RegionType_Name(region_type));
    DINGO_LOG(INFO) << s;
    return butil::Status();
  }

  rocksdb::Options options;
  rocks::SstFileWriter sst(options);
  std::string base_path = storage_backend.local().path();
  std::string dir_name = fmt::format("{}-{}", region_type_name, instance_id);
  std::string dir_path = base_path + "/" + dir_name;

  if (std::filesystem::exists(dir_path)) {
    std::error_code ec;
    if (!std::filesystem::is_directory(dir_path, ec)) {
      std::string s = fmt::format("dir_path : {} is not directory, {}, {}", dir_path, ec.value(), ec.message());
      DINGO_LOG(ERROR) << s;
      return butil::Status(pb::error::Errno::EFILE_NOT_DIRECTORY, s);
    }
  } else {
    bool is_success = Helper::CreateDirectory(dir_path);
    if (!is_success) {
      std::string s = fmt::format("[backupdata][region({})][region_type({})] CreateDirectory failed. dir_path : {}",
                                  region->Id(), pb::common::RegionType_Name(region_type), dir_path);
      DINGO_LOG(ERROR) << s;
      return butil::Status(pb::error::Errno::EBACKUP_CREATE_REMOTE_DIR, s);
    }
  }

  std::string data_file_name = fmt::format("{}_{}.sst", backup_file_prefix, cf);
  std::string data_file_path = dir_path + "/" + data_file_name;
  status = sst.SaveFile(kvs, data_file_path);
  if (!status.ok()) {
    DINGO_LOG(ERROR) << status.error_cstr();
    return status;
  }

  int64_t data_file_size = sst.GetSize();
  std::string data_file_hash_code;
  status = Helper::CalSha1CodeWithFileEx(data_file_path, data_file_hash_code);

  pb::common::BackupDataFileValueSstMeta *sst_meta = sst_meta_group->add_backup_data_file_value_sst_metas();
  sst_meta->set_cf(cf);
  sst_meta->set_region_id(region->Id());
  sst_meta->set_dir_name(dir_name);
  sst_meta->set_file_size(data_file_size);
  sst_meta->set_encryption(data_file_hash_code);
  sst_meta->set_file_name(data_file_name);

  return butil::Status();
}

butil::Status TxnEngineHelper::BackupMeta(std::shared_ptr<Context> ctx, RawEnginePtr raw_engine,
                                          store::RegionPtr region, const pb::common::RegionType &region_type,
                                          std::string backup_ts, int64_t backup_tso, const std::string &storage_path,
                                          const pb::common::StorageBackend &storage_backend,
                                          const pb::common::CompressionType &compression_type,
                                          int32_t compression_level, dingodb::pb::store::BackupMetaResponse *response) {
  butil::Status status;

  DINGO_LOG_IF(INFO, FLAGS_dingo_log_switch_backup_detail) << fmt::format(
      "[backupmeta][region({})][type({})] backup meta. backup_ts : {}  backup_tso : {} storage_path : {} "
      "storage_backend : {} compression_type : {} compression_level : {}",
      ctx->RegionId(), pb::common::RegionType_Name(region_type), backup_ts, backup_tso, storage_path,
      storage_backend.DebugString(), pb::common::CompressionType_Name(compression_type), compression_level);

  if (region == nullptr) {
    std::string s = fmt::format("[backupmeta][region({})]  region not found.", ctx->RegionId());
    DINGO_LOG(ERROR) << s;
    return butil::Status(pb::error::Errno::EREGION_NOT_FOUND, s);
  }

  bool is_txn = region->IsTxn();

  // txn
  std::map<std::string, std::string> kv_data;
  std::map<std::string, std::string> kv_write;

  std::string region_type_name;

  if (region_type == pb::common::RegionType::STORE_REGION && is_txn) {
    region_type_name = Constant::kStoreRegionName;
    status = DoBackupDataForStoreTxn(ctx, raw_engine, region, region_type, backup_tso, kv_data, kv_write);
  } else {
    std::string s = fmt::format("[backupmeta][region({})][region_type({})] backupmeta invalid region type and txn",
                                region->Id(), pb::common::RegionType_Name(region_type), (is_txn ? "true" : "false"));
    DINGO_LOG(ERROR) << s;
    return butil::Status(pb::error::Errno::ENOT_SUPPORT, s);
  }

  if (!status.ok()) {
    DINGO_LOG(ERROR) << status.error_cstr();
    return status;
  }

  std::string hash_code;

  Helper::CalSha1CodeWithString(region->Range().start_key(), hash_code);

  // second timestamp
  int64_t second_timestamp = Helper::Timestamp();

  std::string backup_file_prefix =
      fmt::format("{}_{}_{}_{}", region->Id(), region->EpochToString(), hash_code, second_timestamp);

  pb::common::BackupDataFileValueSstMetaGroup *sst_meta_group = response->mutable_sst_metas();

  int64_t instance_id = Server::GetInstance().Id();

  if (is_txn) {
    status = WriteSstFileForTxn(region, instance_id, region_type, storage_backend, backup_file_prefix, region_type_name,
                                kv_data, kv_write, sst_meta_group);
  }

  if (!status.ok()) {
    DINGO_LOG(ERROR) << status.error_cstr();
    return status;
  }

  return butil::Status();
}

butil::Status GetDataValue(const pb::store::WriteInfo &write_info,
                           const std::map<std::string, pb::common::KeyValue> &kv_puts_data_map,
                           const std::string &encode_key, std::string &data_value) {
  if (!write_info.short_value().empty()) {
    data_value = write_info.short_value();
    return butil::Status();
  }

  std::string plain_key;
  int64_t commit_ts = 0;
  dingodb::mvcc::Codec::DecodeKey(encode_key, plain_key, commit_ts);
  std::string data_key = mvcc::Codec::EncodeKey(plain_key, write_info.start_ts());
  auto iter = kv_puts_data_map.find(data_key);
  if (iter != kv_puts_data_map.end()) {
    data_value = iter->second.value();
  } else {
    return butil::Status(pb::error::Errno::EINTERNAL, "cannot find data");
  }
  return butil::Status();
}

void GetWritePlainKey(const std::string encode_key, std::string &key) {
  std::string plain_key;
  int64_t commit_ts = 0;
  int64_t klock_ver = 0;
  dingodb::mvcc::Codec::DecodeKey(encode_key, plain_key, commit_ts);
  dingodb::mvcc::Codec::DecodeKey(plain_key, key, klock_ver);
}

std::map<std::string, pb::common::KeyValue> GenKvPutsDataMap(const std::vector<pb::common::KeyValue> &kv_puts_data) {
  std::map<std::string, pb::common::KeyValue> kv_puts_data_map;
  for (const auto &kv : kv_puts_data) {
    kv_puts_data_map[std::string(kv.key())] = kv;
  }
  return kv_puts_data_map;
}

butil::Status TxnEngineHelper::RestoreTxn(std::shared_ptr<Context> ctx, store::RegionPtr region,
                                          std::shared_ptr<Engine> raft_engine,
                                          const std::vector<pb::common::KeyValue> &kv_puts_data,
                                          const std::vector<pb::common::KeyValue> &kv_puts_write) {
  pb::raft::TxnRaftRequest txn_raft_request;
  auto *cf_put_delete = txn_raft_request.mutable_multi_cf_put_and_delete();
  // for vector index region, commit to vector index
  auto *vector_add = cf_put_delete->mutable_vector_add();
  auto *vector_del = cf_put_delete->mutable_vector_del();
  // for document index region, commit to document index
  auto *document_add = cf_put_delete->mutable_document_add();
  auto *document_del = cf_put_delete->mutable_document_del();

  int64_t total_size = 0;
  int64_t total_count = 0;

  if (kv_puts_data.empty() && kv_puts_write.empty()) {
    DINGO_LOG_IF(INFO, FLAGS_dingo_log_switch_backup_detail)
        << fmt::format("[restoredata][region({})][region_type({})] kv_puts_data is empty and kv_puts_write is empty",
                       region->Id(), pb::common::RegionType_Name(region->Type()));
    return butil::Status::OK();
  }

  if (region->Type() == pb::common::INDEX_REGION || region->Type() == pb::common::DOCUMENT_REGION) {
    auto kv_puts_data_map = GenKvPutsDataMap(kv_puts_data);

    for (const auto &kv : kv_puts_write) {
      pb::store::WriteInfo tmp_write_info;
      auto ret = tmp_write_info.ParseFromArray(kv.value().data(), kv.value().size());
      if (!ret) {
        DINGO_LOG(ERROR) << fmt::format(
            "[restoredata][region({})][region_type({})] cannot parse tmp_write_info data_value:{}", region->Id(),
            pb::common::RegionType_Name(region->Type()), Helper::StringToHex(kv.value()));
        return butil::Status(pb::error::Errno::EINTERNAL, "cannot parse tmp_write_info");
      }

      std::string data_value;
      auto status = GetDataValue(tmp_write_info, kv_puts_data_map, std::string(kv.key()), data_value);
      if (!status.ok()) {
        DINGO_LOG(ERROR) << fmt::format(
            "[restoredata][region({})][region_type({})] cannot get data value, write_info:{}", region->Id(),
            pb::common::RegionType_Name(region->Type()), tmp_write_info.DebugString());
        return butil::Status(pb::error::Errno::EINTERNAL, "cannot get data value");
      }

      if (region->Type() == pb::common::INDEX_REGION &&
          region->Definition().index_parameter().has_vector_index_parameter()) {
        if (tmp_write_info.op() == pb::store::Op::Put) {
          pb::common::VectorWithId vector_with_id;
          auto ret = vector_with_id.ParseFromString(data_value);
          if (!ret) {
            DINGO_LOG(ERROR) << fmt::format(
                "[restoredata][region({})][region_type({})] parse vector_with_id failed, data_value:{}", region->Id(),
                pb::common::RegionType_Name(region->Type()), Helper::StringToHex(data_value));
            return butil::Status(pb::error::Errno::EINTERNAL, "parse vector_with_id failed");
          }

          *(vector_add->add_vectors()) = vector_with_id;

          total_size += vector_with_id.ByteSizeLong();
          total_count++;

        } else if (tmp_write_info.op() == pb::store::Op::Delete) {
          std::string origin_key;
          GetWritePlainKey(std::string(kv.key()), origin_key);
          auto vector_id = VectorCodec::UnPackageVectorId(origin_key);
          if (vector_id == 0) {
            DINGO_LOG(FATAL) << fmt::format(
                "[restoredata][region({})][region_type({})] decode vector_id failed, key:{}, write_info:{}",
                region->Id(), pb::common::RegionType_Name(region->Type()), Helper::StringToHex(origin_key),
                tmp_write_info.DebugString());
          }
          vector_del->add_ids(vector_id);
          total_count++;
        } else {
          DINGO_LOG(FATAL) << fmt::format(
              "[restoredata][region({})][region_type({})] cannot support op:{}, write_info:{}", region->Id(),
              pb::common::RegionType_Name(region->Type()), pb::store::Op_Name(tmp_write_info.op()),
              tmp_write_info.DebugString());
        }
      }

      if (region->Type() == pb::common::DOCUMENT_REGION &&
          region->Definition().index_parameter().has_document_index_parameter()) {
        if (tmp_write_info.op() == pb::store::Op::Put) {
          pb::common::DocumentWithId document_with_id;
          auto ret = document_with_id.ParseFromString(data_value);
          if (!ret) {
            DINGO_LOG(ERROR) << fmt::format(
                "[restoredata][region({})][region_type({})] parse document_with_id failed, data_value:{}", region->Id(),
                pb::common::RegionType_Name(region->Type()), Helper::StringToHex(data_value));
            return butil::Status(pb::error::Errno::EINTERNAL, "parse document_with_id failed");
          }

          *(document_add->add_documents()) = document_with_id;

          total_size += document_with_id.ByteSizeLong();
          total_count++;

        } else if (tmp_write_info.op() == pb::store::Op::Delete) {
          std::string origin_key;
          GetWritePlainKey(std::string(kv.key()), origin_key);

          auto document_id = DocumentCodec::UnPackageDocumentId(origin_key);
          if (document_id == 0) {
            DINGO_LOG(FATAL) << fmt::format(
                "[restoredata][region({})][region_type({})] decode document_id failed, key:{}, write_info:{}",
                region->Id(), pb::common::RegionType_Name(region->Type()), Helper::StringToHex(origin_key),
                tmp_write_info.DebugString());
          }
          document_del->add_ids(document_id);
          total_count++;
        } else {
          DINGO_LOG(FATAL) << fmt::format(
              "[restoredata][region({})][region_type({})] cannot support op:{}, write_info:{}", region->Id(),
              pb::common::RegionType_Name(region->Type()), pb::store::Op_Name(tmp_write_info.op()),
              tmp_write_info.DebugString());
        }
      }

      if (total_size > FLAGS_max_restore_data_memory_size || total_count > FLAGS_max_restore_count) {
        auto ret = raft_engine->Write(ctx, WriteDataBuilder::BuildWrite(txn_raft_request));
        if (ret.error_code() == EPERM) {
          DINGO_LOG(ERROR) << fmt::format(
              "[backupdata][region({})][region_type({})] write raft engine failed, status:{}", region->Id(),
              pb::common::RegionType_Name(region->Type()), ret.error_str());
          return butil::Status(pb::error::Errno::ERAFT_NOTLEADER, ret.error_str());
        }
        txn_raft_request.Clear();
        cf_put_delete = txn_raft_request.mutable_multi_cf_put_and_delete();
        vector_add = cf_put_delete->mutable_vector_add();
        vector_del = cf_put_delete->mutable_vector_del();
        document_add = cf_put_delete->mutable_document_add();
        document_del = cf_put_delete->mutable_document_del();
        total_size = 0;
        total_count = 0;
      }
    }
  }

  if (!kv_puts_data.empty()) {
    auto *data_puts = cf_put_delete->add_puts_with_cf();
    data_puts->set_cf_name(Constant::kTxnDataCF);

    for (auto const &kv_put : kv_puts_data) {
      auto *kv = data_puts->add_kvs();
      kv->set_key(kv_put.key());
      kv->set_value(kv_put.value());
      total_count++;
      total_size += kv_put.key().size();
      total_size += kv_put.value().size();

      if (total_size > FLAGS_max_restore_data_memory_size || total_count > FLAGS_max_restore_count) {
        auto ret = raft_engine->Write(ctx, WriteDataBuilder::BuildWrite(txn_raft_request));
        if (ret.error_code() == EPERM) {
          DINGO_LOG(ERROR) << fmt::format(
              "[backupdata][region({})][region_type({})] write raft engine failed, status:{}", region->Id(),
              pb::common::RegionType_Name(region->Type()), ret.error_str());
          return butil::Status(pb::error::Errno::ERAFT_NOTLEADER, ret.error_str());
        }
        txn_raft_request.Clear();
        cf_put_delete = txn_raft_request.mutable_multi_cf_put_and_delete();
        data_puts = cf_put_delete->add_puts_with_cf();
        data_puts->set_cf_name(Constant::kTxnDataCF);
        total_count = 0;
        total_size = 0;
      }
    }
  }

  if (!kv_puts_write.empty()) {
    auto *write_puts = cf_put_delete->add_puts_with_cf();
    write_puts->set_cf_name(Constant::kTxnWriteCF);
    for (auto const &kv_put : kv_puts_write) {
      auto *kv = write_puts->add_kvs();
      kv->set_key(kv_put.key());
      kv->set_value(kv_put.value());
      total_count++;
      total_size += kv_put.key().size();
      total_size += kv_put.value().size();

      if (total_size > FLAGS_max_restore_data_memory_size || total_count > FLAGS_max_restore_count) {
        auto ret = raft_engine->Write(ctx, WriteDataBuilder::BuildWrite(txn_raft_request));
        if (ret.error_code() == EPERM) {
          DINGO_LOG(ERROR) << fmt::format(
              "[backupdata][region({})][region_type({})] write raft engine failed, status:{}", region->Id(),
              pb::common::RegionType_Name(region->Type()), ret.error_str());
          return butil::Status(pb::error::Errno::ERAFT_NOTLEADER, ret.error_str());
        }
        txn_raft_request.Clear();
        cf_put_delete = txn_raft_request.mutable_multi_cf_put_and_delete();
        write_puts = cf_put_delete->add_puts_with_cf();
        write_puts->set_cf_name(Constant::kTxnWriteCF);
        total_count = 0;
        total_size = 0;
      }
    }
  }

  DINGO_LOG_IF(INFO, FLAGS_dingo_log_switch_backup_detail) << fmt::format(
      "[backupdata][region({})][region_type({})] kv_puts_data_size:{}, kv_puts_write_size:{}", region->Id(),
      pb::common::RegionType_Name(region->Type()), kv_puts_data.size(), kv_puts_write.size());

  auto ret = raft_engine->Write(ctx, WriteDataBuilder::BuildWrite(txn_raft_request));
  if (ret.error_code() == EPERM) {
    DINGO_LOG(ERROR) << fmt::format("[backupdata][region({})][region_type({})] write raft engine failed, status:{}",
                                    region->Id(), pb::common::RegionType_Name(region->Type()), ret.error_str());
    return butil::Status(pb::error::Errno::ERAFT_NOTLEADER, ret.error_str());
  }
  return ret;
}

butil::Status TxnEngineHelper::RestoreNonTxnStore(std::shared_ptr<Context> ctx, store::RegionPtr region,
                                                  std::shared_ptr<Engine> raft_engine,
                                                  const std::vector<pb::common::KeyValue> &kv_default) {
  if (region->Type() != pb::common::STORE_REGION) {
    DINGO_LOG(FATAL) << "invalid regon type";
  }

  if (kv_default.empty()) {
    DINGO_LOG_IF(INFO, FLAGS_dingo_log_switch_backup_detail)
        << fmt::format("[backupdata][region({})][region_type({})] kv_default is empty", region->Id(),
                       pb::common::RegionType_Name(region->Type()));
    return butil::Status::OK();
  }

  int64_t ts = 0;
  int64_t total_size = 0;
  int64_t total_count = 0;
  std::vector<pb::common::KeyValue> send_kvs;
  butil::Status ret;
  for (auto const &kv_data : kv_default) {
    send_kvs.push_back(kv_data);
    total_count++;
    total_size += kv_data.key().size();
    total_size += kv_data.value().size();

    if (total_size > FLAGS_max_restore_data_memory_size || total_count > FLAGS_max_restore_count) {
      ret = raft_engine->Write(ctx, WriteDataBuilder::BuildWrite(
                                        ctx->CfName(), const_cast<std::vector<pb::common::KeyValue> &>(send_kvs), ts));
      if (ret.error_code() == EPERM) {
        DINGO_LOG(ERROR) << fmt::format("[backupdata][region({})][region_type({})] write raft engine failed, status:{}",
                                        region->Id(), pb::common::RegionType_Name(region->Type()), ret.error_str());
        return butil::Status(pb::error::Errno::ERAFT_NOTLEADER, ret.error_str());
      }
      total_size = 0;
      total_count = 0;
      send_kvs.clear();
    }
  }

  if (!send_kvs.empty()) {
    ret = raft_engine->Write(ctx, WriteDataBuilder::BuildWrite(
                                      ctx->CfName(), const_cast<std::vector<pb::common::KeyValue> &>(send_kvs), ts));
    if (ret.error_code() == EPERM) {
      DINGO_LOG(ERROR) << fmt::format("[backupdata][region({})][region_type({})] write raft engine failed, status:{}",
                                      region->Id(), pb::common::RegionType_Name(region->Type()), ret.error_str());
      return butil::Status(pb::error::Errno::ERAFT_NOTLEADER, ret.error_str());
    }
  }

  return ret;
}

butil::Status TxnEngineHelper::RestoreNonTxnDocument(std::shared_ptr<Context> ctx, store::RegionPtr region,
                                                     std::shared_ptr<Engine> raft_engine,
                                                     const std::vector<pb::common::KeyValue> &kv_default) {
  std::vector<pb::common::DocumentWithId> documents;
  std::vector<int64_t> delete_document_ids;
  std::vector<pb::common::KeyValue> send_kv_default;

  if (region->Type() != pb::common::DOCUMENT_REGION ||
      !region->Definition().index_parameter().has_document_index_parameter()) {
    DINGO_LOG(FATAL) << "invalid regon type";
  }

  if (kv_default.empty()) {
    DINGO_LOG_IF(INFO, FLAGS_dingo_log_switch_backup_detail)
        << fmt::format("[backupdata][region({})][region_type({})] kv_default is empty", region->Id(),
                       pb::common::RegionType_Name(region->Type()));
    return butil::Status::OK();
  }

  std::vector<pb::common::KeyValue> send_kvs;
  int64_t total_size = 0;
  int64_t total_count = 0;
  butil::Status ret;
  for (auto const &kv : kv_default) {
    pb::common::DocumentWithId document_with_id;
    std::string plain_key;
    int64_t partition_id;
    int64_t document_id;
    dingodb::DocumentCodec::DecodeFromEncodeKeyWithTs(kv.key(), partition_id, document_id);
    document_with_id.set_id(document_id);
    dingodb::mvcc::ValueFlag flag;
    int64_t ttl;
    auto value = dingodb::mvcc::Codec::UnPackageValue(kv.value(), flag, ttl);
    if (flag == dingodb::mvcc::ValueFlag::kPut || flag == dingodb::mvcc::ValueFlag::kPutTTL) {
      if (!document_with_id.mutable_document()->ParseFromArray(value.data(), value.size())) {
        DINGO_LOG(FATAL) << fmt::format("Parse document proto failed, value size: {}.", value.size());
      }
      documents.push_back(document_with_id);
      total_count++;
      total_size += document_with_id.ByteSizeLong();
    } else {
      delete_document_ids.push_back(document_id);
      total_count++;
    }
    send_kv_default.push_back(kv);
    total_count++;
    total_size += kv.key().size();
    total_size += kv.value().size();

    if (total_size > FLAGS_max_restore_data_memory_size || total_count > FLAGS_max_restore_count) {
      ret = raft_engine->Write(ctx, WriteDataBuilder::BuildWrite(Constant::kStoreDataCF, documents, delete_document_ids,
                                                                 send_kv_default, true));
      if (ret.error_code() == EPERM) {
        DINGO_LOG(ERROR) << fmt::format("[txn][region({})] OnePCCommit", region->Id())
                         << ", write raft engine failed, status: " << ret.error_str();
        return butil::Status(pb::error::Errno::ERAFT_NOTLEADER, ret.error_str());
      }
      documents.clear();
      delete_document_ids.clear();
      send_kv_default.clear();
      total_size = 0;
      total_count = 0;
    }
  }

  if (total_size > 0 || total_count > 0) {
    ret = raft_engine->Write(ctx, WriteDataBuilder::BuildWrite(Constant::kStoreDataCF, documents, delete_document_ids,
                                                               send_kv_default, true));
    if (ret.error_code() == EPERM) {
      DINGO_LOG(ERROR) << fmt::format("[txn][region({})] OnePCCommit", region->Id())
                       << ", write raft engine failed, status: " << ret.error_str();
      return butil::Status(pb::error::Errno::ERAFT_NOTLEADER, ret.error_str());
    }
  }

  return ret;
}

std::vector<std::string> GenScalarSpeedUpKeys(char prefix,
                                              const std::vector<pb::common::KeyValue> &kv_scalar_speed_up) {
  std::vector<std::string> scalar_speed_up_keys;

  std::string prev_encode_key;
  for (const auto &kv : kv_scalar_speed_up) {
    const auto &encode_key = std::string(kv.key());
    int64_t vector_id = 0;
    int64_t partition_id = 0;
    std::string scalar_key;
    int64_t ts = dingodb::VectorCodec::TruncateKeyForTs(encode_key);
    VectorCodec::DecodeFromEncodeKeyWithTs(encode_key, partition_id, vector_id, scalar_key);
    std::string encode_key_with_ts = VectorCodec::EncodeVectorKey(prefix, partition_id, vector_id, ts);
    if (prev_encode_key != encode_key) {
      scalar_speed_up_keys.push_back(encode_key_with_ts);
    }
    prev_encode_key = encode_key;
  }
  return scalar_speed_up_keys;
}

butil::Status TxnEngineHelper::OptimizePreProcessVectorIndex(const std::vector<pb::common::KeyValue> &kv_default,
                                                             const std::vector<pb::common::KeyValue> &kv_scalar,
                                                             const std::vector<pb::common::KeyValue> &kv_table,
                                                             const std::vector<std::string> &scalar_speed_up_keys,
                                                             std::vector<pb::common::VectorWithId> &vector_with_ids,
                                                             std::vector<int64_t> &vector_delete_ids) {
  DINGO_LOG_IF(INFO, FLAGS_dingo_log_switch_backup_detail)
      << fmt::format("[restoredata] default_size:{}, scalar_size:{},table_size:{},scalar_speed_up:{}, ",
                     kv_default.size(), kv_scalar.size(), kv_table.size(), scalar_speed_up_keys.size());

  std::vector<pb::common::VectorWithKey> part_vectors;
  // vecotr data
  for (const auto &kv : kv_default) {
    const auto &encode_key = std::string(kv.key());
    pb::common::VectorWithKey vector_with_key;
    vector_with_key.set_key(encode_key);

    int64_t ts = dingodb::VectorCodec::TruncateKeyForTs(encode_key);
    std::string encode_key_no_ts(dingodb::VectorCodec::TruncateTsForKey(encode_key));
    vector_with_key.mutable_vector_with_id()->set_id(
        dingodb::VectorCodec::DecodeVectorIdFromEncodeKey(encode_key_no_ts));

    dingodb::mvcc::ValueFlag flag;
    int64_t ttl;
    auto value = dingodb::mvcc::Codec::UnPackageValue(kv.value(), flag, ttl);
    if (flag == dingodb::mvcc::ValueFlag::kPut || flag == dingodb::mvcc::ValueFlag::kPutTTL) {
      if (!vector_with_key.mutable_vector_with_id()->mutable_vector()->ParseFromArray(value.data(), value.size())) {
        DINGO_LOG(FATAL) << fmt::format("Parse vector proto failed, value size: {}.", value.size());
      }
    } else {
      vector_with_key.set_is_delete(true);
    }

    part_vectors.push_back(vector_with_key);
  }

  // scalar data
  {
    uint32_t count = 0;
    for (const auto &kv : kv_scalar) {
      auto &vector = part_vectors.at(count++);
      CHECK(kv.key() == vector.key()) << "Not match key.";

      dingodb::mvcc::ValueFlag flag;
      int64_t ttl;
      auto value = dingodb::mvcc::Codec::UnPackageValue(kv.value(), flag, ttl);
      if (flag == dingodb::mvcc::ValueFlag::kPut || flag == dingodb::mvcc::ValueFlag::kPutTTL) {
        if (!vector.mutable_vector_with_id()->mutable_scalar_data()->ParseFromArray(value.data(), value.size())) {
          DINGO_LOG(FATAL) << fmt::format("Parse vector scalar proto failed, value size: {}.", value.size());
        }
      }
    }
  }

  // table data
  {
    uint32_t count = 0;
    for (const auto &kv : kv_table) {
      auto &vector = part_vectors.at(count++);
      CHECK(kv.key() == vector.key()) << "Not match key.";

      dingodb::mvcc::ValueFlag flag;
      int64_t ttl;
      auto value = dingodb::mvcc::Codec::UnPackageValue(kv.value(), flag, ttl);
      if (flag == dingodb::mvcc::ValueFlag::kPut || flag == dingodb::mvcc::ValueFlag::kPutTTL) {
        if (!vector.mutable_vector_with_id()->mutable_table_data()->ParseFromArray(value.data(), value.size())) {
          DINGO_LOG(FATAL) << fmt::format("Parse vector table proto failed, value size: {}.", value.size());
        }
      }
    }
  }

  // scalar_speed_up data
  {
    // only check scalar encode key
    uint32_t count = 0;
    for (const auto &key : scalar_speed_up_keys) {
      auto &vector = part_vectors.at(count++);
      CHECK(key == vector.key()) << "Not match key.";
    }
  }

  for (auto &vector : part_vectors) {
    if (vector.is_delete()) {
      vector_delete_ids.push_back(vector.vector_with_id().id());
    } else {
      vector_with_ids.push_back(vector.vector_with_id());
    }
  }
  return butil::Status();
}

butil::Status TxnEngineHelper::PreProcessVectorIndex(const std::vector<pb::common::KeyValue> &kv_default,
                                                     const std::vector<pb::common::KeyValue> &kv_scalar,
                                                     const std::vector<pb::common::KeyValue> &kv_table,
                                                     const std::vector<std::string> &scalar_speed_up_keys,
                                                     std::vector<pb::common::VectorWithId> &vector_with_ids,
                                                     std::vector<int64_t> &vector_delete_ids) {
  // encodekey -> KeyValue
  std::unordered_map<std::string, std::string_view> scalar_map;
  std::unordered_map<std::string, std::string_view> table_map;
  std::unordered_set<std::string> scalar_speed_up_set;
  scalar_map.reserve(kv_scalar.size());
  table_map.reserve(kv_table.size());
  scalar_speed_up_set.reserve(scalar_speed_up_keys.size());
  DINGO_LOG_IF(INFO, FLAGS_dingo_log_switch_backup_detail)
      << fmt::format("[restoredata] default_size:{}, scalar_size:{},table_size:{},scalar_speed_up:{}, ",
                     kv_default.size(), kv_scalar.size(), kv_table.size(), scalar_speed_up_keys.size());
  // scalar data
  for (const auto &kv : kv_scalar) {
    dingodb::mvcc::ValueFlag flag;
    int64_t ttl;
    auto value = dingodb::mvcc::Codec::UnPackageValue(kv.value(), flag, ttl);
    scalar_map[kv.key()] = value;
  }

  // table data
  for (const auto &kv : kv_table) {
    dingodb::mvcc::ValueFlag flag;
    int64_t ttl;
    auto value = dingodb::mvcc::Codec::UnPackageValue(kv.value(), flag, ttl);
    table_map[kv.key()] = value;
  }

  // scalar_speed_up data
  for (const auto &key : scalar_speed_up_keys) {
    scalar_speed_up_set.insert(key);
  }

  // vecotr data
  for (auto const &kv : kv_default) {
    const auto &encode_key = std::string(kv.key());
    pb::common::VectorWithId vector_with_id;

    int64_t ts = dingodb::VectorCodec::TruncateKeyForTs(encode_key);
    std::string encode_key_no_ts(dingodb::VectorCodec::TruncateTsForKey(encode_key));
    int64_t vector_id = dingodb::VectorCodec::DecodeVectorIdFromEncodeKey(encode_key_no_ts);

    dingodb::mvcc::ValueFlag flag;
    int64_t ttl;
    auto value = dingodb::mvcc::Codec::UnPackageValue(kv.value(), flag, ttl);
    if (flag == dingodb::mvcc::ValueFlag::kPut || flag == dingodb::mvcc::ValueFlag::kPutTTL) {
      vector_with_id.set_id(vector_id);

      if (!vector_with_id.mutable_vector()->ParseFromArray(value.data(), value.size())) {
        DINGO_LOG(FATAL) << fmt::format("Parse vector proto failed, value size: {}.", value.size());
      }

      auto iter = scalar_map.find(encode_key);
      if (iter != scalar_map.end()) {
        if (!vector_with_id.mutable_scalar_data()->ParseFromArray(iter->second.data(), iter->second.size())) {
          DINGO_LOG(FATAL) << fmt::format("Parse vector scalar proto failed, value size: {}.", iter->second.size());
        }
        scalar_map.erase(encode_key);
      }

      iter = table_map.find(encode_key);
      if (iter != table_map.end()) {
        if (!vector_with_id.mutable_table_data()->ParseFromArray(iter->second.data(), iter->second.size())) {
          DINGO_LOG(FATAL) << fmt::format("Parse vector scalar proto failed, value size: {}.", iter->second.size());
        }
        table_map.erase(encode_key);
      }

      if (scalar_speed_up_set.find(encode_key) != scalar_speed_up_set.end()) {
        scalar_speed_up_set.erase(encode_key);
      }

      vector_with_ids.push_back(vector_with_id);

    } else {
      auto iter = scalar_map.find(encode_key);
      if (iter != scalar_map.end()) {
        scalar_map.erase(encode_key);
      }

      iter = table_map.find(encode_key);
      if (iter != table_map.end()) {
        table_map.erase(encode_key);
      }

      if (scalar_speed_up_set.find(encode_key) != scalar_speed_up_set.end()) {
        scalar_speed_up_set.erase(encode_key);
      }

      vector_delete_ids.push_back(vector_id);
    }
  }

  // check table_map && scalar_map && scalar_speed_up_set must be empty.
  if (!scalar_map.empty() || !table_map.empty() || !scalar_speed_up_set.empty()) {
    DINGO_LOG(FATAL) << fmt::format("scalar_map.size:{}, table_map.size:{}, scalar_speed_up_map.size:{} must be zero",
                                    scalar_map.size(), table_map.size(), scalar_speed_up_set.size());
  }

  return butil::Status();
}

butil::Status TxnEngineHelper::RestoreNonTxnIndex(std::shared_ptr<Context> ctx, store::RegionPtr region,
                                                  std::shared_ptr<Engine> raft_engine,
                                                  const std::vector<pb::common::KeyValue> &kv_default,
                                                  const std::vector<pb::common::KeyValue> &kv_scalar,
                                                  const std::vector<pb::common::KeyValue> &kv_table,
                                                  const std::vector<pb::common::KeyValue> &kv_scalar_speed_up) {
  butil::Status status;
  std::vector<pb::common::VectorWithId> vector_with_ids;
  std::vector<int64_t> vector_delete_ids;
  auto scalar_speed_up_keys = GenScalarSpeedUpKeys(region->GetKeyPrefix(), kv_scalar_speed_up);

  if (kv_default.size() == kv_scalar.size() && kv_default.size() == kv_table.size() &&
      (kv_default.size() == scalar_speed_up_keys.size() || scalar_speed_up_keys.size() == 0)) {
    status = OptimizePreProcessVectorIndex(kv_default, kv_scalar, kv_table, scalar_speed_up_keys, vector_with_ids,
                                           vector_delete_ids);
  } else {
    status = PreProcessVectorIndex(kv_default, kv_scalar, kv_table, scalar_speed_up_keys, vector_with_ids,
                                   vector_delete_ids);
  }

  if (!status.ok()) {
    return status;
  }
  std::vector<pb::common::KeyValue> send_kv_default;
  std::vector<pb::common::KeyValue> send_kv_scalar;
  std::vector<pb::common::KeyValue> send_kv_table;
  std::vector<pb::common::KeyValue> send_kv_scalar_speed_up;
  std::vector<pb::common::VectorWithId> send_vector_with_ids;

  int64_t total_size = 0;
  int64_t total_count = 0;
  butil::Status ret;

  for (auto const &vector : vector_with_ids) {
    send_vector_with_ids.push_back(vector);
    total_size += vector.ByteSizeLong();
    total_count++;
    if (total_size > FLAGS_max_restore_data_memory_size || total_count > FLAGS_max_restore_count) {
      ret = raft_engine->Write(ctx, WriteDataBuilder::BuildWrite(send_vector_with_ids, {}, {}, {}, {}, {}, true));
      if (ret.error_code() == EPERM) {
        DINGO_LOG(ERROR) << fmt::format(
            "[backupdata][region({})][region_type({})] write vector_with_id failed, status:{}", region->Id(),
            pb::common::RegionType_Name(region->Type()), ret.error_str());
        return butil::Status(pb::error::Errno::ERAFT_NOTLEADER, ret.error_str());
      }
      send_vector_with_ids.clear();
      total_size = 0;
      total_count = 0;
    }
  }

  if (total_size > 0 || total_count > 0) {
    ret = raft_engine->Write(ctx, WriteDataBuilder::BuildWrite(send_vector_with_ids, {}, {}, {}, {}, {}, true));
    if (ret.error_code() == EPERM) {
      DINGO_LOG(ERROR) << fmt::format(
          "[backupdata][region({})][region_type({})] write vector_with_id failed, status:{}", region->Id(),
          pb::common::RegionType_Name(region->Type()), ret.error_str());
      return butil::Status(pb::error::Errno::ERAFT_NOTLEADER, ret.error_str());
    }
    send_vector_with_ids.clear();
    total_size = 0;
    total_count = 0;
  }

  for (auto const &kv : kv_default) {
    send_kv_default.push_back(kv);
    total_size += kv.key().size();
    total_size += kv.value().size();
    total_count++;
    if (total_size > FLAGS_max_restore_data_memory_size || total_count > FLAGS_max_restore_count) {
      ret = raft_engine->Write(ctx, WriteDataBuilder::BuildWrite({}, send_kv_default, {}, {}, {}, {}, true));
      if (ret.error_code() == EPERM) {
        DINGO_LOG(ERROR) << fmt::format(
            "[backupdata][region({})][region_type({})] write send_kv_defaultfailed, status:{}", region->Id(),
            pb::common::RegionType_Name(region->Type()), ret.error_str());
        return butil::Status(pb::error::Errno::ERAFT_NOTLEADER, ret.error_str());
      }
      send_kv_default.clear();
      total_size = 0;
      total_count = 0;
    }
  }

  if (total_size > 0 || total_count > 0) {
    ret = raft_engine->Write(ctx, WriteDataBuilder::BuildWrite({}, send_kv_default, {}, {}, {}, {}, true));
    if (ret.error_code() == EPERM) {
      DINGO_LOG(ERROR) << fmt::format(
          "[backupdata][region({})][region_type({})] write send_kv_default failed, status:{}", region->Id(),
          pb::common::RegionType_Name(region->Type()), ret.error_str());
      return butil::Status(pb::error::Errno::ERAFT_NOTLEADER, ret.error_str());
    }
    send_kv_default.clear();
    total_size = 0;
    total_count = 0;
  }

  for (auto const &kv : kv_scalar) {
    send_kv_scalar.push_back(kv);
    total_size += kv.key().size();
    total_size += kv.value().size();
    total_count++;
    if (total_size > FLAGS_max_restore_data_memory_size || total_count > FLAGS_max_restore_count) {
      ret = raft_engine->Write(ctx, WriteDataBuilder::BuildWrite({}, {}, send_kv_scalar, {}, {}, {}, true));
      if (ret.error_code() == EPERM) {
        DINGO_LOG(ERROR) << fmt::format(
            "[backupdata][region({})][region_type({})] write send_kv_scalar failed, status:{}", region->Id(),
            pb::common::RegionType_Name(region->Type()), ret.error_str());
        return butil::Status(pb::error::Errno::ERAFT_NOTLEADER, ret.error_str());
      }
      send_kv_scalar.clear();
      total_size = 0;
      total_count = 0;
    }
  }

  if (total_size > 0 || total_count > 0) {
    ret = raft_engine->Write(ctx, WriteDataBuilder::BuildWrite({}, {}, send_kv_scalar, {}, {}, {}, true));
    if (ret.error_code() == EPERM) {
      DINGO_LOG(ERROR) << fmt::format(
          "[backupdata][region({})][region_type({})] write send_kv_scalar failed, status:{}", region->Id(),
          pb::common::RegionType_Name(region->Type()), ret.error_str());
      return butil::Status(pb::error::Errno::ERAFT_NOTLEADER, ret.error_str());
    }
    send_kv_scalar.clear();
    total_size = 0;
    total_count = 0;
  }

  for (auto const &kv : kv_table) {
    send_kv_table.push_back(kv);
    total_size += kv.key().size();
    total_size += kv.value().size();
    total_count++;
    if (total_size > FLAGS_max_restore_data_memory_size || total_count > FLAGS_max_restore_count) {
      ret = raft_engine->Write(ctx, WriteDataBuilder::BuildWrite({}, {}, {}, send_kv_table, {}, {}, true));
      if (ret.error_code() == EPERM) {
        DINGO_LOG(ERROR) << fmt::format(
            "[backupdata][region({})][region_type({})] write send_kv_table failed, status:{}", region->Id(),
            pb::common::RegionType_Name(region->Type()), ret.error_str());
        return butil::Status(pb::error::Errno::ERAFT_NOTLEADER, ret.error_str());
      }
      send_kv_table.clear();
      total_size = 0;
      total_count = 0;
    }
  }

  if (total_size > 0 || total_count > 0) {
    ret = raft_engine->Write(ctx, WriteDataBuilder::BuildWrite({}, {}, {}, send_kv_table, {}, {}, true));
    if (ret.error_code() == EPERM) {
      DINGO_LOG(ERROR) << fmt::format("[backupdata][region({})][region_type({})] write send_kv_table failed, status:{}",
                                      region->Id(), pb::common::RegionType_Name(region->Type()), ret.error_str());
      return butil::Status(pb::error::Errno::ERAFT_NOTLEADER, ret.error_str());
    }
    send_kv_table.clear();
    total_size = 0;
    total_count = 0;
  }

  for (auto const &kv : kv_scalar_speed_up) {
    send_kv_scalar_speed_up.push_back(kv);
    total_size += kv.key().size();
    total_size += kv.value().size();
    total_count++;
    if (total_size > FLAGS_max_restore_data_memory_size || total_count > FLAGS_max_restore_count) {
      ret = raft_engine->Write(ctx, WriteDataBuilder::BuildWrite({}, {}, {}, {}, send_kv_scalar_speed_up, {}, true));
      if (ret.error_code() == EPERM) {
        DINGO_LOG(ERROR) << fmt::format(
            "[backupdata][region({})][region_type({})] write send_kv_scalar_speed_up failed, status:{}", region->Id(),
            pb::common::RegionType_Name(region->Type()), ret.error_str());
        return butil::Status(pb::error::Errno::ERAFT_NOTLEADER, ret.error_str());
      }
      send_kv_scalar_speed_up.clear();
      total_size = 0;
      total_count = 0;
    }
  }
  if (total_size > 0 || total_count > 0) {
    ret = raft_engine->Write(ctx, WriteDataBuilder::BuildWrite({}, {}, {}, {}, send_kv_scalar_speed_up, {}, true));
    if (ret.error_code() == EPERM) {
      DINGO_LOG(ERROR) << fmt::format(
          "[backupdata][region({})][region_type({})] write send_kv_scalar_speed_up cf failed, status:{}", region->Id(),
          pb::common::RegionType_Name(region->Type()), ret.error_str());
      return butil::Status(pb::error::Errno::ERAFT_NOTLEADER, ret.error_str());
    }
    send_kv_scalar_speed_up.clear();
    total_size = 0;
    total_count = 0;
  }
  return ret;
}

butil::Status TxnEngineHelper::RestoreNonTxn(std::shared_ptr<Context> ctx, store::RegionPtr region,
                                             std::shared_ptr<Engine> raft_engine,
                                             const std::vector<pb::common::KeyValue> &kv_default,
                                             const std::vector<pb::common::KeyValue> &kv_scalar,
                                             const std::vector<pb::common::KeyValue> &kv_table,
                                             const std::vector<pb::common::KeyValue> &kv_scalar_speed_up) {
  if (region->Type() == pb::common::STORE_REGION) {
    return RestoreNonTxnStore(ctx, region, raft_engine, kv_default);
  } else if (region->Type() == pb::common::INDEX_REGION) {
    return RestoreNonTxnIndex(ctx, region, raft_engine, kv_default, kv_scalar, kv_table, kv_scalar_speed_up);
  } else if (region->Type() == pb::common::DOCUMENT_REGION) {
    return RestoreNonTxnDocument(ctx, region, raft_engine, kv_default);
  } else {
    DINGO_LOG(FATAL) << fmt::format("Region type:{} not support restore.", pb::common::RegionType_Name(region->Type()));
  }
  return butil::Status();
}

butil::Status TxnEngineHelper::DoReadSstFileForTxn(std::shared_ptr<Context> ctx, store::RegionPtr region,
                                                   std::shared_ptr<Engine> raft_engine,
                                                   const pb::common::StorageBackend &storage_backend,
                                                   const pb::common::BackupDataFileValueSstMetaGroup &sst_meta_group) {
  rocksdb::Options options;
  options.env = rocksdb::Env::Default();
  if (options.env == nullptr) {
    DINGO_LOG(ERROR) << fmt::format("[backupdata][region({})][region_type({})] rocksdb options env is nullptr",
                                    region->Id(), pb::common::RegionType_Name(region->Type()));
    return butil::Status(pb::error::EINTERNAL, "Internal restore data sst file error.");
  }

  rocksdb::SstFileReader reader(options);
  std::string dir_path;
  std::string file_path;
  rocksdb::Status status;
  butil::Status butil_status;
  std::vector<pb::common::KeyValue> kv_puts_data;
  std::vector<pb::common::KeyValue> kv_puts_write;
  for (const auto &sst_meta : sst_meta_group.backup_data_file_value_sst_metas()) {
    dir_path = fmt::format("{}/{}", storage_backend.local().path(), sst_meta.dir_name());
    file_path = fmt::format("{}/{}", dir_path, sst_meta.file_name());

    status = reader.Open(file_path);
    if (BAIDU_UNLIKELY(!status.ok())) {
      DINGO_LOG(ERROR) << fmt::format("[restoredata][region({})][region_type({})] reader open file{} failed, error: {}",
                                      region->Id(), pb::common::RegionType_Name(region->Type()), file_path,
                                      status.ToString());
      return butil::Status(pb::error::EINTERNAL, "Internal open sst file failed.");
    }

    std::unique_ptr<rocksdb::Iterator> iter(reader.NewIterator(rocksdb::ReadOptions()));
    for (iter->SeekToFirst(); iter->Valid(); iter->Next()) {
      pb::common::KeyValue kv;
      kv.set_key(iter->key().data(), iter->key().size());
      kv.set_value(iter->value().data(), iter->value().size());
      if (sst_meta.cf() == Constant::kTxnDataCF) {
        kv_puts_data.emplace_back(kv);
      } else if (sst_meta.cf() == Constant::kTxnWriteCF) {
        kv_puts_write.emplace_back(kv);
      } else {
        DINGO_LOG(FATAL) << "Unsupport cf: " << sst_meta.cf();
      }
    }
  }
  if (!kv_puts_data.empty() || !kv_puts_write.empty()) {
    butil_status = RestoreTxn(ctx, region, raft_engine, kv_puts_data, kv_puts_write);
    if (BAIDU_UNLIKELY(!status.ok())) {
      DINGO_LOG(ERROR) << fmt::format(
          "[restoredata][region({})][region_type({})] RestoreTxn failed, status "
          "code: {}, "
          "message: {}",
          region->Id(), pb::common::RegionType_Name(region->Type()), butil_status.error_code(),
          butil_status.error_str());
      return butil::Status(pb::error::EINTERNAL, "Internal restore sst file error.");
    }

    kv_puts_data.clear();
    kv_puts_write.clear();
  }

  DINGO_LOG(INFO) << fmt::format("[restoredata][region({})][region_type({})] rebuild sst done.", region->Id(),
                                 pb::common::RegionType_Name(region->Type()));
  return butil::Status();
}

butil::Status TxnEngineHelper::DoReadSstFileForNonTxn(
    std::shared_ptr<Context> ctx, store::RegionPtr region, std::shared_ptr<Engine> raft_engine,
    const pb::common::StorageBackend &storage_backend,
    const pb::common::BackupDataFileValueSstMetaGroup &sst_meta_group) {
  rocksdb::Options options;
  options.env = rocksdb::Env::Default();
  if (options.env == nullptr) {
    DINGO_LOG(ERROR) << fmt::format("[backupdata][region({})][region_type({})] rocksdb options env is nullptr",
                                    region->Id(), pb::common::RegionType_Name(region->Type()));
    return butil::Status(pb::error::EINTERNAL, "Internal restore data sst file error.");
  }

  rocksdb::SstFileReader reader(options);
  std::string dir_path;
  std::string file_path;
  rocksdb::Status status;
  butil::Status butil_status;

  std::vector<pb::common::KeyValue> kv_default;
  std::vector<pb::common::KeyValue> kv_scalar;
  std::vector<pb::common::KeyValue> kv_table;
  std::vector<pb::common::KeyValue> kv_scalar_speed_up;

  for (const auto &sst_meta : sst_meta_group.backup_data_file_value_sst_metas()) {
    dir_path = fmt::format("{}/{}", storage_backend.local().path(), sst_meta.dir_name());
    file_path = fmt::format("{}/{}", dir_path, sst_meta.file_name());

    status = reader.Open(file_path);
    if (BAIDU_UNLIKELY(!status.ok())) {
      DINGO_LOG(ERROR) << fmt::format("[restoredata][region({})][region_type({})] reader open file{} failed, error: {}",
                                      region->Id(), pb::common::RegionType_Name(region->Type()), file_path,
                                      status.ToString());
      return butil::Status(pb::error::EINTERNAL, "Internal open sst file failed.");
    }

    std::unique_ptr<rocksdb::Iterator> iter(reader.NewIterator(rocksdb::ReadOptions()));
    for (iter->SeekToFirst(); iter->Valid(); iter->Next()) {
      pb::common::KeyValue kv;
      kv.set_key(iter->key().data(), iter->key().size());
      kv.set_value(iter->value().data(), iter->value().size());
      if (sst_meta.cf() == Constant::kVectorDataCF || sst_meta.cf() == Constant::kStoreDataCF) {
        kv_default.emplace_back(kv);
      } else if (sst_meta.cf() == Constant::kVectorScalarCF) {
        kv_scalar.emplace_back(kv);
      } else if (sst_meta.cf() == Constant::kVectorTableCF) {
        kv_table.emplace_back(kv);
      } else if (sst_meta.cf() == Constant::kVectorScalarKeySpeedUpCF) {
        kv_scalar_speed_up.emplace_back(kv);
      } else {
        DINGO_LOG(FATAL) << "Unsupport cf: " << sst_meta.cf();
      }
    }
  }

  // vector index must handle kv_default, kv_scalar, kv_table, and kv_scalar_speed_up simultaneously.
  if (!kv_default.empty() || !kv_scalar.empty() || !kv_table.empty() || !kv_scalar_speed_up.empty()) {
    butil_status = RestoreNonTxn(ctx, region, raft_engine, kv_default, kv_scalar, kv_table, kv_scalar_speed_up);
    if (BAIDU_UNLIKELY(!status.ok())) {
      DINGO_LOG(ERROR) << fmt::format(
          "[restoredata] RestoreNontxn failed,  status code: {}, "
          "message: {}",
          butil_status.error_code(), butil_status.error_str());
      return butil::Status(pb::error::EINTERNAL, "Internal restore sst file error.");
    }

    kv_default.clear();
    kv_scalar.clear();
    kv_table.clear();
    kv_scalar_speed_up.clear();
  }

  DINGO_LOG(INFO) << fmt::format("[restoredata][region({})][region_type({})] rebuild sst done.", region->Id(),
                                 pb::common::RegionType_Name(region->Type()));
  return butil::Status();
}

butil::Status TxnEngineHelper::ReadSstFile(std::shared_ptr<Context> ctx, store::RegionPtr region,
                                           std::shared_ptr<Engine> raft_engine,
                                           const pb::common::StorageBackend &storage_backend,
                                           const pb::common::BackupDataFileValueSstMetaGroup &sst_meta_group) {
  bool is_txn = region->IsTxn();
  // std::string region_type_name;
  if (is_txn) {
    return DoReadSstFileForTxn(ctx, region, raft_engine, storage_backend, sst_meta_group);
  }
  return DoReadSstFileForNonTxn(ctx, region, raft_engine, storage_backend, sst_meta_group);
}

butil::Status TxnEngineHelper::RestoreMeta(std::shared_ptr<Context> ctx, std::shared_ptr<Engine> raft_engine,
                                           store::RegionPtr region, std::string backup_ts, int64_t backup_tso,
                                           const pb::common::StorageBackend &storage_backend,
                                           const dingodb::pb::common::BackupDataFileValueSstMetaGroup &sst_metas) {
  DINGO_LOG_IF(INFO, FLAGS_dingo_log_switch_backup_detail) << fmt::format(
      "[restoredata][region({})] restore meta. backup_ts : {}  backup_tso : {} "
      "storage_backend : {} sst_metas_size : {}",
      ctx->RegionId(), backup_ts, backup_tso, storage_backend.DebugString(), sst_metas.DebugString());

  return ReadSstFile(ctx, region, raft_engine, storage_backend, sst_metas);
}

butil::Status TxnEngineHelper::RestoreData(std::shared_ptr<Context> ctx, std::shared_ptr<Engine> raft_engine,
                                           store::RegionPtr region, std::string backup_ts, int64_t backup_tso,
                                           const pb::common::StorageBackend &storage_backend,
                                           const dingodb::pb::common::BackupDataFileValueSstMetaGroup &sst_metas) {
  butil::Status status;

  DINGO_LOG_IF(INFO, FLAGS_dingo_log_switch_backup_detail) << fmt::format(
      "[restoredata][region({})] restore data. backup_ts : {}  backup_tso : {} "
      "storage_backend : {} sst_metas_size : {}",
      ctx->RegionId(), backup_ts, backup_tso, storage_backend.DebugString(), sst_metas.DebugString());

  return ReadSstFile(ctx, region, raft_engine, storage_backend, sst_metas);
}

}  // namespace dingodb
