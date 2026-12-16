// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.  See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership.  The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License.  You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied.  See the License for the
// specific language governing permissions and limitations
// under the License.

#include "runtime/query-credentials.h"

#include <limits>
#include <mutex>

#include "common/logging.h"
#include "common/status-serialization.h"
#include "kudu/rpc/rpc_controller.h"
#include "rpc/sidecar-util.h"
#include "runtime/descriptors.h"
#include "runtime/exec-env.h"
#include "runtime/query-state.h"
#include "util/debug-util.h"
#include "util/kudu-status-util.h"
#include "util/uid-util.h"

#include "gen-cpp/Frontend_types.h"
#include "gen-cpp/control_service.pb.h"
#include "gen-cpp/control_service.proxy.h"

#include "common/names.h"

using kudu::MonoDelta;
using kudu::rpc::RpcController;

DECLARE_int32(backend_client_rpc_timeout_ms);

namespace impala {

namespace {

/// Expiry used for ordering: a credential that never expires sorts after all others.
int64_t EffectiveExpiry(const CredentialEntry& e) {
  return e.expiry_ms == 0 ? std::numeric_limits<int64_t>::max()
                          : static_cast<int64_t>(e.expiry_ms);
}

/// True when 'prefix' covers 'path': 'path' starts with 'prefix' and the match ends on
/// a path-component boundary, so "s3a://b/db/tbl" covers "s3a://b/db/tbl/f.parquet" but
/// not "s3a://b/db/tbl_backup/f.parquet".
bool PrefixCoversPath(const string& prefix, const string& path) {
  if (prefix.empty() || path.size() < prefix.size()) return false;
  if (path.compare(0, prefix.size(), prefix) != 0) return false;
  return path.size() == prefix.size() || prefix.back() == '/'
      || path[prefix.size()] == '/';
}

} // namespace

Status QueryCredentials::RegisterVendedCredential(const string& table_db,
    const string& table_name, const CredentialEntry& cred) {
  auto owned = std::make_shared<CredentialEntry>(cred);
  owned->table_db = table_db;
  owned->table_name = table_name;
  CredentialEntryPtr entry = std::move(owned);
  {
    lock_guard<mutex> l(lock_);
    EntrySet& entries = tables_[TableKey{table_db, table_name}];
    auto it = entries.find(cred.prefix);
    if (it != entries.end()) {
      // Keep whichever credential lives longer.
      if (EffectiveExpiry(**it) >= EffectiveExpiry(cred)) return Status::OK();
      entries.erase(it);
      num_entries_.fetch_sub(1, std::memory_order_acq_rel);
    }
    entries.insert(entry);
    num_entries_.fetch_add(1, std::memory_order_acq_rel);
  }
  VLOG(1) << "Registered vended credential: table=" << table_db << "." << table_name
          << " prefix='" << cred.prefix << "' expiry_ms=" << cred.expiry_ms;
  return Status::OK();
}

Status QueryCredentials::RegisterTableCredentials(const HdfsTableDescriptor& table) {
  for (const CredentialEntry& cred : table.StorageCredentials()) {
    RETURN_IF_ERROR(RegisterVendedCredential(table.database(), table.name(), cred));
  }
  return Status::OK();
}

bool QueryCredentials::PrefixCovers(const string& prefix, const string& path) {
  return PrefixCoversPath(prefix, path);
}

CredentialEntryPtr QueryCredentials::FindBestMatchLocked(const string& path) {
  CredentialEntryPtr best;
  size_t best_len = 0;
  for (const auto& [key, entries] : tables_) {
    // Entries are sorted by prefix descending: the first hit is this table's longest.
    for (const CredentialEntryPtr& e : entries) {
      if (!PrefixCoversPath(e->prefix, path)) continue;
      if (e->prefix.size() > best_len) {
        best = e;
        best_len = e->prefix.size();
      }
      break;
    }
  }
  return best;
}

CredentialEntryPtr QueryCredentials::FindCredential(const string& path, QueryState* qs) {
  DCHECK(qs != nullptr);
  if (empty()) return nullptr;
  lock_guard<mutex> l(lock_);
  return FindBestMatchLocked(path);
}

Status QueryCredentials::FetchFromCoordinator(const TUniqueId& query_id,
    const string& table_db, const string& table_name,
    vector<TCredential>* credentials) {
  DCHECK(credentials != nullptr);
  credentials->clear();
  ExecEnv* exec_env = ExecEnv::GetInstance();
  if (exec_env == nullptr || exec_env->query_exec_mgr() == nullptr) {
    return Status("Vended credentials can only be refreshed by an impalad.");
  }
  // Holds the query state, and with it the coordinator proxy, for the RPC.
  QueryState::ScopedRef qs(query_id);
  if (qs.get() == nullptr || qs->coord_proxy() == nullptr) {
    return Status(Substitute("Cannot refresh the vended credentials of table $0.$1: "
        "query $2 is not running on this backend.", table_db, table_name,
        PrintId(query_id)));
  }
  FetchCredentialsRequestPB request;
  TUniqueIdToUniqueIdPB(query_id, request.mutable_query_id());
  request.set_table_db(table_db);
  request.set_table_name(table_name);
  FetchCredentialsResponsePB response;
  RpcController controller;
  controller.set_timeout(
      MonoDelta::FromMilliseconds(FLAGS_backend_client_rpc_timeout_ms));
  RETURN_IF_ERROR(FromKuduStatus(
      qs->coord_proxy()->FetchCredentials(request, &response, &controller),
      "FetchCredentials() RPC to the coordinator failed"));
  RETURN_IF_ERROR(StatusFromProto(response.status()));
  if (!response.has_thrift_credential_sidecar_idx()) return Status::OK();
  TFetchCredentialsResponse fe_response;
  RETURN_IF_ERROR(GetSidecar(
      response.thrift_credential_sidecar_idx(), &controller, &fe_response));
  *credentials = std::move(fe_response.credentials);
  VLOG(1) << "Fetched " << credentials->size() << " vended credential(s) of table "
          << table_db << "." << table_name << " for query " << PrintId(query_id);
  return Status::OK();
}

} // namespace impala
