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

#include "runtime/hdfs-fs-cache.h"

#include <map>
#include <mutex>
#include <string>
#include <vector>

#include <gutil/strings/substitute.h>

#include "common/logging.h"
#include "runtime/descriptors.h"
#include "runtime/exec-env.h"
#include "runtime/io/disk-io-mgr.h"
#include "runtime/query-credentials.h"
#include "runtime/query-state.h"
#include "runtime/s3-conn-credentials.h"
#include "util/container-util.h"
#include "util/debug-util.h"
#include "util/error-util.h"
#include "util/hash-util.h"
#include "util/hdfs-util.h"
#include "util/test-info.h"
#include "util/time.h"

#include "gen-cpp/CatalogObjects_types.h"

#include "common/names.h"

using namespace strings;

namespace impala {

scoped_ptr<HdfsFsCache> HdfsFsCache::instance_;

namespace {

// A deterministic identity string for a set of config properties. The map is
// key-sorted so the result is order-independent. Returns "" for a null/empty set.
string PropsIdentity(const map<string, string>* props) {
  if (props == nullptr || props->empty()) return "";
  string id;
  for (const auto& kv : *props) {
    id += kv.first;
    id += '=';
    id += kv.second;
    id += '\n';
  }
  return id;
}

// The cache key suffix for a connection built with 'cred': its prefix plus a digest of
// its key material, so that a rotated credential for the same prefix maps to a new
// connection while no secret is embedded in the key. Not used for a connection that
// refreshes its credential: that one can switch to a newer credential, so it is keyed
// without the key material and shared, see RefreshingCredentialKey().
string CredentialKey(const CredentialEntry& cred) {
  const string material = PropsIdentity(&cred.config);
  const uint64_t digest = HashUtil::FastHash64(material.data(), material.size(), 0);
  return cred.prefix + '\0' + std::to_string(digest);
}

// The S3A credentials provider the frontend sets for vended S3 session credentials. It
// serves them as they are, unless its config has the keys AddRefreshKeys() adds.
const string S3A_CREDENTIALS_PROVIDER_KEY = "fs.s3a.aws.credentials.provider";
const string VENDED_CREDENTIALS_PROVIDER =
    "org.apache.impala.catalog.iceberg.aws.VendedS3CredentialsProvider";
// Config keys of VendedS3CredentialsProvider; keep them in sync with it.
const string VENDED_CONF_PREFIX = "impala.vended-credentials.";

// True when the connection for 'cred' should refresh the credential: it is an expiring
// S3 session credential, served by VendedS3CredentialsProvider, of a table whose catalog
// vended a refresh endpoint (the frontend marks those as refreshable).
bool UseRefreshingProvider(const CredentialEntry& cred) {
  if (cred.expiry_ms == 0 || cred.table_db.empty()) return false;
  auto provider = cred.config.find(S3A_CREDENTIALS_PROVIDER_KEY);
  if (provider == cred.config.end() || provider->second != VENDED_CREDENTIALS_PROVIDER) {
    return false;
  }
  auto refreshable = cred.config.find(VENDED_CONF_PREFIX + "refreshable");
  return refreshable != cred.config.end() && refreshable->second == "true";
}

// The cache key suffix for a connection that refreshes its credential: the catalog, the
// table and the prefix, without the key material or a query, so that every query that
// reads the prefix shares the connection whichever credential it was planned with (see
// the class comment). The catalog, which the frontend sets in the credential's config,
// keeps apart the same-named tables of different catalogs.
string RefreshingCredentialKey(const CredentialEntry& cred) {
  auto catalog = cred.config.find(VENDED_CONF_PREFIX + "catalog");
  return "refreshing" + string(1, '\0')
      + (catalog == cred.config.end() ? string() : catalog->second) + '\0'
      + cred.table_db + '.' + cred.table_name + '\0' + cred.prefix;
}

// Returns the config of 'cred' plus what its VendedS3CredentialsProvider needs to
// refresh the credential through FetchVendedCredentials() with 'connection_id'. The
// provider is created once per connection, serves the vended key material and replaces
// it shortly before it expires, so a connection outlives its first credential.
map<string, string> AddRefreshKeys(
    const CredentialEntry& cred, const string& connection_id) {
  map<string, string> props = cred.config;
  props[VENDED_CONF_PREFIX + "connection-id"] = connection_id;
  props[VENDED_CONF_PREFIX + "table-db"] = cred.table_db;
  props[VENDED_CONF_PREFIX + "table-name"] = cred.table_name;
  props[VENDED_CONF_PREFIX + "prefix"] = cred.prefix;
  props[VENDED_CONF_PREFIX + "expires-at-ms"] = std::to_string(cred.expiry_ms);
  return props;
}

// A vended connection that no query asked for in this long is closed (once no query
// holds it), even if its credential has not expired.
constexpr int64_t IDLE_VENDED_CONN_TIMEOUT_MS = 60 * 60 * 1000;

} // namespace

TCredential CredentialEntryToThrift(const CredentialEntry& cred) {
  TCredential result;
  result.__set_prefix(cred.prefix);
  result.__set_config(cred.config);
  if (cred.expiry_ms != 0) result.__set_expires_at_ms(cred.expiry_ms);
  return result;
}

string HdfsFsCache::BuildCacheKey(const string& namenode, const string& credential_key,
    const map<string, string>* options) {
  string cache_key = namenode;
  if (!credential_key.empty()) cache_key += '\0' + credential_key;
  const string options_id = PropsIdentity(options);
  if (!options_id.empty()) cache_key += '\0' + options_id;
  return cache_key;
}

Status HdfsFsCache::Init() {
  DCHECK(HdfsFsCache::instance_.get() == NULL);
  HdfsFsCache::instance_.reset(new HdfsFsCache());
  return Status::OK();
}

hdfsFS HdfsFsCache::Connect(const string& namenode, const map<string, string>* cred_props,
    const map<string, string>* options) {
  hdfsBuilder* hdfs_builder = hdfsNewBuilder();
  hdfsBuilderSetNameNode(hdfs_builder, namenode.c_str());
  if (cred_props != nullptr || options != nullptr) {
    // Use a new instance of the filesystem object to be sure that it picks up the
    // configuration changes we're going to make. Without this call, a cached
    // filesystem object is used which is unaffected by calls to
    // hdfsBuilderConfSetStr(). This is unexpected behavior in the HDFS API, but is
    // unlikely to change.
    hdfsBuilderSetForceNewInstance(hdfs_builder);
    if (cred_props != nullptr) {
      for (const auto& kv : *cred_props) {
        hdfsBuilderConfSetStr(hdfs_builder, kv.first.c_str(), kv.second.c_str());
      }
    }
    if (options != nullptr) {
      for (const auto& kv : *options) {
        hdfsBuilderConfSetStr(hdfs_builder, kv.first.c_str(), kv.second.c_str());
      }
    }
  }
  return hdfsBuilderConnect(hdfs_builder);
}

Status HdfsFsCache::GetConnection(const string& path, hdfsFS* fs,
    HdfsFsMap* local_cache, const map<string, string>* options, QueryState* qs) {
  string err;
  const string& namenode = GetNameNodeFromPath(path, &err);
  if (!err.empty()) return Status(err);
  DCHECK(!namenode.empty());

  // Resolve the credential properties for this connection (see the header). 'entry'
  // keeps the vended credential alive while its config is applied below.
  string credential_key;
  CredentialEntryPtr entry;
  const map<string, string>* cred_props = nullptr;
  // Set for a connection that refreshes its credential, see AddRefreshKeys(): it
  // is shared by every query that reads its prefix (see the class comment).
  map<string, string> refreshing_props;
  bool refreshing = false;
  if (qs != nullptr && !qs->query_credentials()->empty()) {
    entry = qs->query_credentials()->FindCredential(path, qs);
    if (entry != nullptr) {
      refreshing = UseRefreshingProvider(*entry);
      cred_props = &entry->config;
      credential_key =
          refreshing ? RefreshingCredentialKey(*entry) : CredentialKey(*entry);
    }
  }
  if (cred_props == nullptr) {
    const map<string, string>& global = S3ConnCredentials::Get();
    if (!global.empty()) cred_props = &global;
  }
  if (options != nullptr && options->empty()) options = nullptr;
  // Without a vended credential and options the key is the namenode itself, which is
  // the case for nearly every call, so do not build a copy of it.
  const string extended_key = credential_key.empty() && options == nullptr ?
      string() : BuildCacheKey(namenode, credential_key, options);
  const string& cache_key = extended_key.empty() ? namenode : extended_key;
  // How the provider of a refreshing connection identifies it to
  // FetchVendedCredentials(). The cache key itself holds NUL bytes.
  const string connection_id = refreshing ? Substitute("$0",
      HashUtil::FastHash64(cache_key.data(), cache_key.size(), 0)) : string();
  if (refreshing) {
    refreshing_props = AddRefreshKeys(*entry, connection_id);
    cred_props = &refreshing_props;
  }

  // First, check the local cache to avoid taking the global lock.
  if (local_cache != nullptr) {
    HdfsFsMap::iterator local_iter = local_cache->find(cache_key);
    if (local_iter != local_cache->end()) {
      *fs = local_iter->second;
      return Status::OK();
    }
  }

  // Otherwise, check the global cache. If the connection is missing and nobody else is
  // building it, claim the build and do it below without holding the lock: connecting
  // goes through JNI and may be slow (e.g. S3A client setup), and it must not block
  // lookups of unrelated connections.
  *fs = nullptr;
  vector<hdfsFS> to_disconnect;
  {
    unique_lock<mutex> l(lock_);
    while (true) {
      HdfsFsMap::iterator i = fs_map_.find(cache_key);
      if (i != fs_map_.end()) {
        *fs = i->second;
        break;
      }
      if (in_flight_.insert(cache_key).second) break;
      // Another thread is building this connection; wait for it and re-check.
      build_done_.wait(l);
    }
    if (*fs != nullptr && entry != nullptr) {
      VendedConnection& conn = vended_conns_[cache_key];
      conn.last_used_ms = UnixMillis();
      conn.queries.insert(qs->query_id());
      // A later query may bring a credential that expires later: the connection's
      // provider gets it on its next refresh, without asking a coordinator.
      if (refreshing) OfferCredentialLocked(&conn, entry);
    }
  }

  if (*fs == nullptr) {
    hdfsFS new_fs = Connect(namenode, cred_props, options);
    // The error state is thread-local and must be read before anything else runs.
    Status status;
    if (new_fs == nullptr) {
      status = Status(GetHdfsErrorMsg("Failed to connect to FS: ", namenode));
    }
    {
      lock_guard<mutex> l(lock_);
      in_flight_.erase(cache_key);
      build_done_.notify_all();
      if (new_fs != nullptr) {
        VLOG(1) << "Built hdfsFS for namenode '" << namenode << "' credential_prefix='"
                << (entry != nullptr ? entry->prefix : "")
                << "' num_options=" << (options != nullptr ? options->size() : 0);
        fs_map_.insert(make_pair(cache_key, new_fs));
        if (entry != nullptr) {
          VendedConnection& conn = vended_conns_[cache_key];
          conn.prefix = entry->prefix;
          conn.expiry_ms = entry->expiry_ms;
          if (refreshing) {
            conn.connection_id = connection_id;
            conn.credential = entry;
            refreshing_conns_[connection_id] = cache_key;
          }
          conn.last_used_ms = UnixMillis();
          conn.queries.insert(qs->query_id());
          // The cache only grows here, so sweeping on insert bounds it.
          EvictStaleVendedConnectionsLocked(&to_disconnect);
        }
      }
    }
    DisconnectVendedConnections(to_disconnect);
    RETURN_IF_ERROR(status);
    *fs = new_fs;
  }
  DCHECK(*fs != NULL);
  // Populate the local cache for the next lookup.
  if (local_cache != nullptr) {
    local_cache->insert(make_pair(cache_key, *fs));
  }
  return Status::OK();
}

void HdfsFsCache::ReleaseQueryConnections(const TUniqueId& query_id) {
  vector<hdfsFS> to_disconnect;
  {
    lock_guard<mutex> l(lock_);
    bool released = false;
    for (auto& kv : vended_conns_) released |= kv.second.queries.erase(query_id) > 0;
    if (released) EvictStaleVendedConnectionsLocked(&to_disconnect);
  }
  DisconnectVendedConnections(to_disconnect);
}

void HdfsFsCache::DisconnectVendedConnections(const vector<hdfsFS>& conns) {
  if (conns.empty()) return;
  // Not available in some backend tests.
  io::DiskIoMgr* io_mgr = ExecEnv::GetInstance() == nullptr ?
      nullptr : ExecEnv::GetInstance()->disk_io_mgr();
  for (hdfsFS conn : conns) {
    // The file handle cache keeps the handles that the queries opened on the connection
    // (it keys them by connection, so no other query got them). Close them first: they
    // must not outlive the connection, and nobody can ask for them anymore.
    const size_t num_handles_in_use =
        io_mgr == nullptr ? 0 : io_mgr->CloseCachedHdfsFileHandles(conn);
    if (UNLIKELY(num_handles_in_use > 0)) {
      // Not expected: the queries that used the connection are done with their I/O. Leave
      // the connection open, like the connections of the other filesystems, rather than
      // closing it under a reader. It is not in the cache anymore, so its handles are not
      // reused and age out of the file handle cache.
      LOG(WARNING) << "Not disconnecting the hdfsFS of a vended credential: "
                   << num_handles_in_use << " of its file handles are in use.";
      continue;
    }
    hdfsDisconnect(conn);
  }
}

void HdfsFsCache::EvictStaleVendedConnectionsLocked(vector<hdfsFS>* to_disconnect) {
  const int64_t now_ms = UnixMillis();
  for (auto it = vended_conns_.begin(); it != vended_conns_.end();) {
    const VendedConnection& conn = it->second;
    const bool expired =
        conn.expiry_ms != 0 && static_cast<int64_t>(conn.expiry_ms) <= now_ms;
    const bool idle = conn.last_used_ms + IDLE_VENDED_CONN_TIMEOUT_MS <= now_ms;
    if (!(expired || idle) || !conn.queries.empty()) {
      ++it;
      continue;
    }
    HdfsFsMap::iterator fs_it = fs_map_.find(it->first);
    DCHECK(fs_it != fs_map_.end());
    if (fs_it != fs_map_.end()) {
      // The connection is a private instance (see Connect()), so closing it cannot
      // affect any other connection, and no query holds it anymore.
      VLOG(1) << "Dropping hdfsFS of " << (expired ? "expired" : "idle")
              << " vended credential for prefix '" << conn.prefix << "'";
      to_disconnect->push_back(fs_it->second);
      fs_map_.erase(fs_it);
    }
    if (!conn.connection_id.empty()) refreshing_conns_.erase(conn.connection_id);
    it = vended_conns_.erase(it);
  }
}

void HdfsFsCache::OfferCredentialLocked(
    VendedConnection* conn, const CredentialEntryPtr& cred) {
  if (cred == nullptr) return;
  if (conn->credential != nullptr && cred->expiry_ms <= conn->credential->expiry_ms) {
    return;
  }
  conn->credential = cred;
  conn->expiry_ms = cred->expiry_ms;
}

Status HdfsFsCache::FetchVendedCredentials(const string& connection_id,
    int64_t current_expiry_ms, vector<TCredential>* credentials) {
  DCHECK(credentials != nullptr);
  credentials->clear();
  string cache_key;
  CredentialEntryPtr newest;
  vector<TUniqueId> queries;
  {
    lock_guard<mutex> l(lock_);
    auto id_it = refreshing_conns_.find(connection_id);
    if (id_it == refreshing_conns_.end()) {
      return Status(Substitute("The connection $0 of a vended credential is closed.",
          connection_id));
    }
    cache_key = id_it->second;
    auto conn_it = vended_conns_.find(cache_key);
    DCHECK(conn_it != vended_conns_.end());
    if (conn_it == vended_conns_.end()) return Status("Unknown vended connection.");
    newest = conn_it->second.credential;
    queries.assign(conn_it->second.queries.begin(), conn_it->second.queries.end());
  }
  DCHECK(newest != nullptr);
  // A query brought a credential that expires later than the provider's.
  if (static_cast<int64_t>(newest->expiry_ms) > current_expiry_ms) {
    credentials->push_back(CredentialEntryToThrift(*newest));
    return Status::OK();
  }
  // Otherwise ask the coordinator of a query that reads the prefix. Any of them will do:
  // each one references the table. A query that ended in the meantime is skipped.
  Status status = Status(Substitute("No running query reads '$0' to refresh its "
      "vended credential through.", newest->prefix));
  for (const TUniqueId& query_id : queries) {
    vector<TCredential> fetched;
    status = QueryCredentials::FetchFromCoordinator(
        query_id, newest->table_db, newest->table_name, &fetched);
    if (!status.ok()) continue;
    // Keep the newest credential for the connection's prefix for the next refresh.
    CredentialEntryPtr best;
    for (const TCredential& tcred : fetched) {
      if (!QueryCredentials::PrefixCovers(tcred.prefix, newest->prefix)) continue;
      if (best != nullptr && tcred.prefix.size() <= best->prefix.size()) continue;
      auto e = std::make_shared<CredentialEntry>(CredentialEntryFromThrift(tcred));
      e->table_db = newest->table_db;
      e->table_name = newest->table_name;
      best = std::move(e);
    }
    if (best != nullptr) {
      lock_guard<mutex> l(lock_);
      auto conn_it = vended_conns_.find(cache_key);
      if (conn_it != vended_conns_.end()) OfferCredentialLocked(&conn_it->second, best);
    }
    *credentials = std::move(fetched);
    return Status::OK();
  }
  return status;
}

Status HdfsFsCache::GetLocalConnection(hdfsFS* fs) {
  return GetConnection("file:///", fs);
}

string HdfsFsCache::GetNameNodeFromPath(const string& path, string* err) {
  string namenode;
  const string local_fs("file:/");
  size_t n = path.find("://");

  err->clear();
  if (n == string::npos) {
    if (path.compare(0, local_fs.length(), local_fs) == 0) {
      // Hadoop Path routines strip out consecutive /'s, so recognize 'file:/blah'.
      namenode = "file:///";
    } else {
      // Path is not qualified, so use the default FS.
      namenode = "default";
    }
  } else if (n == 0) {
    *err = Substitute("Path missing scheme: $0", path);
  } else {
    // Path is qualified, i.e. "scheme://authority/path/to/file".  Extract
    // "scheme://authority/".
    n = path.find('/', n + 3);
    if (n == string::npos) {
      *err = Substitute("Path missing '/' after authority: $0", path);
    } else {
      // Include the trailing '/' for local filesystem case, i.e. "file:///".
      namenode = path.substr(0, n + 1);
    }
  }
  return namenode;
}

}
