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

package org.apache.impala.catalog.iceberg.aws;

import com.google.common.annotations.VisibleForTesting;
import com.google.common.base.Preconditions;
import com.google.common.base.Strings;

import java.io.IOException;
import java.net.URI;
import java.time.Instant;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.function.LongSupplier;

import org.apache.hadoop.conf.Configuration;
import org.apache.impala.common.InternalException;
import org.apache.impala.service.FeSupport;
import org.apache.impala.thrift.TCredential;
import org.apache.impala.thrift.TErrorCode;
import org.apache.impala.thrift.TFetchVendedCredentialsParams;
import org.apache.impala.thrift.TFetchVendedCredentialsResult;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import software.amazon.awssdk.auth.credentials.AwsBasicCredentials;
import software.amazon.awssdk.auth.credentials.AwsCredentials;
import software.amazon.awssdk.auth.credentials.AwsCredentialsProvider;
import software.amazon.awssdk.auth.credentials.AwsSessionCredentials;
import software.amazon.awssdk.core.exception.SdkClientException;
import software.amazon.awssdk.utils.SdkAutoCloseable;
import software.amazon.awssdk.utils.cache.CachedSupplier;
import software.amazon.awssdk.utils.cache.NonBlocking;
import software.amazon.awssdk.utils.cache.RefreshResult;

/**
 * An S3A credentials provider that serves an S3 session credential vended by an Iceberg
 * REST catalog and replaces it before it expires, so that an S3A connection keeps working
 * past the expiry of the credential it was built with.
 *
 * The frontend sets this class as fs.s3a.aws.credentials.provider of every vended S3
 * session credential (CredentialScheme), next to the vended key material in the usual
 * fs.s3a.* keys. By default the provider serves that key material as it is, like
 * TemporaryAWSCredentialsProvider: in the frontend's own FileIOs, and on connections that
 * cannot be refreshed. For an expiring credential of a table whose catalog vended a
 * refresh endpoint, which the frontend marks with {@link #REFRESHABLE} in the plan, the
 * backend (HdfsFsCache) adds the keys under {@link #CONF_PREFIX} that make the provider
 * refresh it: the connection's id, the table, the storage prefix and the expiry. Such a
 * connection is shared by every query that reads the prefix.
 *
 * A refreshing provider starts with the key material it was built with. Shortly before it
 * expires (see {@link #refreshAtMs}) the provider
 * asks the backend for a credential that expires later, through
 * FeSupport.NativeFetchVendedCredentials() (HdfsFsCache::FetchVendedCredentials()). The
 * backend returns the newest one a query brought to the connection, without a network
 * call, or else gets the table's credentials from the coordinator of a query that uses
 * the connection, which gets them from the table's catalog.
 *
 * The refresh runs in the background, so requests keep using the old credential until
 * the new one is there. When a refresh fails the old credential is kept and the refresh
 * retried, until the old credential expires; from then on, requests fail with the cause.
 */
public class VendedS3CredentialsProvider
    implements AwsCredentialsProvider, SdkAutoCloseable {
  private static final Logger LOG =
      LoggerFactory.getLogger(VendedS3CredentialsProvider.class);

  // The config keys set by the backend (see AddRefreshKeys() in hdfs-fs-cache.cc), except
  // CATALOG and REFRESHABLE, which the frontend sets; keep them in sync with it.
  public static final String CONF_PREFIX = "impala.vended-credentials.";
  public static final String CONNECTION_ID = CONF_PREFIX + "connection-id";
  // The catalog that vended the credential, set by the frontend for every vended
  // credential in a plan (FeIcebergTable). Not read by the provider: the backend keys a
  // refreshing connection by it, since tables of different catalogs can have the same
  // name (see RefreshingCredentialKey() in hdfs-fs-cache.cc).
  public static final String CATALOG = CONF_PREFIX + "catalog";
  // Set by the frontend to "true" for the vended credentials in a plan of a table whose
  // catalog vended a refresh endpoint (FeIcebergTable). Not read by the provider: the
  // backend only refreshes such credentials.
  public static final String REFRESHABLE = CONF_PREFIX + "refreshable";
  public static final String TABLE_DB = CONF_PREFIX + "table-db";
  public static final String TABLE_NAME = CONF_PREFIX + "table-name";
  public static final String PREFIX = CONF_PREFIX + "prefix";
  public static final String EXPIRES_AT_MS = CONF_PREFIX + "expires-at-ms";

  // The S3A keys of the key material, as the frontend translates a vended credential.
  static final String ACCESS_KEY = "fs.s3a.access.key";
  static final String SECRET_KEY = "fs.s3a.secret.key";
  static final String SESSION_TOKEN = "fs.s3a.session.token";

  // A credential is refreshed this long before it expires, or halfway through its
  // remaining lifetime when it has less than twice this left when it is obtained. Like
  // Iceberg's VendedCredentialsProvider, which refreshes 5 minutes before the expiry.
  @VisibleForTesting
  static final long MAX_REFRESH_AHEAD_MS = 5 * 60 * 1000L;
  // A failed or fruitless refresh (no newer credential) is retried after this long.
  @VisibleForTesting
  static final long RETRY_INTERVAL_MS = 30 * 1000L;

  /** Fetches the current credentials of the table. Replaced in tests. */
  @VisibleForTesting
  interface Fetcher {
    List<TCredential> fetch(TFetchVendedCredentialsParams params) throws IOException;
  }

  /**
   * A credential and the times the provider obtained it and it expires at (epoch ms).
   * 'expiresAtMs' is Long.MAX_VALUE when the credential does not expire.
   */
  @VisibleForTesting
  record TimedCredential(AwsCredentials credentials, long obtainedAtMs,
      long expiresAtMs) {}

  // The connection's id, table and prefix. Null for a static provider.
  private final String connectionId_;
  private final String table_;
  private final String prefix_;
  // Null for a static provider.
  private final Fetcher fetcher_;
  private final LongSupplier clock_;
  // Null for a static provider.
  private final CachedSupplier<AwsCredentials> supplier_;
  // The latest credential, written only by refresh(), which CachedSupplier serializes.
  private volatile TimedCredential current_;

  /**
   * Called by S3A (S3AUtils.getInstanceFromReflection()) for each connection. Refreshes
   * the credential when the backend set the connection up for it (CONNECTION_ID), and
   * serves the vended key material as it is otherwise.
   */
  public VendedS3CredentialsProvider(URI uri, Configuration conf) {
    this(conf, conf.getTrimmed(CONNECTION_ID) == null ? null
            : VendedS3CredentialsProvider::fetchFromBackend,
        System::currentTimeMillis, /*background=*/true);
  }

  /** A static provider when 'fetcher' is null, a refreshing one otherwise. */
  @VisibleForTesting
  VendedS3CredentialsProvider(Configuration conf, Fetcher fetcher, LongSupplier clock,
      boolean background) {
    fetcher_ = fetcher;
    clock_ = clock;
    AwsCredentials initial = toAwsCredentials(conf.get(ACCESS_KEY),
        conf.get(SECRET_KEY), conf.get(SESSION_TOKEN));
    Preconditions.checkArgument(initial != null, "No vended key material");
    if (fetcher == null) {
      connectionId_ = null;
      table_ = null;
      prefix_ = null;
      current_ = new TimedCredential(initial, clock_.getAsLong(), Long.MAX_VALUE);
      supplier_ = null;
      return;
    }
    connectionId_ = required(conf, CONNECTION_ID);
    table_ = required(conf, TABLE_DB) + "." + required(conf, TABLE_NAME);
    prefix_ = required(conf, PREFIX);
    current_ = new TimedCredential(initial, clock_.getAsLong(),
        toExpiresAtMs(requiredLong(conf, EXPIRES_AT_MS)));
    CachedSupplier.Builder<AwsCredentials> builder =
        CachedSupplier.builder(this::refresh).cachedValueName(toString());
    if (background) {
      builder.prefetchStrategy(new NonBlocking("impala-vended-credentials-refresh"));
    }
    supplier_ = builder.build();
  }

  @Override
  public AwsCredentials resolveCredentials() {
    return supplier_ == null ? current_.credentials() : supplier_.get();
  }

  @Override
  public void close() {
    if (supplier_ != null) supplier_.close();
  }

  @Override
  public String toString() {
    if (fetcher_ == null) return "VendedS3CredentialsProvider(static)";
    return "VendedS3CredentialsProvider(table=" + table_ + ", prefix=" + prefix_ + ")";
  }

  /** When 'c' is due for a refresh (epoch ms). */
  @VisibleForTesting
  static long refreshAtMs(TimedCredential c) {
    if (c.expiresAtMs() == Long.MAX_VALUE) return Long.MAX_VALUE;
    long lifetimeMs = Math.max(0, c.expiresAtMs() - c.obtainedAtMs());
    return c.expiresAtMs() - Math.min(MAX_REFRESH_AHEAD_MS, lifetimeMs / 2);
  }

  /**
   * Called by CachedSupplier: on the first use, once the credential is due for a refresh
   * (in the background) and once it is stale (blocking the caller). Returns the current
   * credential, replacing it with a fetched one when it is due.
   */
  @VisibleForTesting
  RefreshResult<AwsCredentials> refresh() {
    long nowMs = clock_.getAsLong();
    TimedCredential cur = current_;
    if (nowMs < refreshAtMs(cur)) return result(cur, nowMs);
    String failure;
    try {
      TimedCredential fresh = pickCredential(fetcher_.fetch(
          new TFetchVendedCredentialsParams(connectionId_, cur.expiresAtMs())), nowMs);
      if (fresh != null && fresh.expiresAtMs() > cur.expiresAtMs()) {
        LOG.info("Refreshed the vended credential of {}, expires at {}.", this,
            Instant.ofEpochMilli(fresh.expiresAtMs()));
        current_ = fresh;
        return result(fresh, nowMs);
      }
      failure = fresh == null ? "the refresh returned no credential for the prefix"
                              : "the refresh returned no newer credential";
    } catch (IOException | RuntimeException e) {
      failure = e.getMessage();
    }
    if (nowMs >= cur.expiresAtMs()) {
      throw SdkClientException.create("The vended credential of " + this
          + " expired at " + Instant.ofEpochMilli(cur.expiresAtMs())
          + " and could not be refreshed: " + failure);
    }
    LOG.warn("Could not refresh the vended credential of {}, keeping it until it "
        + "expires at {}: {}", this, Instant.ofEpochMilli(cur.expiresAtMs()), failure);
    return result(cur, nowMs);
  }

  /**
   * The result for 'c': stale at its expiry, due for a refresh at refreshAtMs(), but not
   * sooner than RETRY_INTERVAL_MS from 'nowMs' so a credential that could not be
   * refreshed is not asked for again right away.
   */
  private static RefreshResult<AwsCredentials> result(TimedCredential c, long nowMs) {
    RefreshResult.Builder<AwsCredentials> b = RefreshResult.builder(c.credentials());
    if (c.expiresAtMs() == Long.MAX_VALUE) return b.build();
    long prefetchMs = Math.min(c.expiresAtMs(),
        Math.max(refreshAtMs(c), nowMs + RETRY_INTERVAL_MS));
    return b.staleTime(Instant.ofEpochMilli(c.expiresAtMs()))
        .prefetchTime(Instant.ofEpochMilli(prefetchMs))
        .build();
  }

  /**
   * Picks the credential for this provider's prefix from 'credentials': the one for the
   * same prefix, else the one with the longest prefix that covers it. Returns null when
   * none does.
   */
  @VisibleForTesting
  TimedCredential pickCredential(List<TCredential> credentials, long nowMs) {
    TCredential best = null;
    for (TCredential c : credentials) {
      if (!covers(c.getPrefix(), prefix_)) continue;
      if (best == null || c.getPrefix().length() > best.getPrefix().length()) best = c;
    }
    if (best == null) return null;
    Map<String, String> config = best.getConfig();
    AwsCredentials creds = toAwsCredentials(
        config.get(ACCESS_KEY), config.get(SECRET_KEY), config.get(SESSION_TOKEN));
    if (creds == null) return null;
    return new TimedCredential(creds, nowMs,
        toExpiresAtMs(best.isSetExpires_at_ms() ? best.getExpires_at_ms() : 0));
  }

  /** True when 'prefix' covers 'location' on a path-component boundary. */
  private static boolean covers(String prefix, String location) {
    if (Strings.isNullOrEmpty(prefix) || !location.startsWith(prefix)) return false;
    return location.length() == prefix.length() || prefix.endsWith("/")
        || location.charAt(prefix.length()) == '/';
  }

  private static AwsCredentials toAwsCredentials(String accessKey, String secretKey,
      String sessionToken) {
    if (Strings.isNullOrEmpty(accessKey) || Strings.isNullOrEmpty(secretKey)) return null;
    return Strings.isNullOrEmpty(sessionToken) ?
        AwsBasicCredentials.create(accessKey, secretKey) :
        AwsSessionCredentials.create(accessKey, secretKey, sessionToken);
  }

  private static long toExpiresAtMs(long expiresAtMs) {
    return expiresAtMs <= 0 ? Long.MAX_VALUE : expiresAtMs;
  }

  private static String required(Configuration conf, String key) {
    String value = conf.getTrimmed(key);
    Preconditions.checkArgument(!Strings.isNullOrEmpty(value), "%s is not set", key);
    return value;
  }

  private static long requiredLong(Configuration conf, String key) {
    return Long.parseLong(required(conf, key));
  }

  private static List<TCredential> fetchFromBackend(
      TFetchVendedCredentialsParams params) throws IOException {
    TFetchVendedCredentialsResult result;
    try {
      result = FeSupport.FetchVendedCredentials(params);
    } catch (InternalException e) {
      throw new IOException(e.getMessage(), e);
    }
    if (result.getStatus().getStatus_code() != TErrorCode.OK) {
      throw new IOException(String.join("; ", result.getStatus().getError_msgs()));
    }
    return result.isSetCredentials() ? result.getCredentials() : Collections.emptyList();
  }
}
