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

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertSame;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;

import com.google.common.collect.ImmutableMap;

import java.io.IOException;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.concurrent.atomic.AtomicLong;

import org.apache.hadoop.conf.Configuration;
import org.apache.impala.thrift.TCredential;
import org.apache.impala.thrift.TFetchVendedCredentialsParams;
import org.junit.Test;

import software.amazon.awssdk.auth.credentials.AwsCredentials;
import software.amazon.awssdk.auth.credentials.AwsSessionCredentials;
import software.amazon.awssdk.core.exception.SdkClientException;
import software.amazon.awssdk.utils.cache.RefreshResult;

public class VendedS3CredentialsProviderTest {
  private static final String PREFIX = "s3a://bucket/warehouse/db/tbl";
  private static final long HOUR_MS = 60 * 60 * 1000L;
  private static final long START_MS = 1_000_000_000_000L;
  private static final long MAX_REFRESH_AHEAD_MS =
      VendedS3CredentialsProvider.MAX_REFRESH_AHEAD_MS;
  private static final long RETRY_INTERVAL_MS =
      VendedS3CredentialsProvider.RETRY_INTERVAL_MS;

  private final AtomicLong nowMs_ = new AtomicLong(START_MS);
  private final List<TFetchVendedCredentialsParams> fetches_ = new ArrayList<>();
  // What the fake coordinator returns, or throws when null.
  private List<TCredential> vended_ = new ArrayList<>();

  private static Configuration conf(long expiresAtMs) {
    Configuration conf = new Configuration(false);
    conf.set(VendedS3CredentialsProvider.CONNECTION_ID, "1234");
    conf.set(VendedS3CredentialsProvider.TABLE_DB, "db");
    conf.set(VendedS3CredentialsProvider.TABLE_NAME, "tbl");
    conf.set(VendedS3CredentialsProvider.PREFIX, PREFIX);
    conf.set(VendedS3CredentialsProvider.EXPIRES_AT_MS, Long.toString(expiresAtMs));
    conf.set(VendedS3CredentialsProvider.ACCESS_KEY, "ak0");
    conf.set(VendedS3CredentialsProvider.SECRET_KEY, "sk0");
    conf.set(VendedS3CredentialsProvider.SESSION_TOKEN, "tok0");
    return conf;
  }

  private static TCredential credential(String prefix, String id, long expiresAtMs) {
    TCredential c = new TCredential(prefix, ImmutableMap.of(
        VendedS3CredentialsProvider.ACCESS_KEY, "ak" + id,
        VendedS3CredentialsProvider.SECRET_KEY, "sk" + id,
        VendedS3CredentialsProvider.SESSION_TOKEN, "tok" + id));
    c.setExpires_at_ms(expiresAtMs);
    return c;
  }

  private VendedS3CredentialsProvider provider(Configuration conf) {
    return new VendedS3CredentialsProvider(conf, params -> {
      fetches_.add(params);
      if (vended_ == null) throw new IOException("catalog unavailable");
      return vended_;
    }, nowMs_::get, /*background=*/false);
  }

  private static String token(RefreshResult<AwsCredentials> r) {
    return ((AwsSessionCredentials) r.value()).sessionToken();
  }

  @Test
  public void testServesVendedCredentialWithoutFetching() {
    // Through CachedSupplier, which uses the real clock.
    nowMs_.set(System.currentTimeMillis());
    VendedS3CredentialsProvider p = provider(conf(nowMs_.get() + HOUR_MS));
    AwsSessionCredentials creds = (AwsSessionCredentials) p.resolveCredentials();
    assertEquals("ak0", creds.accessKeyId());
    assertEquals("sk0", creds.secretAccessKey());
    assertEquals("tok0", creds.sessionToken());
    assertSame(creds, p.resolveCredentials());
    assertTrue(fetches_.isEmpty());
    p.close();
  }

  @Test
  public void testRefreshTime() {
    // A long-lived credential is refreshed MAX_REFRESH_AHEAD_MS before it expires, a
    // short-lived one halfway through, one that does not expire never.
    assertEquals(START_MS + HOUR_MS - MAX_REFRESH_AHEAD_MS,
        refreshAtMs(START_MS, START_MS + HOUR_MS));
    assertEquals(START_MS + 2 * 60_000L, refreshAtMs(START_MS, START_MS + 4 * 60_000L));
    assertEquals(Long.MAX_VALUE, refreshAtMs(START_MS, Long.MAX_VALUE));
  }

  private static long refreshAtMs(long obtainedAtMs, long expiresAtMs) {
    return VendedS3CredentialsProvider.refreshAtMs(
        new VendedS3CredentialsProvider.TimedCredential(null, obtainedAtMs, expiresAtMs));
  }

  @Test
  public void testNotDueKeepsCredential() {
    VendedS3CredentialsProvider p = provider(conf(START_MS + HOUR_MS));
    RefreshResult<AwsCredentials> r = p.refresh();
    assertEquals("tok0", token(r));
    assertEquals(Instant.ofEpochMilli(START_MS + HOUR_MS), r.staleTime());
    assertEquals(Instant.ofEpochMilli(START_MS + HOUR_MS - MAX_REFRESH_AHEAD_MS),
        r.prefetchTime());
    assertTrue(fetches_.isEmpty());
  }

  @Test
  public void testDueFetchesLongestCoveringPrefix() {
    VendedS3CredentialsProvider p = provider(conf(START_MS + HOUR_MS));
    long expiry = START_MS + 2 * HOUR_MS;
    vended_ = Arrays.asList(
        credential("s3a://bucket/warehouse", "1", expiry),
        credential(PREFIX, "2", expiry),
        // Not on a path-component boundary of the prefix.
        credential(PREFIX + "_backup", "3", expiry),
        credential("s3a://other", "4", expiry));
    nowMs_.set(START_MS + HOUR_MS - MAX_REFRESH_AHEAD_MS);
    RefreshResult<AwsCredentials> r = p.refresh();
    assertEquals("tok2", token(r));
    assertEquals(Instant.ofEpochMilli(expiry), r.staleTime());
    assertEquals(1, fetches_.size());
    // The backend is asked for a credential that expires after the current one.
    TFetchVendedCredentialsParams params = fetches_.get(0);
    assertEquals("1234", params.getConnection_id());
    assertEquals(START_MS + HOUR_MS, params.getCurrent_expires_at_ms());
    // The new credential is current from now on.
    assertEquals("tok2", token(p.refresh()));
    assertEquals(1, fetches_.size());
  }

  @Test
  public void testFailedRefreshKeepsCredentialUntilExpiry() {
    long expiry = START_MS + HOUR_MS;
    VendedS3CredentialsProvider p = provider(conf(expiry));
    vended_ = null;
    nowMs_.set(expiry - 60_000L);
    RefreshResult<AwsCredentials> r = p.refresh();
    assertEquals("tok0", token(r));
    assertEquals(Instant.ofEpochMilli(expiry), r.staleTime());
    assertEquals(Instant.ofEpochMilli(nowMs_.get() + RETRY_INTERVAL_MS),
        r.prefetchTime());

    // The catalog returns no newer credential: kept, retried no later than the expiry.
    vended_ = Arrays.asList(credential(PREFIX, "1", expiry));
    nowMs_.set(expiry - 10_000L);
    r = p.refresh();
    assertEquals("tok0", token(r));
    assertEquals(Instant.ofEpochMilli(expiry), r.prefetchTime());

    // Nothing covers the prefix.
    vended_ = Arrays.asList(credential("s3a://other", "1", expiry + HOUR_MS));
    assertEquals("tok0", token(p.refresh()));
    assertEquals(3, fetches_.size());
  }

  @Test
  public void testExpiredAndNotRefreshedFails() {
    long expiry = START_MS + HOUR_MS;
    VendedS3CredentialsProvider p = provider(conf(expiry));
    vended_ = null;
    nowMs_.set(expiry);
    try {
      p.refresh();
      fail("Expected the refresh to fail");
    } catch (SdkClientException e) {
      assertTrue(e.getMessage(), e.getMessage().contains("could not be refreshed"));
      assertTrue(e.getMessage(), e.getMessage().contains("catalog unavailable"));
    }
    // Recovers once the catalog vends a credential again.
    vended_ = Arrays.asList(credential(PREFIX, "1", expiry + HOUR_MS));
    assertEquals("tok1", token(p.refresh()));
  }

  @Test
  public void testStaticWithoutConnectionId() {
    // Without the backend's refresh keys, e.g. in the frontend's FileIOs, the provider
    // serves the vended keys as they are, like TemporaryAWSCredentialsProvider.
    Configuration conf = new Configuration(false);
    conf.set(VendedS3CredentialsProvider.ACCESS_KEY, "ak0");
    conf.set(VendedS3CredentialsProvider.SECRET_KEY, "sk0");
    conf.set(VendedS3CredentialsProvider.SESSION_TOKEN, "tok0");
    VendedS3CredentialsProvider p = new VendedS3CredentialsProvider(null, conf);
    AwsSessionCredentials creds = (AwsSessionCredentials) p.resolveCredentials();
    assertEquals("ak0", creds.accessKeyId());
    assertEquals("tok0", creds.sessionToken());
    assertSame(creds, p.resolveCredentials());
    p.close();
  }

  @Test
  public void testMissingConfig() {
    Configuration conf = conf(START_MS + HOUR_MS);
    conf.unset(VendedS3CredentialsProvider.TABLE_NAME);
    try {
      provider(conf);
      fail("Expected the provider to reject the config");
    } catch (IllegalArgumentException e) {
      assertNotNull(e.getMessage());
      assertTrue(e.getMessage(),
          e.getMessage().contains(VendedS3CredentialsProvider.TABLE_NAME));
    }
  }
}
