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

package org.apache.impala.catalog.local;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertSame;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.isNull;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.util.List;
import java.util.Properties;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;

import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.exceptions.NoSuchNamespaceException;
import org.apache.iceberg.exceptions.NoSuchTableException;
import org.apache.iceberg.exceptions.ServiceFailureException;
import org.apache.impala.catalog.iceberg.IcebergRESTCatalog;
import org.apache.impala.common.Credential;
import org.apache.impala.thrift.TCredentialRefreshEndpoint;
import org.apache.thrift.TException;
import org.junit.Test;

/**
 * Tests that IcebergMetaProvider reports REST failures to load a table as TException,
 * which LocalDb turns into a failed table that DROP TABLE can still analyze, and that it
 * serves the refreshed credentials of its tables through their vended endpoints.
 */
public class IcebergMetaProviderTest {
  private static final String CATALOG_NAME = "rest-1";

  @Test
  public void testUnreadableTable() throws Exception {
    assertLoadFails(new ServiceFailureException("Cannot read metadata"));
  }

  @Test
  public void testMissingTable() throws Exception {
    assertLoadFails(new NoSuchTableException("Table does not exist: db.tbl"));
  }

  @Test
  public void testMissingNamespace() throws Exception {
    // The namespace disappeared after its tables were listed.
    assertLoadFails(new NoSuchNamespaceException("Namespace does not exist: db"));
  }

  private static void assertLoadFails(RuntimeException restError) throws Exception {
    IcebergRESTCatalog restCatalog = mock(IcebergRESTCatalog.class);
    when(restCatalog.getName()).thenReturn(CATALOG_NAME);
    when(restCatalog.loadTable(any(TableIdentifier.class), isNull(), isNull()))
        .thenThrow(restError);
    IcebergMetaProvider provider =
        new IcebergMetaProvider(new Properties(), restCatalog, CATALOG_NAME);

    try {
      provider.loadTable("db", "tbl");
      fail("Expected the REST failure to be reported as TException");
    } catch (TException e) {
      assertTrue(e.getMessage().contains("Error loading Iceberg table db.tbl"));
      assertSame(restError, e.getCause());
    }
    assertNull(provider.getTableIfPresent("db", "tbl"));
  }

  private static List<Credential> creds(String token, long expiryMs) {
    return ImmutableList.of(new Credential("s3://bucket/db/tbl", ImmutableMap.of(
        "s3.access-key-id", "ak", "s3.secret-access-key", "sk",
        "s3.session-token", token,
        "s3.session-token-expires-at-ms", Long.toString(expiryMs))));
  }

  private static final String CATALOG_URI = "http://catalog-1:8181/api/catalog";
  private static final String ENDPOINT =
      CATALOG_URI + "/v1/ns/db/tables/tbl/credentials";

  /** An endpoint for db.tbl, vended by the catalog at 'catalogUri'. */
  private static TCredentialRefreshEndpoint endpoint(String catalogUri) {
    return new TCredentialRefreshEndpoint("db", "tbl", catalogUri, ENDPOINT);
  }

  private static IcebergRESTCatalog vendingCatalog(boolean vending) {
    IcebergRESTCatalog restCatalog = mock(IcebergRESTCatalog.class);
    when(restCatalog.getName()).thenReturn(CATALOG_NAME);
    when(restCatalog.getUri()).thenReturn(CATALOG_URI);
    when(restCatalog.isVendedCredentialsEnabled()).thenReturn(vending);
    return restCatalog;
  }

  @Test
  public void testFetchCredentialsLoadsFromCatalog() throws Exception {
    IcebergRESTCatalog restCatalog = vendingCatalog(true);
    TableIdentifier tableId = TableIdentifier.of("db", "tbl");
    long expiry = System.currentTimeMillis() + 3600_000L;
    when(restCatalog.loadCredentials(tableId, ENDPOINT))
        .thenReturn(creds("fresh", expiry));
    IcebergMetaProvider provider =
        new IcebergMetaProvider(new Properties(), restCatalog, CATALOG_NAME);

    for (int i = 0; i < 3; ++i) {
      List<Credential> fetched =
          provider.fetchCredentials("db", "tbl", endpoint(CATALOG_URI));
      assertEquals("fresh", token(fetched));
    }
    // There is no cache: every backend's request is a load from the catalog, through
    // the endpoint of the query's planning.
    verify(restCatalog, times(3)).loadCredentials(tableId, ENDPOINT);
  }

  @Test
  public void testFetchCredentialsUsesOnlyEndpointsOfItsCatalog() throws Exception {
    IcebergRESTCatalog restCatalog = vendingCatalog(true);
    IcebergMetaProvider provider =
        new IcebergMetaProvider(new Properties(), restCatalog, CATALOG_NAME);
    // Vended by another catalog: the table is that catalog's, and calling the endpoint
    // would send this catalog's session to it.
    assertTrue(provider.fetchCredentials("db", "tbl",
        endpoint("http://catalog-2:8181/api/catalog")).isEmpty());
    verify(restCatalog, never()).loadCredentials(any(TableIdentifier.class), any());
  }

  @Test
  public void testFetchCredentialsWithoutEndpoint() throws Exception {
    IcebergRESTCatalog restCatalog = vendingCatalog(true);
    IcebergMetaProvider provider =
        new IcebergMetaProvider(new Properties(), restCatalog, CATALOG_NAME);
    // Without an endpoint the credentials are not refreshed: the table is not reloaded.
    try {
      provider.fetchCredentials("db", "tbl", null);
      fail("Expected a refresh without an endpoint to fail");
    } catch (TException e) {
      assertTrue(e.getMessage().contains("vended no refresh endpoint"));
    }
    verify(restCatalog, never()).loadCredentials(any(TableIdentifier.class), any());
    verify(restCatalog, never()).loadTable(any(TableIdentifier.class), any(), any());
  }

  @Test
  public void testFetchCredentialsFailure() throws Exception {
    IcebergRESTCatalog restCatalog = vendingCatalog(true);
    TableIdentifier tableId = TableIdentifier.of("db", "tbl");
    RuntimeException restError = new ServiceFailureException("Catalog unavailable");
    when(restCatalog.loadCredentials(tableId, ENDPOINT)).thenThrow(restError);
    IcebergMetaProvider provider =
        new IcebergMetaProvider(new Properties(), restCatalog, CATALOG_NAME);
    try {
      provider.fetchCredentials("db", "tbl", endpoint(CATALOG_URI));
      fail("Expected the REST failure to be reported as TException");
    } catch (TException e) {
      assertTrue(e.getMessage().contains("credentials of Iceberg table db.tbl"));
      assertSame(restError, e.getCause());
    }
  }

  @Test
  public void testFetchCredentialsWithoutVending() throws Exception {
    IcebergRESTCatalog restCatalog = vendingCatalog(false);
    IcebergMetaProvider provider =
        new IcebergMetaProvider(new Properties(), restCatalog, CATALOG_NAME);
    assertTrue(provider.fetchCredentials("db", "tbl", endpoint(CATALOG_URI)).isEmpty());
    verify(restCatalog, never()).loadCredentials(any(TableIdentifier.class), any());
  }

  private static String token(List<Credential> credentials) {
    return credentials.get(0).getConfig().get("s3.session-token");
  }
}
