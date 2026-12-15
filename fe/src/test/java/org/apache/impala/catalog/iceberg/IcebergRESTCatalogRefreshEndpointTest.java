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

package org.apache.impala.catalog.iceberg;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNull;

import java.util.Collections;
import java.util.List;
import java.util.Map;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import org.apache.impala.common.Credential;
import org.junit.Test;

/** Tests finding the endpoint that refreshes a table's vended credentials. */
public class IcebergRESTCatalogRefreshEndpointTest {
  private static final String URI = "http://catalog:8181/api";
  private static final String PATH = "v1/namespaces/ns/tables/tbl/credentials";
  private static final String URL = URI + "/" + PATH;

  private static String refreshEndpoint(Map<String, String> ioProperties) {
    return refreshEndpoint(ioProperties, Collections.emptyList());
  }

  private static String refreshEndpoint(Map<String, String> ioProperties,
      List<Credential> credentials) {
    return IcebergRESTCatalog.refreshEndpoint(ioProperties, credentials);
  }

  private static Map<String, String> io(String key, String endpoint) {
    return ImmutableMap.of("uri", URI, key, endpoint);
  }

  @Test
  public void testEndpointOfEveryStorageType() {
    assertEquals(URL, refreshEndpoint(io("client.refresh-credentials-endpoint", PATH)));
    assertEquals(URL,
        refreshEndpoint(io("gcs.oauth2.refresh-credentials-endpoint", PATH)));
    assertEquals(URL, refreshEndpoint(io("adls.refresh-credentials-endpoint", PATH)));
  }

  @Test
  public void testEndpointIsResolvedAgainstCatalogUri() {
    assertEquals(URL,
        refreshEndpoint(io("client.refresh-credentials-endpoint", "/" + PATH)));
    String other = "https://other:8443/credentials";
    assertEquals(other,
        refreshEndpoint(io("client.refresh-credentials-endpoint", other)));
  }

  @Test
  public void testEndpointOfStorageCredential() {
    Credential credential = new Credential("s3://bucket/",
        ImmutableMap.of("client.refresh-credentials-endpoint", PATH));
    assertEquals(URL,
        refreshEndpoint(ImmutableMap.of("uri", URI), ImmutableList.of(credential)));
  }

  @Test
  public void testNoEndpoint() {
    assertNull(refreshEndpoint(ImmutableMap.of("uri", URI, "s3.endpoint", "http://s3")));
    assertNull(refreshEndpoint(io("client.refresh-credentials-endpoint", "")));
  }
}
