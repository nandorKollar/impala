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

package org.apache.impala.service;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import java.util.Arrays;

import org.apache.impala.catalog.FeIcebergTable;
import org.apache.impala.catalog.FeTable;
import org.apache.impala.thrift.TCredentialRefreshEndpoint;
import org.apache.impala.thrift.TExecRequest;
import org.junit.Test;

/**
 * Tests for Frontend.addCredentialRefreshEndpoints(): the exec request of a query carries
 * the credential refresh endpoints of its tables, for the coordinator's refreshes.
 */
public class FrontendCredentialRefreshEndpointsTest {

  private static FeIcebergTable icebergTable(TCredentialRefreshEndpoint endpoint) {
    FeIcebergTable table = mock(FeIcebergTable.class);
    when(table.getCredentialRefreshEndpoint()).thenReturn(endpoint);
    return table;
  }

  @Test
  public void testEndpointsOfIcebergTablesAreAdded() {
    TCredentialRefreshEndpoint endpoint = new TCredentialRefreshEndpoint(
        "db", "vended", "http://catalog:8181", "http://catalog:8181/v1/credentials");
    TExecRequest result = new TExecRequest();
    Frontend.addCredentialRefreshEndpoints(Arrays.asList(
        icebergTable(endpoint),
        // A catalog that vends no endpoint, and a table of another kind.
        icebergTable(null),
        mock(FeTable.class)), result);
    assertEquals(Arrays.asList(endpoint), result.getCredential_refresh_endpoints());
  }

  @Test
  public void testNoEndpoints() {
    TExecRequest result = new TExecRequest();
    Frontend.addCredentialRefreshEndpoints(
        Arrays.asList(icebergTable(null), mock(FeTable.class)), result);
    assertFalse(result.isSetCredential_refresh_endpoints());
  }
}
