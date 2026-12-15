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

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Properties;

import com.google.common.annotations.VisibleForTesting;
import com.google.common.base.Preconditions;
import com.google.common.base.Strings;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import org.apache.hadoop.hive.conf.HiveConf;
import org.apache.iceberg.CatalogProperties;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Schema;
import org.apache.iceberg.Table;
import org.apache.iceberg.catalog.Namespace;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.rest.ErrorHandlers;
import org.apache.iceberg.rest.HTTPClient;
import org.apache.iceberg.rest.RESTCatalog;
import org.apache.iceberg.rest.RESTClient;
import org.apache.iceberg.rest.RESTUtil;
import org.apache.iceberg.rest.auth.AuthManager;
import org.apache.iceberg.rest.auth.AuthManagers;
import org.apache.iceberg.rest.responses.LoadCredentialsResponse;
import org.apache.impala.catalog.FeIcebergTable;
import org.apache.impala.catalog.IcebergTableLoadingException;
import org.apache.impala.catalog.TableLoadingException;
import org.apache.impala.common.Credential;
import org.apache.impala.util.IcebergUtil;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Implementation of IcebergCatalog for tables stored in a REST catalog.
 */
public class IcebergRESTCatalog implements IcebergCatalog {
  private static final Logger LOG = LoggerFactory.getLogger(IcebergRESTCatalog.class);

  // Keys of the endpoint to refresh vended credentials, per storage type: those of
  // Iceberg's AwsClientProperties, GCPProperties and AzureProperties, whose modules are
  // not dependencies of Impala. The endpoint is the REST spec's loadCredentials endpoint
  // for the table. The '-enabled' flags that go with them are not consulted: a vended
  // endpoint is used, and without one credentials are not refreshed.
  private static final List<String> REFRESH_ENDPOINT_KEYS = ImmutableList.of(
      "client.refresh-credentials-endpoint",
      "gcs.oauth2.refresh-credentials-endpoint",
      "adls.refresh-credentials-endpoint");

  private final String name_;
  private final String REST_URI;

  private final RESTCatalog restCatalog_;

  // Client for the refresh endpoints, authenticated with a catalog session like the
  // credentials providers of Iceberg's FileIOs. Created on first use.
  private RESTClient credentialsClient_;

  // Whether credential vending is enabled in the catalog configuration. Some REST
  // catalogs (e.g. Lakekeeper) return storage credentials even when the client does not
  // request access delegation; those are ignored when this is false.
  private final boolean vendedCredentialsEnabled_;

  public IcebergRESTCatalog(Properties properties) {
    setContextClassLoader();

    RESTCatalogProperties restConfig = new RESTCatalogProperties(properties);
    name_ = restConfig.getName();
    REST_URI = restConfig.getUri();
    vendedCredentialsEnabled_ = restConfig.isVendedCredentialsEnabled();
    restCatalog_ = new RESTCatalog();
    restCatalog_.setConf(new HiveConf(IcebergRESTCatalog.class));
    restCatalog_.initialize(
        name_,
        restConfig.getCatalogProperties());
  }

  public String getName() { return name_; }

  public String getUri() {
    return REST_URI;
  }

  /** True when 'iceberg.rest-catalog.vended-credentials-enabled' is set. */
  public boolean isVendedCredentialsEnabled() {
    return vendedCredentialsEnabled_;
  }

  /**
   * Creates the table through the REST catalog. Without 'location' the server picks
   * it. Throws AlreadyExistsException if the table exists.
   */
  @Override
  public Table createTable(
      TableIdentifier identifier,
      Schema schema,
      PartitionSpec spec,
      String location,
      Map<String, String> properties) {
    return restCatalog_.createTable(identifier, schema, spec, location, properties);
  }

  public ImmutableList<String> listNamespaces() {
    ImmutableList.Builder<String> ret = ImmutableList.builder();
    for (Namespace ns : restCatalog_.listNamespaces()) {
      ret.add(ns.toString());
    }
    return ret.build();
  }

  public List<TableIdentifier> listTables(String namespace) {
    return restCatalog_.listTables(Namespace.of(namespace));
  }

  /**
   * Drops the empty namespace 'dbName' through the REST catalog. Returns false if it did
   * not exist. A namespace that still holds tables or views is rejected by the server
   * with HTTP 409, which this Iceberg client reports as AlreadyExistsException and newer
   * clients as NamespaceNotEmptyException.
   */
  public boolean dropNamespace(String dbName) {
    return restCatalog_.dropNamespace(Namespace.of(dbName));
  }

  /**
   * Creates the namespace 'dbName' with 'properties' through the REST catalog. Throws
   * AlreadyExistsException if it exists.
   */
  public void createNamespace(String dbName, Map<String, String> properties) {
    restCatalog_.createNamespace(Namespace.of(dbName), properties);
  }

  @Override
  public Table loadTable(FeIcebergTable feTable) throws TableLoadingException {
    TableIdentifier tableId = IcebergUtil.getIcebergTableIdentifier(feTable);
    return loadTable(tableId, null, null);
  }

  @Override
  public Table loadTable(TableIdentifier tableId, String tableLocation,
      Map<String, String> properties) throws IcebergTableLoadingException {
    // 'tableLocation' and 'properties' are part of the IcebergCatalog interface but are
    // not meaningful for a REST catalog, which resolves everything from 'tableId'.
    return restCatalog_.loadTable(tableId);
  }

  /**
   * Returns the URL of the endpoint the catalog vended with 'table', as just loaded, for
   * refreshing its credentials, or null if there is none or credential vending is
   * disabled. Callers keep it with what they loaded the table
   * for, e.g. a query (TExecRequest.credential_refresh_endpoints), and pass it to
   * loadCredentials().
   */
  public String refreshEndpoint(Table table) {
    if (!vendedCredentialsEnabled_) return null;
    try {
      return refreshEndpoint(table.io().properties(), Credential.extract(table.io()));
    } catch (UnsupportedOperationException e) {
      // The FileIO does not expose its properties.
      return null;
    }
  }

  /**
   * Returns the URL of the endpoint the catalog vended for refreshing a table's
   * credentials, or null if there is none. It is looked up
   * in the table's FileIO properties (the table config of the LoadTableResponse, e.g.
   * Polaris), then in the config of its storage credentials (e.g. Lakekeeper,
   * Gravitino), and resolved against the catalog URI like Iceberg's FileIOs do.
   */
  @VisibleForTesting
  static String refreshEndpoint(Map<String, String> ioProperties,
      List<Credential> credentials) {
    String endpoint = refreshEndpoint(ioProperties);
    for (Credential credential : credentials) {
      if (endpoint != null) break;
      endpoint = refreshEndpoint(credential.getConfig());
    }
    if (endpoint == null) return null;
    return RESTUtil.resolveEndpoint(ioProperties.get(CatalogProperties.URI), endpoint);
  }

  private static String refreshEndpoint(Map<String, String> config) {
    for (String key : REFRESH_ENDPOINT_KEYS) {
      String endpoint = config.get(key);
      if (!Strings.isNullOrEmpty(endpoint)) return endpoint;
    }
    return null;
  }

  private synchronized RESTClient credentialsClient() {
    if (credentialsClient_ == null) {
      Map<String, String> properties = restCatalog_.properties();
      RESTClient client = HTTPClient.builder(properties)
          .uri(properties.get(CatalogProperties.URI))
          .withHeaders(RESTUtil.configHeaders(properties))
          .build();
      AuthManager authManager =
          AuthManagers.loadAuthManager("impala-credentials-refresh", properties);
      credentialsClient_ =
          client.withAuthSession(authManager.catalogSession(client, properties));
    }
    return credentialsClient_;
  }

  /**
   * Returns the current storage credentials of table 'tableId' from the catalog, by
   * calling 'endpoint', the refresh endpoint the catalog vended with the table (the REST
   * spec's loadCredentials endpoint, see refreshEndpoint(Table)). Like Iceberg's own
   * credential providers, Impala does not refresh credentials without such an endpoint,
   * and does not fall back to reloading the table. Failures propagate.
   */
  public List<Credential> loadCredentials(TableIdentifier tableId, String endpoint) {
    Preconditions.checkNotNull(endpoint);
    LoadCredentialsResponse response = credentialsClient().get(endpoint,
        ImmutableMap.of(), LoadCredentialsResponse.class, ImmutableMap.of(),
        ErrorHandlers.tableErrorHandler());
    List<Credential> credentials = new ArrayList<>();
    for (org.apache.iceberg.rest.credentials.Credential c : response.credentials()) {
      credentials.add(new Credential(c.prefix(), c.config()));
    }
    LOG.info("Loaded the credentials of {} through {}.", tableId, endpoint);
    return credentials;
  }

  @Override
  public boolean dropTable(FeIcebergTable feTable, boolean purge) {
    return dropTable(feTable.getDb().getName(), feTable.getName(), purge);
  }

  /**
   * Drops the table through the REST catalog. With 'purge' the server is asked to
   * remove the table data as well. Returns false if the table did not exist.
   */
  @Override
  public boolean dropTable(String dbName, String tblName, boolean purge) {
    return restCatalog_.dropTable(TableIdentifier.of(Namespace.of(dbName), tblName),
        purge);
  }

  @Override
  public void renameTable(FeIcebergTable feTable, TableIdentifier newTableId) {
    throw new UnsupportedOperationException(
        "RENAME TABLE is not implemented for REST catalog");
  }
}
