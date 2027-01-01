/*
* Copyright (c) 2025 ADBC Drivers Contributors
*
* Licensed under the Apache License, Version 2.0 (the "License");
* you may not use this file except in compliance with the License.
* You may obtain a copy of the License at
*
*     http://www.apache.org/licenses/LICENSE-2.0
*
* Unless required by applicable law or agreed to in writing, software
* distributed under the License is distributed on an "AS IS" BASIS,
* WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
* See the License for the specific language governing permissions and
* limitations under the License.
*/

using System;
using System.Collections.Generic;
using System.Net.Http;
using System.Threading;
using System.Threading.Tasks;
using AdbcDrivers.Databricks.Auth;
using AdbcDrivers.HiveServer2.Spark;
using Apache.Arrow.Adbc;
using Apache.Arrow.Adbc.Tests;
using Xunit;
using Xunit.Abstractions;

namespace AdbcDrivers.Databricks.Tests.Auth
{
    /// <summary>
    /// E2E tests for assume group (adbc.databricks.oauth.assume_group).
    ///
    /// Prerequisites (workspace level; the workspace must have the assume group (RBAC) preview enabled):
    ///   DATABRICKS_ASSUME_GROUP_ID                  numeric ID of a group the principal may assume
    ///   DATABRICKS_ASSUME_GROUP_FORBIDDEN_ID        (optional) numeric ID of a group the principal may NOT assume
    ///   DATABRICKS_ASSUME_GROUP_NAME                (optional) display name of that group; when set, connection tests
    ///                                               assert current_user() returns it (a group-scoped session runs as the group)
    ///   DATABRICKS_ASSUME_GROUP_IDP_TOKEN           (IdP tests) external IdP JWT: a workload identity federation token, or on
    ///                                               Azure a native Entra ID token, e.g.
    ///                                               `az account get-access-token --resource 2ff814a6-3304-4ab8-85cb-cd0e6f879c1d --query accessToken -o tsv`
    ///   DATABRICKS_ASSUME_GROUP_OAUTH_TOKEN         (optional) Databricks-issued OAuth (U2M) token without an assumed group,
    ///                                               e.g. `databricks auth token -p <profile>`
    ///   DATABRICKS_ASSUME_GROUP_FEDERATION_CLIENT_ID (WIF tests, optional) client ID of the service principal whose
    ///                                               federation policy accepts the IdP token; omit for account-wide federation
    /// M2M tests use oauth client_id / client_secret from the regular test configuration.
    /// Tests skip when their prerequisites are not set.
    /// </summary>
    public class AssumeGroupE2ETests : TestBase<DatabricksTestConfiguration, DatabricksTestEnvironment>, IDisposable
    {
        private const string AssumeGroupClaim = "ag";

        private readonly HttpClient _httpClient = new HttpClient();
        private readonly List<AdbcDatabase> _databases = new List<AdbcDatabase>();
        private readonly string? _groupId = Env("DATABRICKS_ASSUME_GROUP_ID");
        private readonly string? _forbiddenGroupId = Env("DATABRICKS_ASSUME_GROUP_FORBIDDEN_ID");
        private readonly string? _idpToken = Env("DATABRICKS_ASSUME_GROUP_IDP_TOKEN");
        private readonly string? _federationClientId = Env("DATABRICKS_ASSUME_GROUP_FEDERATION_CLIENT_ID");
        private readonly string? _groupName = Env("DATABRICKS_ASSUME_GROUP_NAME");
        private readonly string? _oauthToken = Env("DATABRICKS_ASSUME_GROUP_OAUTH_TOKEN");

        public AssumeGroupE2ETests(ITestOutputHelper? outputHelper)
            : base(outputHelper, new DatabricksTestEnvironment.Factory())
        {
        }

        // ---------- Workload identity federation / external IdP token ----------

        [SkippableFact]
        public async Task TokenExchange_IdpTokenWithAssumeGroup_IssuesTokenWithAgClaim()
        {
            SkipUnlessWifConfigured();

            var client = new TokenExchangeClient(_httpClient, GetHost());
            TokenExchangeResponse response = await client.ExchangeTokenWithAssumeGroupAsync(
                _idpToken!, _federationClientId, _groupId!, CancellationToken.None);

            Assert.NotEqual(_idpToken, response.AccessToken);
            Assert.True(JwtTokenDecoder.TryGetClaimAsString(response.AccessToken, AssumeGroupClaim, out string ag),
                "Exchanged token has no ag claim");
            Assert.Equal(_groupId, ag);
        }

        [SkippableFact]
        public async Task Connection_IdpTokenWithoutAssumeGroup_RunsAsPrincipal()
        {
            SkipUnlessWifConfigured();

            // Regression guard: without assume_group the existing exchange path is unchanged and the
            // session runs as the principal, not the group.
            Dictionary<string, string> parameters = AccessTokenParameters(_idpToken!, _groupId!);
            parameters.Remove(DatabricksParameters.OAuthAssumeGroup);

            using AdbcConnection connection = OpenConnection(parameters);
            string? currentUser = await GetCurrentUserAsync(connection);
            if (_groupName != null)
            {
                Assert.NotEqual(_groupName, currentUser);
            }
        }

        [SkippableFact]
        public async Task TokenExchange_IdpTokenWithForbiddenGroup_ReturnsNotPermitted()
        {
            SkipUnlessWifConfigured();
            Skip.If(_forbiddenGroupId == null, "DATABRICKS_ASSUME_GROUP_FORBIDDEN_ID not set");

            var client = new TokenExchangeClient(_httpClient, GetHost());
            var ex = await Assert.ThrowsAsync<DatabricksException>(() => client.ExchangeTokenWithAssumeGroupAsync(
                _idpToken!, _federationClientId, _forbiddenGroupId!, CancellationToken.None));

            Assert.Contains("Not permitted to assume group", ex.Message);
        }

        [SkippableFact]
        public async Task Connection_IdpTokenWithAssumeGroup_ExecutesQuery()
        {
            SkipUnlessWifConfigured();

            using AdbcConnection connection = OpenConnection(AccessTokenParameters(_idpToken!, _groupId!));
            await AssertRunsAsGroupAsync(connection);
        }

        [SkippableFact]
        public void Connection_IdpTokenWithForbiddenGroup_FailsInsteadOfRunningAsPrincipal()
        {
            SkipUnlessWifConfigured();
            Skip.If(_forbiddenGroupId == null, "DATABRICKS_ASSUME_GROUP_FORBIDDEN_ID not set");

            // Without assume_group the driver falls back to the original token on exchange failure;
            // with assume_group it must fail, otherwise the session would run as the un-scoped principal.
            Exception ex = Assert.ThrowsAny<Exception>(() =>
            {
                using AdbcConnection connection = OpenConnection(AccessTokenParameters(_idpToken!, _forbiddenGroupId!));
                using AdbcStatement statement = connection.CreateStatement();
                statement.SqlQuery = "SELECT 1";
                statement.ExecuteQuery().Stream?.Dispose();
            });

            Assert.Contains("Not permitted to assume group", Flatten(ex));
        }

        // ---------- Token refresh (token_renew_limit) ----------

        [SkippableTheory]
        [InlineData("oauth")]
        [InlineData("idp")]
        public async Task Handlers_RefreshedTokenIsExchangedForGroupToken(string source)
        {
            string? originalToken = source == "oauth" ? _oauthToken : _idpToken;
            Skip.If(_groupId == null, "DATABRICKS_ASSUME_GROUP_ID not set");
            Skip.If(originalToken == null, $"token for '{source}' not set");

            string host = GetHost();
            var tokenExchangeClient = new TokenExchangeClient(_httpClient, host);

            // refresh -> beforeExchange -> mandatory exchange (assume group) -> afterExchange -> network
            var afterExchange = new TokenCapturingHandler(new HttpClientHandler());
            var exchangeHandler = new MandatoryTokenExchangeDelegatingHandler(
                afterExchange, tokenExchangeClient, _federationClientId, _groupId);
            var beforeExchange = new TokenCapturingHandler(exchangeHandler);
            // Pretend the token expires in 5 minutes with a 10 minute renew limit, so the first request refreshes.
            var refreshHandler = new TokenRefreshDelegatingHandler(
                beforeExchange, tokenExchangeClient, originalToken!, DateTime.UtcNow.AddMinutes(5), 10);
            using var client = new HttpClient(refreshHandler);

            for (int i = 0; i < 2; i++)
            {
                using var response = await client.GetAsync($"https://{host}/api/2.0/sql/config/warehouses");
                response.EnsureSuccessStatusCode();
            }

            // The refresh handler replaced the original token with a refreshed Databricks token that has no group...
            Assert.Equal(2, beforeExchange.CapturedTokens.Count);
            string refreshed = beforeExchange.CapturedTokens[0];
            Assert.NotEqual(originalToken, refreshed);
            Assert.Equal(refreshed, beforeExchange.CapturedTokens[1]);
            Assert.False(JwtTokenDecoder.TryGetClaimAsString(refreshed, AssumeGroupClaim, out _), "refreshed token unexpectedly has ag");

            // ...and the exchange handler turned it into a group-scoped token, exchanged once and then cached.
            Assert.Equal(2, afterExchange.CapturedTokens.Count);
            string groupToken = afterExchange.CapturedTokens[0];
            Assert.Equal(groupToken, afterExchange.CapturedTokens[1]);
            Assert.True(JwtTokenDecoder.TryGetClaimAsString(groupToken, AssumeGroupClaim, out string ag), "sent token has no ag");
            Assert.Equal(_groupId, ag);
        }

        [SkippableFact]
        public async Task Connection_DatabricksOAuthTokenWithTokenRenewLimit_RunsAsGroupAfterRefresh()
        {
            SkipUnlessOAuthTokenConfigured();
            Assert.True(JwtTokenDecoder.TryGetExpirationTime(_oauthToken!, out DateTime expiry));
            int minutesLeft = (int)(expiry - DateTime.UtcNow).TotalMinutes;
            Skip.If(minutesLeft < 2, "OAuth token is about to expire");

            // A renew limit larger than the remaining lifetime makes the driver refresh on the first request.
            Dictionary<string, string> parameters = AccessTokenParameters(_oauthToken!, _groupId!);
            parameters[DatabricksParameters.TokenRenewLimit] = (minutesLeft + 10).ToString(System.Globalization.CultureInfo.InvariantCulture);

            using AdbcConnection connection = OpenConnection(parameters);
            await AssertRunsAsGroupAsync(connection);
            await AssertRunsAsGroupAsync(connection);
        }

        // ---------- M2M client_credentials ----------

        [SkippableFact]
        public async Task ClientCredentials_WithAssumeGroup_IssuesTokenWithAgClaim()
        {
            SkipUnlessM2mConfigured();

            var provider = new OAuthClientCredentialsProvider(
                _httpClient,
                TestConfiguration.OAuthClientId,
                TestConfiguration.OAuthClientSecret,
                GetHost(),
                assumeGroup: _groupId);

            string token = await provider.GetAccessTokenAsync();

            Assert.True(JwtTokenDecoder.TryGetClaimAsString(token, AssumeGroupClaim, out string ag),
                "M2M token has no ag claim");
            Assert.Equal(_groupId, ag);
        }

        [SkippableFact]
        public async Task Connection_ClientCredentialsWithAssumeGroup_ExecutesQuery()
        {
            SkipUnlessM2mConfigured();

            Dictionary<string, string> parameters = BaseParameters();
            parameters[SparkParameters.AuthType] = "oauth";
            parameters[DatabricksParameters.OAuthGrantType] = DatabricksConstants.OAuthGrantTypes.ClientCredentials;
            parameters[DatabricksParameters.OAuthClientId] = TestConfiguration.OAuthClientId;
            parameters[DatabricksParameters.OAuthClientSecret] = TestConfiguration.OAuthClientSecret;
            parameters[DatabricksParameters.OAuthAssumeGroup] = _groupId!;

            using AdbcConnection connection = OpenConnection(parameters);
            await AssertRunsAsGroupAsync(connection);
        }

        // ---------- Databricks-issued OAuth (U2M) token ----------

        [SkippableFact]
        public async Task AssumeGroup_DatabricksOAuthToken_IssuesTokenWithAgClaim()
        {
            SkipUnlessOAuthTokenConfigured();

            var client = new TokenExchangeClient(_httpClient, GetHost());
            TokenExchangeResponse response = await client.AssumeGroupAsync(_oauthToken!, _groupId!, CancellationToken.None);

            Assert.True(JwtTokenDecoder.TryGetClaimAsString(response.AccessToken, AssumeGroupClaim, out string ag),
                "Exchanged token has no ag claim");
            Assert.Equal(_groupId, ag);
        }

        [SkippableFact]
        public async Task Connection_DatabricksOAuthTokenWithAssumeGroup_RunsAsGroup()
        {
            SkipUnlessOAuthTokenConfigured();

            using AdbcConnection connection = OpenConnection(AccessTokenParameters(_oauthToken!, _groupId!));
            await AssertRunsAsGroupAsync(connection);
        }

        [SkippableFact]
        public void Connection_DatabricksOAuthTokenWithForbiddenGroup_Fails()
        {
            SkipUnlessOAuthTokenConfigured();
            Skip.If(_forbiddenGroupId == null, "DATABRICKS_ASSUME_GROUP_FORBIDDEN_ID not set");

            Exception ex = Assert.ThrowsAny<Exception>(() =>
            {
                using AdbcConnection connection = OpenConnection(AccessTokenParameters(_oauthToken!, _forbiddenGroupId!));
                using AdbcStatement statement = connection.CreateStatement();
                statement.SqlQuery = "SELECT 1";
                statement.ExecuteQuery().Stream?.Dispose();
            });

            Assert.Contains("Not permitted to assume group", Flatten(ex));
        }

        // ---------- helpers ----------

        private void SkipUnlessWifConfigured()
        {
            Skip.If(_groupId == null, "DATABRICKS_ASSUME_GROUP_ID not set");
            Skip.If(_idpToken == null, "DATABRICKS_ASSUME_GROUP_IDP_TOKEN not set");
        }

        private void SkipUnlessOAuthTokenConfigured()
        {
            Skip.If(_groupId == null, "DATABRICKS_ASSUME_GROUP_ID not set");
            Skip.If(_oauthToken == null, "DATABRICKS_ASSUME_GROUP_OAUTH_TOKEN not set");
        }

        private void SkipUnlessM2mConfigured()
        {
            Skip.If(_groupId == null, "DATABRICKS_ASSUME_GROUP_ID not set");
            Skip.If(string.IsNullOrEmpty(TestConfiguration.OAuthClientId) || string.IsNullOrEmpty(TestConfiguration.OAuthClientSecret),
                "OAuth client_id / client_secret not configured");
        }

        private Dictionary<string, string> AccessTokenParameters(string accessToken, string groupId)
        {
            Dictionary<string, string> parameters = BaseParameters();
            parameters[SparkParameters.AuthType] = "oauth";
            parameters[DatabricksParameters.OAuthGrantType] = DatabricksConstants.OAuthGrantTypes.AccessToken;
            parameters[SparkParameters.AccessToken] = accessToken;
            parameters[DatabricksParameters.OAuthAssumeGroup] = groupId;
            if (_federationClientId != null)
            {
                parameters[DatabricksParameters.IdentityFederationClientId] = _federationClientId;
            }
            return parameters;
        }

        /// <summary>
        /// Test configuration parameters with every credential removed, so each test supplies its own auth.
        /// </summary>
        private Dictionary<string, string> BaseParameters()
        {
            Dictionary<string, string> parameters = GetDriverParameters(TestConfiguration);
            if (parameters.ContainsKey(SparkParameters.HostName))
            {
                // The driver rejects uri together with host; keep host + path.
                parameters.Remove(AdbcOptions.Uri);
            }
            foreach (string key in new[]
            {
                SparkParameters.Token, SparkParameters.AccessToken, SparkParameters.AuthType,
                DatabricksParameters.OAuthGrantType, DatabricksParameters.OAuthClientId,
                DatabricksParameters.OAuthClientSecret, DatabricksParameters.TokenRenewLimit,
                AdbcOptions.Username, AdbcOptions.Password,
            })
            {
                parameters.Remove(key);
            }
            return parameters;
        }

        private AdbcConnection OpenConnection(Dictionary<string, string> parameters)
        {
            AdbcDatabase database = NewDriver.Open(parameters);
            _databases.Add(database);
            return database.Connect(new Dictionary<string, string>());
        }

        /// <summary>
        /// Runs a query and, when DATABRICKS_ASSUME_GROUP_NAME is set, asserts the session runs as the group.
        /// </summary>
        private async Task AssertRunsAsGroupAsync(AdbcConnection connection)
        {
            string? currentUser = await GetCurrentUserAsync(connection);
            if (_groupName != null)
            {
                Assert.Equal(_groupName, currentUser);
            }
        }

        private async Task<string?> GetCurrentUserAsync(AdbcConnection connection)
        {
            using AdbcStatement statement = connection.CreateStatement();
            statement.SqlQuery = "SELECT current_user() AS u";
            QueryResult result = statement.ExecuteQuery();
            using var stream = result.Stream!;
            using var batch = await stream.ReadNextRecordBatchAsync();
            Assert.NotNull(batch);
            Assert.Equal(1, batch!.Length);
            string? currentUser = ((Apache.Arrow.StringArray)batch.Column(0)).GetString(0);
            OutputHelper?.WriteLine($"current_user() = {currentUser}");
            return currentUser;
        }

        private string GetHost()
        {
            if (!string.IsNullOrEmpty(TestConfiguration.HostName))
            {
                return TestConfiguration.HostName;
            }
            if (!string.IsNullOrEmpty(TestConfiguration.Uri) && Uri.TryCreate(TestConfiguration.Uri, UriKind.Absolute, out Uri? uri))
            {
                return uri.Host;
            }
            throw new ArgumentException("Either HostName or Uri must be provided in the test configuration");
        }

        private static string Flatten(Exception ex)
        {
            var messages = new List<string>();
            for (Exception? e = ex; e != null; e = e.InnerException)
            {
                messages.Add(e.Message);
            }
            return string.Join(" | ", messages);
        }

        private static string? Env(string name)
        {
            string? value = Environment.GetEnvironmentVariable(name);
            return string.IsNullOrWhiteSpace(value) ? null : value.Trim();
        }

        protected override void Dispose(bool disposing)
        {
            if (disposing)
            {
                foreach (AdbcDatabase database in _databases)
                {
                    database.Dispose();
                }
                _databases.Clear();
                _httpClient.Dispose();
            }
            base.Dispose(disposing);
        }
    }
}
