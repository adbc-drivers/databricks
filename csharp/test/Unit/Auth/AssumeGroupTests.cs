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
using System.Diagnostics;
using System.Net;
using System.Net.Http;
using System.Net.Http.Headers;
using System.Text;
using System.Text.Json;
using System.Threading;
using System.Threading.Tasks;
using AdbcDrivers.Databricks.Auth;
using AdbcDrivers.Databricks.Http;
using Apache.Arrow.Adbc;
using Apache.Arrow.Adbc.Tracing;
using AdbcDrivers.HiveServer2.Spark;
using Moq;
using Moq.Protected;
using Xunit;

namespace AdbcDrivers.Databricks.Tests.Unit.Auth
{
    /// <summary>
    /// Unit tests for assume group support (adbc.databricks.oauth.assume_group) across the
    /// token exchange client, the mandatory token exchange handler, the M2M provider and the
    /// handler factory.
    /// </summary>
    public class AssumeGroupTests
    {
        private const string Host = "databricks-workspace.cloud.databricks.com";
        private const string GroupId = "123456789012345";
        private const string ClientId = "sp-client-id";

        private static readonly string ExternalToken = CreateJwt(new Dictionary<string, object>
        {
            ["iss"] = "https://login.microsoftonline.com/tenant/v2.0",
            ["exp"] = DateTimeOffset.UtcNow.AddHours(1).ToUnixTimeSeconds()
        });

        private static readonly string GroupToken = DatabricksToken(GroupId);

        private static string DatabricksToken(object? assumeGroup)
        {
            var claims = new Dictionary<string, object>
            {
                ["iss"] = $"https://{Host}/oidc",
                ["exp"] = DateTimeOffset.UtcNow.AddHours(1).ToUnixTimeSeconds()
            };
            if (assumeGroup != null)
            {
                claims["ag"] = assumeGroup;
            }
            return CreateJwt(claims);
        }

        // ---------- TokenExchangeClient ----------

        [Fact]
        public async Task ExchangeTokenWithAssumeGroupAsync_JwtBearerThenOAuthToOAuthExchange()
        {
            var forms = new List<string>();
            var client = new TokenExchangeClient(
                SequenceHttpClient(forms, TokenJson("databricks-token"), TokenJson(GroupToken)), Host);
            using var activity = new Activity("test").Start();

            var result = await client.ExchangeTokenWithAssumeGroupAsync(ExternalToken, ClientId, GroupId, CancellationToken.None);
            AssertExchangePath(activity, "oauth_token_exchange_fallback");

            Assert.Equal(GroupToken, result.AccessToken);
            Assert.Equal(2, forms.Count);

            // Step 1: jwt-bearer accepts native Entra ID and federation-policy tokens.
            Assert.Contains("grant_type=urn%3Aietf%3Aparams%3Aoauth%3Agrant-type%3Ajwt-bearer", forms[0]);
            Assert.Contains($"assume_group={GroupId}", forms[0]);
            Assert.Contains($"assertion={ExternalToken}", forms[0]);
            Assert.Contains($"identity_federation_client_id={ClientId}", forms[0]);
            Assert.DoesNotContain("return_original_token_if_authenticated", forms[0]);

            // Step 2: OAuth-to-OAuth exchange of the step-1 token with assume_group.
            Assert.Contains("grant_type=urn%3Aietf%3Aparams%3Aoauth%3Agrant-type%3Atoken-exchange", forms[1]);
            Assert.Contains("subject_token=databricks-token", forms[1]);
            Assert.Contains("subject_token_type=urn%3Aietf%3Aparams%3Aoauth%3Atoken-type%3Aaccess_token", forms[1]);
            Assert.Contains("requested_token_type=urn%3Aietf%3Aparams%3Aoauth%3Atoken-type%3Aaccess_token", forms[1]);
            Assert.Contains($"assume_group={GroupId}", forms[1]);
            Assert.Contains("scope=sql", forms[1]);
        }

        [Theory]
        [InlineData(123456789012345L)]
        [InlineData("123456789012345")]
        public async Task ExchangeTokenWithAssumeGroupAsync_MatchingGroup_UsesSingleRequest(object agClaim)
        {
            var forms = new List<string>();
            string token = DatabricksToken(agClaim);
            var client = new TokenExchangeClient(SequenceHttpClient(forms, TokenJson(token)), Host);
            using var activity = new Activity("test").Start();

            var result = await client.ExchangeTokenWithAssumeGroupAsync(ExternalToken, ClientId, GroupId, CancellationToken.None);

            Assert.Equal(token, result.AccessToken);
            Assert.Single(forms);
            Assert.Contains($"assume_group={GroupId}", forms[0]);
            AssertExchangePath(activity, "jwt_bearer");
        }

        [Fact]
        public async Task ExchangeTokenWithAssumeGroupAsync_WithoutClientId_OmitsFederationClientId()
        {
            var forms = new List<string>();
            var client = new TokenExchangeClient(
                SequenceHttpClient(forms, TokenJson("databricks-token"), TokenJson(GroupToken)), Host);

            await client.ExchangeTokenWithAssumeGroupAsync(ExternalToken, null, GroupId, CancellationToken.None);

            Assert.DoesNotContain("identity_federation_client_id", forms[0]);
            Assert.DoesNotContain("return_original_token_if_authenticated", forms[0]);
        }

        [Fact]
        public async Task AssumeGroupAsync_SendsSingleOAuthToOAuthExchange()
        {
            var forms = new List<string>();
            var client = new TokenExchangeClient(SequenceHttpClient(forms, TokenJson(GroupToken)), Host);

            var result = await client.AssumeGroupAsync("u2m-token", GroupId, CancellationToken.None);

            Assert.Equal(GroupToken, result.AccessToken);
            Assert.Single(forms);
            Assert.Contains("subject_token=u2m-token", forms[0]);
            Assert.Contains($"assume_group={GroupId}", forms[0]);
        }

        [Theory]
        [InlineData(null)]
        [InlineData("999")]
        public async Task AssumeGroupAsync_ReturnedTokenWithoutMatchingGroup_Throws(string? agClaim)
        {
            var forms = new List<string>();
            var client = new TokenExchangeClient(SequenceHttpClient(forms, TokenJson(DatabricksToken(agClaim))), Host);

            var ex = await Assert.ThrowsAsync<DatabricksException>(() =>
                client.AssumeGroupAsync("u2m-token", GroupId, CancellationToken.None));

            Assert.Equal(AdbcStatusCode.Unauthorized, ex.Status);
            Assert.Contains("preview", ex.Message);
            Assert.Single(forms);
        }

        [Fact]
        public async Task ExchangeTokenWithAssumeGroupAsync_ServerRejects_ThrowsWithOAuthErrorDescription()
        {
            string error = "{\"error\":\"invalid_request\",\"request_id\":\"r1\",\"error_description\":\"Not permitted to assume group\"}";
            var forms = new List<string>();
            var client = new TokenExchangeClient(CaptureHttpClient(HttpStatusCode.BadRequest, error, forms.Add), Host);

            var ex = await Assert.ThrowsAsync<DatabricksException>(() =>
                client.ExchangeTokenWithAssumeGroupAsync(ExternalToken, ClientId, GroupId, CancellationToken.None));

            Assert.Contains("Not permitted to assume group", ex.Message);
            Assert.Contains("invalid_request", ex.Message);
            Assert.Equal(AdbcStatusCode.Unauthorized, ex.Status);
            Assert.Single(forms);
        }

        [Theory]
        [InlineData("[]")]
        [InlineData("{\"error\":\"invalid_request\",\"error_description\":42}")]
        public async Task ExchangeTokenWithAssumeGroupAsync_ServerRejectsWithMalformedOAuthError_ThrowsWithRawBody(string responseBody)
        {
            var forms = new List<string>();
            var client = new TokenExchangeClient(CaptureHttpClient(HttpStatusCode.BadRequest, responseBody, forms.Add), Host);

            var ex = await Assert.ThrowsAsync<DatabricksException>(() =>
                client.ExchangeTokenWithAssumeGroupAsync(ExternalToken, ClientId, GroupId, CancellationToken.None));

            Assert.Contains("HTTP 400 (BadRequest)", ex.Message);
            Assert.Contains(responseBody, ex.Message);
            Assert.Equal(AdbcStatusCode.Unauthorized, ex.Status);
            Assert.Single(forms);
        }

        // ---------- MandatoryTokenExchangeDelegatingHandler ----------

        [Fact]
        public async Task Handler_ExternalToken_UsesAssumeGroupExchangeAndCachesResult()
        {
            var exchange = new Mock<ITokenExchangeClient>();
            exchange.Setup(x => x.TokenExchangeEndpoint).Returns($"https://{Host}/oidc/v1/token");
            exchange.Setup(x => x.ExchangeTokenWithAssumeGroupAsync(ExternalToken, ClientId, GroupId, It.IsAny<CancellationToken>()))
                .ReturnsAsync(new TokenExchangeResponse { AccessToken = GroupToken, TokenType = "Bearer", ExpiresIn = 3600 });
            var sent = new List<string?>();
            using var http = new HttpClient(new MandatoryTokenExchangeDelegatingHandler(
                RecordingHandler(sent), exchange.Object, ClientId, GroupId));

            await http.SendAsync(Request(ExternalToken));
            await http.SendAsync(Request(ExternalToken));

            Assert.Equal(new[] { GroupToken, GroupToken }, sent);
            exchange.Verify(x => x.ExchangeTokenWithAssumeGroupAsync(ExternalToken, ClientId, GroupId, It.IsAny<CancellationToken>()), Times.Once);
            exchange.Verify(x => x.ExchangeTokenAsync(It.IsAny<string>(), It.IsAny<string>(), It.IsAny<CancellationToken>()), Times.Never);
        }

        [Theory]
        [InlineData(null)]
        [InlineData("999")]
        public async Task Handler_FinalTokenMissingMatchingGroup_ThrowsAndRetries(string? agClaim)
        {
            var forms = new List<string>();
            var client = new TokenExchangeClient(SequenceHttpClient(forms,
                TokenJson(DatabricksToken(null)), TokenJson(DatabricksToken(agClaim)),
                TokenJson(DatabricksToken(null)), TokenJson(DatabricksToken(agClaim))), Host);
            var sent = new List<string?>();
            using var http = new HttpClient(new MandatoryTokenExchangeDelegatingHandler(
                RecordingHandler(sent), client, ClientId, GroupId));

            var ex = await Assert.ThrowsAsync<DatabricksException>(() => http.SendAsync(Request(ExternalToken)));
            await Assert.ThrowsAsync<DatabricksException>(() => http.SendAsync(Request(ExternalToken)));

            Assert.Equal(AdbcStatusCode.Unauthorized, ex.Status);
            Assert.Contains("preview", ex.Message);
            Assert.Contains("un-scoped", ex.Message);
            Assert.Equal(4, forms.Count);
            Assert.Empty(sent);
        }

        [Fact]
        public async Task Handler_ExchangeFails_ThrowsAndDoesNotFallBackOrCacheFailure()
        {
            var exchange = new Mock<ITokenExchangeClient>();
            exchange.Setup(x => x.TokenExchangeEndpoint).Returns($"https://{Host}/oidc/v1/token");
            exchange.Setup(x => x.ExchangeTokenWithAssumeGroupAsync(ExternalToken, ClientId, GroupId, It.IsAny<CancellationToken>()))
                .ThrowsAsync(new DatabricksException("Not permitted to assume group", AdbcStatusCode.Unauthorized));
            var sent = new List<string?>();
            using var http = new HttpClient(new MandatoryTokenExchangeDelegatingHandler(
                RecordingHandler(sent), exchange.Object, ClientId, GroupId));

            await Assert.ThrowsAsync<DatabricksException>(() => http.SendAsync(Request(ExternalToken)));
            await Assert.ThrowsAsync<DatabricksException>(() => http.SendAsync(Request(ExternalToken)));

            Assert.Empty(sent);
            exchange.Verify(x => x.ExchangeTokenWithAssumeGroupAsync(ExternalToken, ClientId, GroupId, It.IsAny<CancellationToken>()), Times.Exactly(2));
        }

        [Theory]
        [InlineData(123456789012345L)] // numeric claim
        [InlineData("123456789012345")] // string claim
        public async Task Handler_DatabricksTokenWithSameGroup_PassesThrough(object agClaim)
        {
            string token = DatabricksToken(agClaim);
            var exchange = new Mock<ITokenExchangeClient>();
            exchange.Setup(x => x.TokenExchangeEndpoint).Returns($"https://{Host}/oidc/v1/token");
            var sent = new List<string?>();
            using var http = new HttpClient(new MandatoryTokenExchangeDelegatingHandler(
                RecordingHandler(sent), exchange.Object, null, GroupId));

            await http.SendAsync(Request(token));

            Assert.Equal(new[] { token }, sent);
            exchange.Verify(x => x.ExchangeTokenWithAssumeGroupAsync(It.IsAny<string>(), It.IsAny<string>(), It.IsAny<string>(), It.IsAny<CancellationToken>()), Times.Never);
        }

        [Theory]
        [InlineData(null)]
        [InlineData("999")]
        public async Task Handler_DatabricksTokenWithoutSameGroup_ExchangesForGroupToken(string? agClaim)
        {
            string token = DatabricksToken(agClaim);
            var exchange = new Mock<ITokenExchangeClient>();
            exchange.Setup(x => x.TokenExchangeEndpoint).Returns($"https://{Host}/oidc/v1/token");
            exchange.Setup(x => x.AssumeGroupAsync(token, GroupId, It.IsAny<CancellationToken>()))
                .ReturnsAsync(new TokenExchangeResponse { AccessToken = GroupToken, TokenType = "Bearer", ExpiresIn = 3600 });
            var sent = new List<string?>();
            using var http = new HttpClient(new MandatoryTokenExchangeDelegatingHandler(
                RecordingHandler(sent), exchange.Object, null, GroupId));

            await http.SendAsync(Request(token));
            await http.SendAsync(Request(token));

            Assert.Equal(new[] { GroupToken, GroupToken }, sent);
            exchange.Verify(x => x.AssumeGroupAsync(token, GroupId, It.IsAny<CancellationToken>()), Times.Once);
            exchange.Verify(x => x.ExchangeTokenWithAssumeGroupAsync(It.IsAny<string>(), It.IsAny<string>(), It.IsAny<string>(), It.IsAny<CancellationToken>()), Times.Never);
        }

        [Fact]
        public async Task Handler_DatabricksTokenGroupExchangeFails_Throws()
        {
            string token = DatabricksToken(null);
            var exchange = new Mock<ITokenExchangeClient>();
            exchange.Setup(x => x.TokenExchangeEndpoint).Returns($"https://{Host}/oidc/v1/token");
            exchange.Setup(x => x.AssumeGroupAsync(token, GroupId, It.IsAny<CancellationToken>()))
                .ThrowsAsync(new DatabricksException("Not permitted to assume group", AdbcStatusCode.Unauthorized));
            var sent = new List<string?>();
            using var http = new HttpClient(new MandatoryTokenExchangeDelegatingHandler(
                RecordingHandler(sent), exchange.Object, null, GroupId));

            await Assert.ThrowsAsync<DatabricksException>(() => http.SendAsync(Request(token)));
            Assert.Empty(sent);
        }

        [Fact]
        public async Task Handler_NonJwtToken_Throws()
        {
            var exchange = new Mock<ITokenExchangeClient>();
            exchange.Setup(x => x.TokenExchangeEndpoint).Returns($"https://{Host}/oidc/v1/token");
            var sent = new List<string?>();
            using var http = new HttpClient(new MandatoryTokenExchangeDelegatingHandler(
                RecordingHandler(sent), exchange.Object, null, GroupId));

            await Assert.ThrowsAsync<DatabricksException>(() => http.SendAsync(Request("dapi-not-a-jwt")));
            Assert.Empty(sent);
        }

        [Fact]
        public async Task Handler_WithoutAssumeGroup_KeepsJwtBearerExchangeAndFallback()
        {
            var exchange = new Mock<ITokenExchangeClient>();
            exchange.Setup(x => x.TokenExchangeEndpoint).Returns($"https://{Host}/oidc/v1/token");
            exchange.Setup(x => x.ExchangeTokenAsync(ExternalToken, null, It.IsAny<CancellationToken>()))
                .ThrowsAsync(new HttpRequestException("boom"));
            var sent = new List<string?>();
            using var http = new HttpClient(new MandatoryTokenExchangeDelegatingHandler(
                RecordingHandler(sent), exchange.Object, null, null));

            await http.SendAsync(Request(ExternalToken));

            Assert.Equal(new[] { ExternalToken }, sent);
            exchange.Verify(x => x.ExchangeTokenWithAssumeGroupAsync(It.IsAny<string>(), It.IsAny<string>(), It.IsAny<string>(), It.IsAny<CancellationToken>()), Times.Never);
        }

        // ---------- OAuthClientCredentialsProvider (M2M) ----------

        [Fact]
        public async Task ClientCredentials_WithAssumeGroup_SendsAssumeGroupParameter()
        {
            string? form = null;
            var provider = new OAuthClientCredentialsProvider(
                CaptureHttpClient(HttpStatusCode.OK, M2mTokenJson(GroupToken), f => form = f),
                "client", "secret", Host, assumeGroup: GroupId);

            Assert.Equal(GroupToken, await provider.GetAccessTokenAsync());

            Assert.Contains("grant_type=client_credentials", form);
            Assert.Contains($"assume_group={GroupId}", form);
        }

        [Theory]
        [InlineData(null)]
        [InlineData("999")]
        public async Task ClientCredentials_MissingMatchingGroup_ThrowsAndDoesNotCache(string? agClaim)
        {
            var forms = new List<string>();
            var provider = new OAuthClientCredentialsProvider(
                CaptureHttpClient(HttpStatusCode.OK, M2mTokenJson(DatabricksToken(agClaim)), forms.Add),
                "client", "secret", Host, assumeGroup: GroupId);

            var ex = await Assert.ThrowsAsync<DatabricksException>(() => provider.GetAccessTokenAsync());
            await Assert.ThrowsAsync<DatabricksException>(() => provider.GetAccessTokenAsync());

            Assert.Equal(AdbcStatusCode.Unauthorized, ex.Status);
            Assert.Contains("preview", ex.Message);
            Assert.Equal(2, forms.Count);
        }

        [Fact]
        public async Task ClientCredentials_WithoutAssumeGroup_OmitsParameter()
        {
            string? form = null;
            var provider = new OAuthClientCredentialsProvider(
                CaptureHttpClient(HttpStatusCode.OK, M2mTokenJson(), f => form = f),
                "client", "secret", Host);

            Assert.Equal("m2m-token", await provider.GetAccessTokenAsync());

            Assert.DoesNotContain("assume_group", form);
        }

        // ---------- HttpHandlerFactory property validation ----------

        [Theory]
        [InlineData("123456789012345", "123456789012345")]
        [InlineData(" 42 ", "42")]
        [InlineData("", null)]
        public void GetAssumeGroup_ValidOrEmpty_ReturnsNormalizedValue(string value, string? expected)
        {
            var props = new Dictionary<string, string> { [DatabricksParameters.OAuthAssumeGroup] = value };
            Assert.Equal(expected, HttpHandlerFactory.GetAssumeGroup(props));
        }

        [Fact]
        public void GetAssumeGroup_NotSet_ReturnsNull()
        {
            Assert.Null(HttpHandlerFactory.GetAssumeGroup(new Dictionary<string, string>()));
        }

        [Theory]
        [InlineData("admins")]
        [InlineData("-5")]
        [InlineData("0")]
        [InlineData("1.5")]
        public void GetAssumeGroup_NonNumeric_Throws(string value)
        {
            var props = new Dictionary<string, string> { [DatabricksParameters.OAuthAssumeGroup] = value };
            var ex = Assert.Throws<ArgumentException>(() => HttpHandlerFactory.GetAssumeGroup(props));
            Assert.Contains(DatabricksParameters.OAuthAssumeGroup, ex.Message);
        }

        [Fact]
        public void CreateHandlers_AssumeGroupWithoutOAuth_Throws()
        {
            var config = new HttpHandlerFactory.HandlerConfig
            {
                BaseHandler = new HttpClientHandler(),
                BaseAuthHandler = new HttpClientHandler(),
                Host = Host,
                ActivityTracer = new Mock<IActivityTracer>().Object,
                Properties = new Dictionary<string, string>
                {
                    [SparkParameters.AccessToken] = "dapi-token",
                    [DatabricksParameters.OAuthAssumeGroup] = GroupId
                }
            };

            var ex = Assert.Throws<ArgumentException>(() => HttpHandlerFactory.CreateHandlersWithTokenProvider(config));
            Assert.Contains("requires OAuth", ex.Message);
        }

        // ---------- helpers ----------

        private static HttpRequestMessage Request(string token)
        {
            var request = new HttpRequestMessage(HttpMethod.Get, $"https://{Host}/api/2.0/sql/statements");
            request.Headers.Authorization = new AuthenticationHeaderValue("Bearer", token);
            return request;
        }

        private static HttpMessageHandler RecordingHandler(List<string?> sentTokens)
        {
            var mock = new Mock<HttpMessageHandler>();
            mock.Protected()
                .Setup<Task<HttpResponseMessage>>("SendAsync", ItExpr.IsAny<HttpRequestMessage>(), ItExpr.IsAny<CancellationToken>())
                .Returns<HttpRequestMessage, CancellationToken>((req, _) =>
                {
                    sentTokens.Add(req.Headers.Authorization?.Parameter);
                    return Task.FromResult(new HttpResponseMessage(HttpStatusCode.OK));
                });
            return mock.Object;
        }

        private static HttpClient CaptureHttpClient(HttpStatusCode status, string body, Action<string> captureForm)
        {
            var mock = new Mock<HttpMessageHandler>();
            mock.Protected()
                .Setup<Task<HttpResponseMessage>>("SendAsync", ItExpr.IsAny<HttpRequestMessage>(), ItExpr.IsAny<CancellationToken>())
                .Returns<HttpRequestMessage, CancellationToken>(async (req, _) =>
                {
                    captureForm(req.Content != null ? await req.Content.ReadAsStringAsync() : string.Empty);
                    return new HttpResponseMessage(status) { Content = new StringContent(body) };
                });
            return new HttpClient(mock.Object);
        }

        private static HttpClient SequenceHttpClient(List<string> forms, params string[] responses)
        {
            var mock = new Mock<HttpMessageHandler>();
            mock.Protected()
                .Setup<Task<HttpResponseMessage>>("SendAsync", ItExpr.IsAny<HttpRequestMessage>(), ItExpr.IsAny<CancellationToken>())
                .Returns<HttpRequestMessage, CancellationToken>(async (req, _) =>
                {
                    forms.Add(req.Content != null ? await req.Content.ReadAsStringAsync() : string.Empty);
                    return new HttpResponseMessage(HttpStatusCode.OK) { Content = new StringContent(responses[forms.Count - 1]) };
                });
            return new HttpClient(mock.Object);
        }

        private static string TokenJson(string accessToken) =>
            JsonSerializer.Serialize(new { access_token = accessToken, token_type = "Bearer", expires_in = 3600 });

        private static string M2mTokenJson(string accessToken = "m2m-token") =>
            JsonSerializer.Serialize(new { access_token = accessToken, token_type = "Bearer", expires_in = 3600, scope = "sql" });

        private static void AssertExchangePath(Activity activity, string expectedPath)
        {
            var exchangeEvent = Assert.Single(activity.Events, e => e.Name == "auth.token_exchange.assume_group");
            Assert.Contains(exchangeEvent.Tags, tag => tag.Key == "path" && Equals(tag.Value, expectedPath));
        }

        private static string CreateJwt(Dictionary<string, object> claims)
        {
            static string B64Url(string s) => Convert.ToBase64String(Encoding.UTF8.GetBytes(s))
                .TrimEnd('=').Replace('+', '-').Replace('/', '_');
            return $"{B64Url("{\"alg\":\"none\",\"typ\":\"JWT\"}")}.{B64Url(JsonSerializer.Serialize(claims))}.{B64Url("sig")}";
        }
    }
}
