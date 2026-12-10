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

using AdbcDrivers.Databricks;
using AdbcDrivers.HiveServer2;
using Xunit;

namespace AdbcDrivers.Databricks.Tests.Unit
{
    /// <summary>
    /// Tests for FeatureFlagValueValidator: server-sourced flag values for strictly-typed
    /// parameters are accepted only when they parse exactly as the connect-path getter requires;
    /// unknown keys always pass through.
    /// </summary>
    public class FeatureFlagValueValidatorTests
    {
        [Theory]
        [InlineData("true")]
        [InlineData("false")]
        [InlineData("TRUE")]
        public void Boolean_Valid_IsAcceptable(string value)
        {
            Assert.True(FeatureFlagValueValidator.IsAcceptable(DatabricksParameters.EnableFastMetadataQuery, value));
        }

        [Theory]
        [InlineData("null")]   // the observed placeholder that broke the merge queue
        [InlineData("")]
        [InlineData("yes")]
        [InlineData("1")]
        public void Boolean_Invalid_IsDropped(string value)
        {
            Assert.False(FeatureFlagValueValidator.IsAcceptable(DatabricksParameters.EnableFastMetadataQuery, value));
        }

        [Theory]
        [InlineData("true", true)]
        [InlineData("false", true)]
        [InlineData("null", false)]
        [InlineData("", false)]
        public void SeaResponseCompressionEnabled_IsValidatedAsBoolean(string value, bool expected)
        {
            // Read with the throwing boolean getter on the SEA connect path, so a malformed
            // server-pushed value must be dropped rather than break connection setup.
            Assert.Equal(expected, FeatureFlagValueValidator.IsAcceptable(DatabricksParameters.SeaResponseCompressionEnabled, value));
        }

        [Theory]
        [InlineData("true", true)]
        [InlineData("false", true)]
        [InlineData("null", false)]
        [InlineData("", false)]
        [InlineData("yes", false)]
        public void FailOnRowCountMismatch_IsValidatedAsBoolean(string value, bool expected)
        {
            // A malformed server-side flag value must be dropped, or the strict boolean getter in
            // CloudFetchConfiguration.FromProperties throws and breaks every CloudFetch read.
            Assert.Equal(expected, FeatureFlagValueValidator.IsAcceptable(DatabricksParameters.FailOnRowCountMismatch, value));
        }

        [Theory]
        [InlineData("3")]
        [InlineData("1")]
        public void PositiveInt_Valid_IsAcceptable(string value)
        {
            Assert.True(FeatureFlagValueValidator.IsAcceptable(DatabricksParameters.CloudFetchParallelDownloads, value));
        }

        [Theory]
        [InlineData("null")]
        [InlineData("0")]
        [InlineData("-1")]
        [InlineData("notanumber")]
        public void PositiveInt_InvalidOrNonPositive_IsDropped(string value)
        {
            Assert.False(FeatureFlagValueValidator.IsAcceptable(DatabricksParameters.CloudFetchParallelDownloads, value));
        }

        [Theory]
        [InlineData("5", true)]
        [InlineData("-5", true)]   // Int allows negatives
        [InlineData("notanumber", false)]
        [InlineData("null", false)]
        public void Int_ValidatesAsInteger(string value, bool expected)
        {
            Assert.Equal(expected, FeatureFlagValueValidator.IsAcceptable(DatabricksParameters.WaitTimeout, value));
        }

        [Fact]
        public void BaseClassApacheParameters_AreRegistered()
        {
            // PollTimeMilliseconds is a positive-int; QueryTimeoutSeconds is a non-negative int.
            Assert.True(FeatureFlagValueValidator.IsAcceptable(ApacheParameters.PollTimeMilliseconds, "1000"));
            Assert.False(FeatureFlagValueValidator.IsAcceptable(ApacheParameters.PollTimeMilliseconds, "null"));
            Assert.False(FeatureFlagValueValidator.IsAcceptable(ApacheParameters.PollTimeMilliseconds, "0"));

            Assert.True(FeatureFlagValueValidator.IsAcceptable(ApacheParameters.QueryTimeoutSeconds, "0"));
            Assert.True(FeatureFlagValueValidator.IsAcceptable(ApacheParameters.QueryTimeoutSeconds, "5"));
            Assert.False(FeatureFlagValueValidator.IsAcceptable(ApacheParameters.QueryTimeoutSeconds, "-5"));
            Assert.False(FeatureFlagValueValidator.IsAcceptable(ApacheParameters.QueryTimeoutSeconds, "null"));
        }

        [Theory]
        [InlineData("true", true)]
        [InlineData("false", true)]
        [InlineData("TRUE", true)]
        [InlineData("null", false)]
        [InlineData("", false)]
        [InlineData("yes", false)]
        [InlineData("1", false)]
        public void ScaleDirectResultMaxBytesForCloudFetch_IsValidatedAsBoolean(string value, bool expected)
        {
            Assert.Equal(expected, FeatureFlagValueValidator.IsAcceptable(DatabricksParameters.ScaleDirectResultMaxBytesForCloudFetch, value));
        }

        [Theory]
        [InlineData("10485760", true)]
        [InlineData("80MB", true)]
        [InlineData("1024KB", true)]
        [InlineData("1GB", true)]
        [InlineData("100B", true)]
        [InlineData("0", false)]
        [InlineData("-1", false)]
        [InlineData("-10MB", false)]
        [InlineData("null", false)]
        [InlineData("", false)]
        [InlineData("notanumber", false)]
        [InlineData("999999999999GB", false)]
        public void DirectResultMaxBytes_IsValidatedAsPositiveByteSize(string value, bool expected)
        {
            Assert.Equal(expected, FeatureFlagValueValidator.IsAcceptable(DatabricksParameters.DirectResultMaxBytes, value));
            Assert.Equal(expected, FeatureFlagValueValidator.IsAcceptable(DatabricksParameters.DirectResultMaxBytes.ToUpperInvariant(), value));
        }

        [Theory]
        [InlineData("null")]
        [InlineData("garbage")]
        [InlineData("")]
        public void UnknownKey_AlwaysAcceptable(string value)
        {
            // Keys that aren't strictly-typed parameters are never parsed strictly on the connect
            // path, so they pass through untouched.
            Assert.True(FeatureFlagValueValidator.IsAcceptable("databricks.partnerplatform.clientConfigsFeatureFlags.someToggle", value));
        }
    }
}
