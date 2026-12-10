/*
 * Copyright (c) 2025 ADBC Drivers Contributors
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *         http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
*/

using Xunit;

namespace AdbcDrivers.Databricks.Tests.Unit
{
    /// <summary>
    /// Tests for DatabricksParameters constants to ensure they follow correct naming conventions.
    /// </summary>
    public class DatabricksParametersTests
    {
        [Fact]
        public void TestProtocolParameterExists()
        {
            Assert.Equal("adbc.databricks.protocol", DatabricksParameters.Protocol);
        }

        [Fact]
        public void TestResultDispositionParameterExists()
        {
            Assert.Equal("adbc.databricks.rest.result_disposition", DatabricksParameters.ResultDisposition);
        }

        [Fact]
        public void TestResultFormatParameterExists()
        {
            Assert.Equal("adbc.databricks.rest.result_format", DatabricksParameters.ResultFormat);
        }

        [Fact]
        public void TestResultCompressionParameterExists()
        {
            // Deprecated but still a recognized key; validate its stable string value.
#pragma warning disable CS0618 // Type or member is obsolete
            Assert.Equal("adbc.databricks.rest.result_compression", DatabricksParameters.ResultCompression);
#pragma warning restore CS0618
        }

        [Fact]
        public void TestWaitTimeoutParameterExists()
        {
            Assert.Equal("adbc.databricks.rest.wait_timeout", DatabricksParameters.WaitTimeout);
        }

        [Fact]
        public void TestEnableSessionManagementParameterExists()
        {
            Assert.Equal("adbc.databricks.rest.enable_session_management", DatabricksParameters.EnableSessionManagement);
        }

        [Fact]
        public void TestEnableDirectResultsParameterExists()
        {
            // This parameter already existed, verify it's still there
            Assert.Equal("adbc.databricks.enable_direct_results", DatabricksParameters.EnableDirectResults);
            Assert.Equal("adbc.databricks.direct_result.max_bytes", DatabricksParameters.DirectResultMaxBytes);
            Assert.Equal("adbc.databricks.direct_result.scale_for_cloudfetch", DatabricksParameters.ScaleDirectResultMaxBytesForCloudFetch);
        }

        [Fact]
        public void TestQueryTagsParameterExists()
        {
            Assert.Equal("adbc.databricks.query_tags", DatabricksParameters.QueryTags);
        }

        [Fact]
        public void TestEnableFastMetadataQueryParameterExists()
        {
            Assert.Equal("adbc.databricks.enable_fast_metadata_query", DatabricksParameters.EnableFastMetadataQuery);
        }

        [Fact]
        public void TestAllRestParametersUseCorrectPrefix()
        {
            // Verify REST-specific parameters use "adbc.databricks.rest." prefix
            Assert.StartsWith("adbc.databricks.rest.", DatabricksParameters.ResultDisposition);
            Assert.StartsWith("adbc.databricks.rest.", DatabricksParameters.ResultFormat);
#pragma warning disable CS0618 // Type or member is obsolete
            Assert.StartsWith("adbc.databricks.rest.", DatabricksParameters.ResultCompression);
#pragma warning restore CS0618
            Assert.StartsWith("adbc.databricks.rest.", DatabricksParameters.WaitTimeout);
        }

        [Fact]
        public void TestProtocolAgnosticParametersUseCorrectPrefix()
        {
            // Verify protocol-agnostic parameters use "adbc.databricks." prefix
            Assert.StartsWith("adbc.databricks.", DatabricksParameters.Protocol);
            Assert.StartsWith("adbc.databricks.", DatabricksParameters.EnableSessionManagement);
            Assert.StartsWith("adbc.databricks.", DatabricksParameters.EnableDirectResults);
            Assert.StartsWith("adbc.databricks.", DatabricksParameters.QueryTags);
        }
    }
}
