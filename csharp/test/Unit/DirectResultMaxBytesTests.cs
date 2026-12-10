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
using AdbcDrivers.HiveServer2.Spark;
using Apache.Hive.Service.Rpc.Thrift;
using Xunit;

namespace AdbcDrivers.Databricks.Tests.Unit
{
    /// <summary>
    /// Unit tests for Thrift <c>GetDirectResults.MaxBytes</c> configuration and CloudFetch scaling.
    /// </summary>
    public class DirectResultMaxBytesTests
    {
        private const long MiB = 1024L * 1024L;

        private static Dictionary<string, string> CreateBaseProperties(IDictionary<string, string>? overrides = null)
        {
            Dictionary<string, string> props = new Dictionary<string, string>
            {
                [SparkParameters.HostName] = "test.databricks.com",
                [SparkParameters.Token] = "test-token",
            };

            if (overrides != null)
            {
                foreach (KeyValuePair<string, string> kvp in overrides)
                {
                    props[kvp.Key] = kvp.Value;
                }
            }

            return props;
        }

        private sealed class TestableDatabricksStatement : DatabricksStatement
        {
            public TestableDatabricksStatement(DatabricksConnection connection)
                : base(connection)
            {
            }

            public void ApplyStatementProperties(TExecuteStatementReq request)
            {
                SetStatementProperties(request);
            }
        }

        [Fact]
        public void DefaultBehavior_CloudFetchScalingIsOffAndDirectResultIs10MB()
        {
            using DatabricksConnection connection = new DatabricksConnection(CreateBaseProperties());

            Assert.False(connection.ScaleDirectResultMaxBytesForCloudFetch);
            Assert.Equal(10 * MiB, connection.DirectResultMaxBytes);

            TExecuteStatementReq cloudFetchReq = new TExecuteStatementReq { CanDownloadResult = true };
            bool applied = connection.TrySetGetDirectResults(cloudFetchReq);

            Assert.True(applied);
            Assert.NotNull(cloudFetchReq.GetDirectResults);
            Assert.Equal(10 * MiB, cloudFetchReq.GetDirectResults!.MaxBytes);
            Assert.Equal(connection.DirectResultMaxRows, cloudFetchReq.GetDirectResults.MaxRows);
        }

        [Theory]
        [InlineData(3, 20 * MiB, 400 * MiB, 80 * MiB)]       // default 3/2/200 -> (3+1)*20MB = 80MB
        [InlineData(16, 20 * MiB, 400 * MiB, 340 * MiB)]     // 16/16/400 -> (16+1)*20MB = 340MB
        [InlineData(32, 20 * MiB, 400 * MiB, 400 * MiB)]     // clamped at MaxBytesPerFetchRequest (400MB)
        [InlineData(1, 2 * MiB, 400 * MiB, 10 * MiB)]        // floored at DefaultDirectResultMaxBytes (10MB)
        [InlineData(3, 20 * MiB, 50 * MiB, 50 * MiB)]        // clamped at lower MaxBytesPerFetchRequest (50MB)
        [InlineData(3, 20 * MiB, 5 * MiB, 10 * MiB)]         // MaxBytesPerFetchRequest < 10MB never throws or drops below 10MB
        [InlineData(3, 20 * MiB, 0, 80 * MiB)]               // MaxBytesPerFetchRequest == 0 (no limit) never yields 0
        [InlineData(16, 20 * MiB, 0, 340 * MiB)]             // MaxBytesPerFetchRequest == 0 with 16 parallel downloads
        [InlineData(int.MaxValue, 20 * MiB, 400 * MiB, 400 * MiB)] // overflow-safe multiplication clamped to upper bound
        [InlineData(0, 20 * MiB, 400 * MiB, 10 * MiB)]       // defensive non-positive parallelDownloads
        [InlineData(3, 0, 400 * MiB, 10 * MiB)]              // defensive non-positive maxBytesPerFile
        public void ComputeCloudFetchDirectResultMaxBytes_HandlesBoundsAndEdgeCases(
            int parallelDownloads,
            long maxBytesPerFile,
            long maxBytesPerFetchRequest,
            long expectedBytes)
        {
            long actual = DatabricksConnection.ComputeCloudFetchDirectResultMaxBytes(
                parallelDownloads,
                maxBytesPerFile,
                maxBytesPerFetchRequest);

            Assert.Equal(expectedBytes, actual);
        }

        [Theory]
        [InlineData("3", "400MB", 80 * MiB)]
        [InlineData("16", "400MB", 340 * MiB)]
        [InlineData("32", "400MB", 400 * MiB)]
        [InlineData("3", "50MB", 50 * MiB)]
        [InlineData("3", "0", 80 * MiB)]
        public void TrySetGetDirectResults_WhenScalingEnabled_ScalesCloudFetchExecuteStatement(
            string parallelDownloads,
            string maxBytesPerFetchRequest,
            long expectedMaxBytes)
        {
            Dictionary<string, string> props = CreateBaseProperties(new Dictionary<string, string>
            {
                [DatabricksParameters.ScaleDirectResultMaxBytesForCloudFetch] = "true",
                [DatabricksParameters.CloudFetchParallelDownloads] = parallelDownloads,
                [DatabricksParameters.MaxBytesPerFetchRequest] = maxBytesPerFetchRequest,
            });
            using DatabricksConnection connection = new DatabricksConnection(props);

            TExecuteStatementReq req = new TExecuteStatementReq { CanDownloadResult = true };
            bool applied = connection.TrySetGetDirectResults(req);

            Assert.True(applied);
            Assert.NotNull(req.GetDirectResults);
            Assert.Equal(expectedMaxBytes, req.GetDirectResults!.MaxBytes);
        }

        [Fact]
        public void TrySetGetDirectResults_WhenScalingEnabled_DoesNotScaleNonCloudFetchOrMetadataRequests()
        {
            Dictionary<string, string> props = CreateBaseProperties(new Dictionary<string, string>
            {
                [DatabricksParameters.ScaleDirectResultMaxBytesForCloudFetch] = "true",
                [DatabricksParameters.CloudFetchParallelDownloads] = "16",
            });
            using DatabricksConnection connection = new DatabricksConnection(props);

            IRequest[] nonCloudFetchRequests = new IRequest[]
            {
                new TExecuteStatementReq { CanDownloadResult = false },
                new TGetCatalogsReq(),
                new TGetSchemasReq(),
                new TGetTablesReq(),
                new TGetColumnsReq(),
                new TGetPrimaryKeysReq(),
                new TGetCrossReferenceReq(),
                new TGetTableTypesReq(),
            };

            foreach (IRequest request in nonCloudFetchRequests)
            {
                bool applied = connection.TrySetGetDirectResults(request);

                Assert.True(applied);
                Assert.NotNull(request.GetDirectResults);
                Assert.Equal(10 * MiB, request.GetDirectResults!.MaxBytes);
            }
        }

        [Theory]
        [InlineData("10MB", "true", 10 * MiB)]       // explicit 10MB beats scaling flag
        [InlineData("64MB", "true", 64 * MiB)]       // explicit 64MB beats scaling flag
        [InlineData("200MB", "false", 200 * MiB)]    // explicit override works when scaling is off
        [InlineData("1024KB", "true", 1024 * 1024L)] // KB suffix
        [InlineData("1GB", "true", 1024 * MiB)]      // GB suffix
        [InlineData("10485760", "true", 10 * MiB)]   // plain bytes
        public void DirectResultMaxBytes_ExplicitOverrideAlwaysWins(
            string explicitValue,
            string scaleFlag,
            long expectedMaxBytes)
        {
            Dictionary<string, string> props = CreateBaseProperties(new Dictionary<string, string>
            {
                [DatabricksParameters.ScaleDirectResultMaxBytesForCloudFetch] = scaleFlag,
                [DatabricksParameters.CloudFetchParallelDownloads] = "16",
                [DatabricksParameters.DirectResultMaxBytes] = explicitValue,
            });
            using DatabricksConnection connection = new DatabricksConnection(props);

            TExecuteStatementReq cloudFetchReq = new TExecuteStatementReq { CanDownloadResult = true };
            bool applied = connection.TrySetGetDirectResults(cloudFetchReq);

            Assert.True(applied);
            Assert.NotNull(cloudFetchReq.GetDirectResults);
            Assert.Equal(expectedMaxBytes, cloudFetchReq.GetDirectResults!.MaxBytes);
        }

        [Fact]
        public void TrySetGetDirectResults_WhenDirectResultsDisabled_ReturnsFalseEvenWhenScalingEnabled()
        {
            Dictionary<string, string> props = CreateBaseProperties(new Dictionary<string, string>
            {
                [DatabricksParameters.EnableDirectResults] = "false",
                [DatabricksParameters.ScaleDirectResultMaxBytesForCloudFetch] = "true",
            });
            using DatabricksConnection connection = new DatabricksConnection(props);

            TExecuteStatementReq req = new TExecuteStatementReq { CanDownloadResult = true };
            bool applied = connection.TrySetGetDirectResults(req);

            Assert.False(applied);
            Assert.Null(req.GetDirectResults);
        }

        [Fact]
        public void DatabricksStatement_HonorsStatementLevelCloudFetchAndByteLimitOverrides()
        {
            Dictionary<string, string> props = CreateBaseProperties(new Dictionary<string, string>
            {
                [DatabricksParameters.ScaleDirectResultMaxBytesForCloudFetch] = "true",
                [DatabricksParameters.CloudFetchParallelDownloads] = "3",
            });
            using DatabricksConnection connection = new DatabricksConnection(props);

            // Default CloudFetch statement -> (3 + 1) * 20MB = 80MB
            using (TestableDatabricksStatement stmt = new TestableDatabricksStatement(connection))
            {
                TExecuteStatementReq req = new TExecuteStatementReq();
                stmt.ApplyStatementProperties(req);
                Assert.True(req.CanDownloadResult);
                Assert.Equal(80 * MiB, req.GetDirectResults!.MaxBytes);
            }

            // Statement-level CloudFetch disabled -> stays at 10MB
            using (TestableDatabricksStatement stmt = new TestableDatabricksStatement(connection))
            {
                stmt.SetOption(DatabricksParameters.UseCloudFetch, "false");
                TExecuteStatementReq req = new TExecuteStatementReq();
                stmt.ApplyStatementProperties(req);
                Assert.False(req.CanDownloadResult);
                Assert.Equal(10 * MiB, req.GetDirectResults!.MaxBytes);
            }

            // Statement-level MaxBytesPerFile=10MB -> (3 + 1) * 10MB = 40MB
            using (TestableDatabricksStatement stmt = new TestableDatabricksStatement(connection))
            {
                stmt.SetOption(DatabricksParameters.MaxBytesPerFile, "10MB");
                TExecuteStatementReq req = new TExecuteStatementReq();
                stmt.ApplyStatementProperties(req);
                Assert.Equal(40 * MiB, req.GetDirectResults!.MaxBytes);
            }

            // Statement-level MaxBytesPerFetchRequest=50MB -> clamped to 50MB
            using (TestableDatabricksStatement stmt = new TestableDatabricksStatement(connection))
            {
                stmt.SetOption(DatabricksParameters.MaxBytesPerFetchRequest, "50MB");
                TExecuteStatementReq req = new TExecuteStatementReq();
                stmt.ApplyStatementProperties(req);
                Assert.Equal(50 * MiB, req.GetDirectResults!.MaxBytes);
            }

            // Statement-level MaxBytesPerFetchRequest=0 (no limit) -> 80MB, never 0
            using (TestableDatabricksStatement stmt = new TestableDatabricksStatement(connection))
            {
                stmt.SetOption(DatabricksParameters.MaxBytesPerFetchRequest, "0");
                TExecuteStatementReq req = new TExecuteStatementReq();
                stmt.ApplyStatementProperties(req);
                Assert.Equal(80 * MiB, req.GetDirectResults!.MaxBytes);
            }
        }

        [Theory]
        [InlineData("0", typeof(ArgumentOutOfRangeException))]
        [InlineData("-1", typeof(ArgumentOutOfRangeException))]
        [InlineData("-10MB", typeof(ArgumentOutOfRangeException))]
        [InlineData("notanumber", typeof(ArgumentException))]
        [InlineData("", typeof(ArgumentException))]
        [InlineData("999999999999GB", typeof(ArgumentException))]
        public void DirectResultMaxBytes_InvalidLocalValue_Throws(string invalidValue, Type expectedException)
        {
            Dictionary<string, string> props = CreateBaseProperties(new Dictionary<string, string>
            {
                [DatabricksParameters.DirectResultMaxBytes] = invalidValue,
            });

            Assert.Throws(expectedException, () => new DatabricksConnection(props));
        }

        [Theory]
        [InlineData("null")]
        [InlineData("yes")]
        [InlineData("1")]
        [InlineData("")]
        public void ScaleDirectResultMaxBytesForCloudFetch_InvalidLocalValue_Throws(string invalidValue)
        {
            Dictionary<string, string> props = CreateBaseProperties(new Dictionary<string, string>
            {
                [DatabricksParameters.ScaleDirectResultMaxBytesForCloudFetch] = invalidValue,
            });

            Assert.Throws<ArgumentException>(() => new DatabricksConnection(props));
        }
    }
}
