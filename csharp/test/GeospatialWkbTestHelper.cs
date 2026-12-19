/*
* Copyright (c) 2026 ADBC Drivers Contributors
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
using System.Text;

namespace AdbcDrivers.Databricks.Tests
{
    internal static class GeospatialWkbTestHelper
    {
        internal static string ToWkt(ReadOnlySpan<byte> wkb)
        {
            GeospatialWkb.PooledByteWriter writer = new GeospatialWkb.PooledByteWriter(Math.Max(64, wkb.Length * 2));
            try
            {
                GeospatialWkb.WriteWktUtf8(wkb, ref writer);
                return Encoding.UTF8.GetString(writer.WrittenSpan.ToArray());
            }
            finally
            {
                writer.Dispose();
            }
        }

        internal static byte[] ToWkb(string ewkt, int defaultSrid, out int srid)
        {
            byte[] utf8 = Encoding.UTF8.GetBytes(ewkt ?? string.Empty);
            GeospatialWkb.PooledByteWriter writer = new GeospatialWkb.PooledByteWriter(64);
            try
            {
                GeospatialWkb.WriteWkbFromEwkt(utf8, defaultSrid, embedEwkb: false, out srid, ref writer);
                return writer.WrittenSpan.ToArray();
            }
            finally
            {
                writer.Dispose();
            }
        }

        internal static byte[] ToEwkb(ReadOnlySpan<byte> wkb, int srid)
        {
            byte[] output = new byte[checked(wkb.Length + sizeof(uint))];
            GeospatialWkb.WriteEwkb(wkb, srid, output);
            return output;
        }
    }
}
