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

using System.Runtime.InteropServices;
using Apache.Arrow.Adbc;
using Apache.Arrow.Adbc.C;

namespace AdbcDrivers.Databricks.Native
{
    /// <summary>
    /// Native entry points exposed by the NativeAOT-published shared library.
    ///
    /// <para>Both entry points create a new <see cref="DatabricksDriver"/> and
    /// hand it to <see cref="CAdbcDriverExporter.AdbcDriverInit"/>. The library
    /// contains only this driver, so <c>AdbcDriverDatabricksInit</c> and the
    /// generic <c>AdbcDriverInit</c> are interchangeable. Hosts that look up the
    /// driver by name use <c>AdbcDriverDatabricksInit</c>; hosts that expect the
    /// generic symbol use <c>AdbcDriverInit</c>.</para>
    ///
    /// <para>Each load creates one driver instance. The exporter owns it through a
    /// GCHandle on the CAdbcDriver and disposes it when the driver is released.</para>
    /// </summary>
    public static unsafe class DriverInit
    {
        [UnmanagedCallersOnly(EntryPoint = "AdbcDriverDatabricksInit")]
        public static AdbcStatusCode AdbcDriverDatabricksInit(int version, CAdbcDriver* driver, CAdbcError* error)
        {
            return CAdbcDriverExporter.AdbcDriverInit(version, driver, error, new DatabricksDriver());
        }

        [UnmanagedCallersOnly(EntryPoint = "AdbcDriverInit")]
        public static AdbcStatusCode AdbcDriverInit(int version, CAdbcDriver* driver, CAdbcError* error)
        {
            return CAdbcDriverExporter.AdbcDriverInit(version, driver, error, new DatabricksDriver());
        }
    }
}
