#!/usr/bin/env bash
#
# Copyright (c) 2026 ADBC Drivers Contributors
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#         http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

# Publishes the Databricks driver as a NativeAOT shared library and runs the native tests
# against it. The library only exists after `dotnet publish`, so the native tests skip in the
# normal `dotnet test` pass. They need the published library's path in
# ADBC_TEST_AOT_FIXTURE_PATH.
#
# Usage: csharp_native.sh <workspace> <rid>
#   <rid>  e.g. win-x64, linux-x64, osx-arm64

set -ex

workspace=${1}
rid=${2}

native_project=${workspace}/csharp/src/AdbcDrivers.Databricks.Native/AdbcDrivers.Databricks.Native.csproj
tests_project=${workspace}/csharp/test/AdbcDrivers.Databricks.Native.Tests/AdbcDrivers.Databricks.Native.Tests.csproj
publish_dir=${workspace}/csharp/artifacts/native-library

# 1. NativeAOT-publish the shared library for this RID. Warnings are errors, so a trim or AOT
#    warning fails here.
dotnet publish "${native_project}" -c Release -r "${rid}" -o "${publish_dir}"

# 2. Locate the published shared library by name. NativeAOT names it after the assembly, with the
#    platform's extension and no "lib" prefix. Don't match *.dll: on Windows the publish output
#    also holds aspnetcorev2_inprocess.dll, the ASP.NET Core IIS module. It comes from
#    ApacheThrift's reference to the ASP.NET Core shared framework, and the driver doesn't use it.
fixture=
for library in adbc_driver_databricks.so adbc_driver_databricks.dylib adbc_driver_databricks.dll; do
  if [ -f "${publish_dir}/${library}" ]; then
    fixture=${publish_dir}/${library}
  fi
done
if [ -z "${fixture}" ]; then
  echo "No adbc_driver_databricks.{so,dylib,dll} found under ${publish_dir}" >&2
  exit 1
fi

# 3. Run the native tests against the freshly published library.
ADBC_TEST_AOT_FIXTURE_PATH="${fixture}" \
  dotnet test "${tests_project}" -c Release
