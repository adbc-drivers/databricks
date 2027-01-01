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

# Assembles the multi-RID NativeAOT Databricks driver package. Each RID's shared library is built
# on its own OS runner by csharp_native.sh and uploaded as an artifact named
# native-library-<rid>. This script stages those libraries under runtimes/<rid>/native/ and runs
# `dotnet pack -p:IsPackagingPipeline=true` to produce a single .nupkg. NativeAOT can't
# cross-compile, which is why the libraries are gathered here rather than built in one pass.
#
# Usage: csharp_native_pack.sh <workspace> <artifacts-dir> <out-dir>
#   <artifacts-dir>  holds the downloaded artifacts, one dir per RID:
#                    <artifacts-dir>/native-library-<rid>/<lib>
#   <out-dir>        where the .nupkg is written

set -ex

workspace=${1}
artifacts_dir=${2}
out_dir=${3}

project_dir=${workspace}/csharp/src/AdbcDrivers.Databricks.Native
project=${project_dir}/AdbcDrivers.Databricks.Native.csproj
runtimes_dir=${project_dir}/runtimes

# Stage each downloaded native library at runtimes/<rid>/native/<lib>, the layout the project's
# pack step (and NuGet) expects. Start clean so a rerun doesn't carry stale RIDs into the package.
# Copy only the driver library, by name, so nothing else in an artifact reaches the package. The
# Windows publish output also holds aspnetcorev2_inprocess.dll (see csharp_native.sh).
rm -rf "${runtimes_dir}"
staged=0
for dir in "${artifacts_dir}"/native-library-*; do
  [ -d "${dir}" ] || continue
  rid=${dir##*/native-library-}
  library_file=
  for library in adbc_driver_databricks.so adbc_driver_databricks.dylib adbc_driver_databricks.dll; do
    if [ -f "${dir}/${library}" ]; then
      library_file=${dir}/${library}
    fi
  done
  if [ -z "${library_file}" ]; then
    echo "No adbc_driver_databricks.{so,dylib,dll} in ${dir}" >&2
    exit 1
  fi
  mkdir -p "${runtimes_dir}/${rid}/native"
  cp "${library_file}" "${runtimes_dir}/${rid}/native/"
  staged=$((staged + 1))
done
if [ "${staged}" -eq 0 ]; then
  echo "No native-library-<rid> directories under ${artifacts_dir}" >&2
  exit 1
fi

dotnet pack "${project}" -c Release -p:IsPackagingPipeline=true -o "${out_dir}"
