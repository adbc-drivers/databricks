/*
* Copyright (c) 2025 ADBC Drivers Contributors
*
* This file has been modified from its original version, which is
* under the Apache License:
*
* Licensed to the Apache Software Foundation (ASF) under one
* or more contributor license agreements.  See the NOTICE file
* distributed with this work for additional information
* regarding copyright ownership.  The ASF licenses this file
* to you under the Apache License, Version 2.0 (the
* "License"); you may not use this file except in compliance
* with the License.  You may obtain a copy of the License at
*
*    http://www.apache.org/licenses/LICENSE-2.0
*
* Unless required by applicable law or agreed to in writing, software
* distributed under the License is distributed on an "AS IS" BASIS,
* WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
* See the License for the specific language governing permissions and
* limitations under the License.
*/

using System;
using System.Text;
using System.Text.Json;

namespace AdbcDrivers.Databricks.Auth
{
    /// <summary>
    /// Utility class for decoding JWT tokens and extracting claims.
    /// </summary>
    internal static class JwtTokenDecoder
    {
        /// <summary>
        /// Tries to parse a JWT token and extract its expiration time.
        /// </summary>
        /// <param name="token">The JWT token to parse.</param>
        /// <param name="expiryTime">The extracted expiration time, if successful.</param>
        /// <returns>True if the expiration time was successfully extracted, false otherwise.</returns>
        public static bool TryGetExpirationTime(string token, out DateTime expiryTime)
        {
            expiryTime = DateTime.MinValue;

            try
            {
                // JWT tokens have three parts separated by dots: header.payload.signature
                string[] parts = token.Split('.');
                if (parts.Length != 3)
                {
                    return false;
                }

                string payload = DecodeBase64Url(parts[1]);

                using JsonDocument jsonDoc = JsonDocument.Parse(payload);

                if (!jsonDoc.RootElement.TryGetProperty("exp", out JsonElement expElement))
                {
                    return false;
                }

                // The exp claim is a Unix timestamp (seconds since epoch)
                if (!expElement.TryGetInt64(out long expSeconds))
                {
                    return false;
                }

                expiryTime = DateTimeOffset.FromUnixTimeSeconds(expSeconds).UtcDateTime;
                return true;
            }
            catch
            {
                return false;
            }
        }

        /// <summary>
        /// Tries to extract the issuer (iss) claim from a JWT token.
        /// </summary>
        /// <param name="token">The JWT token to parse.</param>
        /// <param name="issuer">The extracted issuer, if successful.</param>
        /// <returns>True if the issuer was successfully extracted, false otherwise.</returns>
        public static bool TryGetIssuer(string token, out string issuer)
        {
            issuer = string.Empty;

            try
            {
                string[] parts = token.Split('.');
                if (parts.Length != 3)
                {
                    return false;
                }

                string payload = DecodeBase64Url(parts[1]);
                using JsonDocument jsonDoc = JsonDocument.Parse(payload);

                if (!jsonDoc.RootElement.TryGetProperty("iss", out JsonElement issElement))
                {
                    return false;
                }

                issuer = issElement.GetString() ?? string.Empty;
                return !string.IsNullOrEmpty(issuer);
            }
            catch
            {
                return false;
            }
        }

        /// <summary>
        /// Tries to extract a claim from a JWT token as a string. String claims are returned as-is;
        /// numeric claims are returned in their raw JSON representation.
        /// </summary>
        /// <param name="token">The JWT token to parse.</param>
        /// <param name="claimName">The name of the claim to extract.</param>
        /// <param name="value">The extracted claim value, if successful.</param>
        /// <returns>True if the claim exists and is a non-empty string or a number, false otherwise.</returns>
        public static bool TryGetClaimAsString(string token, string claimName, out string value)
        {
            value = string.Empty;

            try
            {
                string[] parts = token.Split('.');
                if (parts.Length != 3)
                {
                    return false;
                }

                string payload = DecodeBase64Url(parts[1]);
                using JsonDocument jsonDoc = JsonDocument.Parse(payload);

                if (!jsonDoc.RootElement.TryGetProperty(claimName, out JsonElement claimElement))
                {
                    return false;
                }

                switch (claimElement.ValueKind)
                {
                    case JsonValueKind.String:
                        value = claimElement.GetString() ?? string.Empty;
                        break;
                    case JsonValueKind.Number:
                        value = claimElement.GetRawText();
                        break;
                    default:
                        return false;
                }

                return !string.IsNullOrEmpty(value);
            }
            catch
            {
                return false;
            }
        }

        /// <summary>
        /// Returns whether the token carries the requested assumed group.
        /// </summary>
        public static bool TokenAssumesGroup(string token, string assumeGroup) =>
            TryGetClaimAsString(token, "ag", out string tokenGroup) && tokenGroup == assumeGroup;

        /// <summary>
        /// Rejects an unscoped or incorrectly scoped token before it can be used or cached.
        /// </summary>
        public static void EnsureAssumesGroup(string token, string assumeGroup)
        {
            if (!TokenAssumesGroup(token, assumeGroup))
            {
                throw new DatabricksException(
                    "The server returned a token without the requested assumed group. " +
                    "The workspace may not have the assume group (RBAC) preview enabled; " +
                    "the driver refuses to run as the un-scoped principal.",
                    Apache.Arrow.Adbc.AdbcStatusCode.Unauthorized);
            }
        }

        /// <summary>
        /// Decodes a base64url encoded string to a regular string.
        /// </summary>
        /// <param name="base64Url">The base64url encoded string.</param>
        /// <returns>The decoded string.</returns>
        private static string DecodeBase64Url(string base64Url)
        {
            // Convert base64url to base64
            string base64 = base64Url
                .Replace('-', '+')
                .Replace('_', '/');

            // Add padding if needed
            switch (base64.Length % 4)
            {
                case 2: base64 += "=="; break;
                case 3: base64 += "="; break;
            }

            byte[] bytes = Convert.FromBase64String(base64);

            return Encoding.UTF8.GetString(bytes);
        }
    }
}
