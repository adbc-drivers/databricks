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
using System.Collections.Generic;
using System.IO;
using System.Net;
using System.Net.Sockets;
using System.Text;
using System.Threading.Tasks;

namespace AdbcDrivers.Databricks.Native.Tests
{
    /// <summary>
    /// A minimal HTTP/1.1 server on a loopback port. It records each request line and answers
    /// with 400 Bad Request, so the native driver fails fast once it has built and sent a real
    /// request. Ported from the NativeAOT compatibility app removed in 43e23ff4.
    /// </summary>
    internal sealed class StubServer : IDisposable
    {
        private const int MaxHeaderBytes = 64 * 1024;

        private static readonly byte[] s_response = Encoding.ASCII.GetBytes(
            "HTTP/1.1 400 Bad Request\r\nContent-Length: 0\r\nConnection: close\r\n\r\n");

        private readonly TcpListener _listener = new TcpListener(IPAddress.Loopback, 0);
        private readonly List<string> _requestLines = new List<string>();

        internal StubServer()
        {
            _listener.Start();
            _ = AcceptLoopAsync();
        }

        internal int Port => ((IPEndPoint)_listener.LocalEndpoint).Port;

        internal bool HasRequest(string method, string path)
        {
            string prefix = $"{method} {path} ";
            lock (_requestLines)
            {
                return _requestLines.Exists(line => line.StartsWith(prefix, StringComparison.Ordinal));
            }
        }

        internal string Describe()
        {
            lock (_requestLines)
            {
                return _requestLines.Count == 0 ? "(none)" : string.Join("; ", _requestLines);
            }
        }

        public void Dispose() => _listener.Stop();

        private async Task AcceptLoopAsync()
        {
            while (true)
            {
                TcpClient client;
                try
                {
                    client = await _listener.AcceptTcpClientAsync().ConfigureAwait(false);
                }
                catch (Exception ex) when (ex is ObjectDisposedException || ex is SocketException || ex is InvalidOperationException)
                {
                    return;
                }
                _ = HandleAsync(client);
            }
        }

        private async Task HandleAsync(TcpClient client)
        {
            using (client)
            {
                try
                {
                    NetworkStream stream = client.GetStream();
                    string headers = await ReadHeadersAsync(stream).ConfigureAwait(false);
                    await DrainBodyAsync(stream, GetContentLength(headers)).ConfigureAwait(false);
                    lock (_requestLines)
                    {
                        _requestLines.Add(headers.Split("\r\n")[0]);
                    }
                    await stream.WriteAsync(s_response).ConfigureAwait(false);
                }
                catch (Exception ex) when (ex is IOException || ex is SocketException || ex is ObjectDisposedException)
                {
                    // The driver closed the connection before the exchange finished.
                }
            }
        }

        private static async Task<string> ReadHeadersAsync(NetworkStream stream)
        {
            List<byte> bytes = new List<byte>();
            byte[] next = new byte[1];
            while (bytes.Count < MaxHeaderBytes && !EndsWithBlankLine(bytes))
            {
                if (await stream.ReadAsync(next).ConfigureAwait(false) == 0)
                {
                    break;
                }
                bytes.Add(next[0]);
            }
            return Encoding.ASCII.GetString(bytes.ToArray());
        }

        private static bool EndsWithBlankLine(List<byte> bytes)
        {
            int count = bytes.Count;
            return count >= 4
                && bytes[count - 4] == '\r' && bytes[count - 3] == '\n'
                && bytes[count - 2] == '\r' && bytes[count - 1] == '\n';
        }

        private static int GetContentLength(string headers)
        {
            foreach (string line in headers.Split("\r\n"))
            {
                int colon = line.IndexOf(':');
                if (colon > 0
                    && line.Substring(0, colon).Trim().Equals("Content-Length", StringComparison.OrdinalIgnoreCase)
                    && int.TryParse(line.Substring(colon + 1).Trim(), out int length))
                {
                    return length;
                }
            }
            return 0;
        }

        // Read the request body before answering so the client isn't reset mid-send.
        private static async Task DrainBodyAsync(NetworkStream stream, int length)
        {
            byte[] buffer = new byte[8192];
            int remaining = length;
            while (remaining > 0)
            {
                int read = await stream.ReadAsync(buffer.AsMemory(0, Math.Min(buffer.Length, remaining))).ConfigureAwait(false);
                if (read == 0)
                {
                    break;
                }
                remaining -= read;
            }
        }
    }
}
