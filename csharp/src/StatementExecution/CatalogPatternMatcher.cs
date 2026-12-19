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
using System.Runtime.CompilerServices;

namespace AdbcDrivers.Databricks.StatementExecution
{
    /// <summary>
    /// Pre-parsed SQL LIKE matcher for catalog pattern filtering.
    /// Matches anchored <c>^...$</c> (non-<c>Singleline</c>) <c>RegexOptions.CultureInvariant | RegexOptions.IgnoreCase</c>
    /// semantics when the system ICU matches the runtime's Unicode version (on .NET 10 with ICU 74,
    /// 10 Unicode 16 BMP code-point pairs differ between <see cref="char.ToLowerInvariant"/> and <c>Regex</c>),
    /// running in O(N*M) worst-case time with zero per-row allocations.
    /// </summary>
    internal sealed class CatalogPatternMatcher
    {
        private static readonly CatalogPatternMatcher s_empty = new CatalogPatternMatcher(PatternKind.Exact, string.Empty, null);
        private static readonly CatalogPatternMatcher s_matchAll = new CatalogPatternMatcher(PatternKind.MatchAll, null, null);

        private readonly PatternKind _kind;
        private readonly bool _isAsciiWithoutK;
        private readonly string? _literal;
        private readonly PatternToken[]? _tokens;

        private enum PatternKind : byte
        {
            MatchAll = 0,
            Exact = 1,
            Prefix = 2,
            Suffix = 3,
            Contains = 4,
            General = 5,
        }

        private enum TokenKind : byte
        {
            Literal = 0,
            Underscore = 1,
            Percent = 2,
        }

        private readonly struct PatternToken
        {
            internal PatternToken(TokenKind kind, char value)
            {
                Kind = kind;
                Value = value;
            }

            internal TokenKind Kind { get; }
            internal char Value { get; }
        }

        private CatalogPatternMatcher(PatternKind kind, string? literal, PatternToken[]? tokens, bool isAsciiWithoutK = false)
        {
            _kind = kind;
            _literal = literal;
            _tokens = tokens;
            _isAsciiWithoutK = isAsciiWithoutK;
        }

        internal static CatalogPatternMatcher Compile(string pattern)
        {
            if (pattern.Length == 0)
            {
                return s_empty;
            }

            PatternToken[] parsed = new PatternToken[pattern.Length];
            int tokenCount = 0;
            int percentCount = 0;
            int underscoreCount = 0;
            bool hasLiteralNewline = false;
            bool escaped = false;

            for (int i = 0; i < pattern.Length; i++)
            {
                char ch = pattern[i];
                if (!escaped && ch == '\\')
                {
                    escaped = true;
                    continue;
                }

                if (!escaped && ch == '%')
                {
                    if (tokenCount == 0 || parsed[tokenCount - 1].Kind != TokenKind.Percent)
                    {
                        parsed[tokenCount++] = new PatternToken(TokenKind.Percent, '\0');
                        percentCount++;
                    }
                }
                else if (!escaped && ch == '_')
                {
                    parsed[tokenCount++] = new PatternToken(TokenKind.Underscore, '\0');
                    underscoreCount++;
                }
                else
                {
                    char lowered = char.ToLowerInvariant(ch);
                    if (lowered == '\n')
                    {
                        hasLiteralNewline = true;
                    }
                    parsed[tokenCount++] = new PatternToken(TokenKind.Literal, lowered);
                }

                escaped = false;
            }

            if (escaped)
            {
                parsed[tokenCount++] = new PatternToken(TokenKind.Literal, '\\');
            }

            if (tokenCount == 0)
            {
                return s_empty;
            }

            if (tokenCount == 1 && parsed[0].Kind == TokenKind.Percent)
            {
                return s_matchAll;
            }

            if (underscoreCount == 0)
            {
                if (percentCount == 0)
                {
                    string literal = ExtractLiteral(parsed, 0, tokenCount, out bool isAsciiWithoutK);
                    return new CatalogPatternMatcher(PatternKind.Exact, literal, null, isAsciiWithoutK);
                }

                if (percentCount == 1 && parsed[tokenCount - 1].Kind == TokenKind.Percent)
                {
                    string literal = ExtractLiteral(parsed, 0, tokenCount - 1, out bool isAsciiWithoutK);
                    return new CatalogPatternMatcher(PatternKind.Prefix, literal, null, isAsciiWithoutK);
                }

                if (percentCount == 1 && parsed[0].Kind == TokenKind.Percent)
                {
                    string literal = ExtractLiteral(parsed, 1, tokenCount - 1, out bool isAsciiWithoutK);
                    return new CatalogPatternMatcher(PatternKind.Suffix, literal, null, isAsciiWithoutK);
                }

                if (percentCount == 2
                    && parsed[0].Kind == TokenKind.Percent
                    && parsed[tokenCount - 1].Kind == TokenKind.Percent
                    && !hasLiteralNewline)
                {
                    string literal = ExtractLiteral(parsed, 1, tokenCount - 2, out bool isAsciiWithoutK);
                    return new CatalogPatternMatcher(PatternKind.Contains, literal, null, isAsciiWithoutK);
                }
            }

            if (tokenCount != parsed.Length)
            {
                Array.Resize(ref parsed, tokenCount);
            }

            return new CatalogPatternMatcher(PatternKind.General, null, parsed);
        }

        internal bool IsMatch(string input)
        {
            if (IsMatchCore(input, input.Length))
            {
                return true;
            }

            // Preserve .NET Regex("^...$") anchor semantics: '$' also matches before a single trailing '\n'.
            return input.Length > 0
                && input[input.Length - 1] == '\n'
                && IsMatchCore(input, input.Length - 1);
        }

        private bool IsMatchCore(string input, int length)
        {
            switch (_kind)
            {
                case PatternKind.MatchAll:
                    return !ContainsNewline(input, 0, length);

                case PatternKind.Exact:
                {
                    string exact = _literal!;
                    return length == exact.Length && EqualsLoweredAt(input, 0, exact, 0);
                }

                case PatternKind.Prefix:
                {
                    string prefix = _literal!;
                    return length >= prefix.Length
                        && EqualsLoweredAt(input, 0, prefix, 0)
                        && !ContainsNewline(input, prefix.Length, length - prefix.Length);
                }

                case PatternKind.Suffix:
                {
                    string suffix = _literal!;
                    int prefixLength = length - suffix.Length;
                    return prefixLength >= 0
                        && EqualsLoweredAt(input, prefixLength, suffix, 0)
                        && !ContainsNewline(input, 0, prefixLength);
                }

                case PatternKind.Contains:
                {
                    string needle = _literal!;
                    return length >= needle.Length
                        && IndexOfLowered(input, length, needle, _isAsciiWithoutK) >= 0
                        && !ContainsNewline(input, 0, length);
                }

                default:
                    return MatchGeneral(input, length);
            }
        }

        private bool MatchGeneral(string input, int length)
        {
            PatternToken[] tokens = _tokens!;
            int tokenCount = tokens.Length;
            int pi = 0;
            int ti = 0;
            int starPi = -1;
            int starTi = 0;

            while (ti < length)
            {
                if (pi < tokenCount)
                {
                    PatternToken token = tokens[pi];
                    if (token.Kind == TokenKind.Percent)
                    {
                        starPi = pi++;
                        starTi = ti;
                        continue;
                    }

                    char ch = input[ti];
                    if (token.Kind == TokenKind.Underscore ? ch != '\n' : CharEquals(token.Value, ch))
                    {
                        pi++;
                        ti++;
                        continue;
                    }
                }

                if (starPi >= 0 && input[starTi] != '\n')
                {
                    pi = starPi + 1;
                    ti = ++starTi;
                    continue;
                }

                return false;
            }

            while (pi < tokenCount && tokens[pi].Kind == TokenKind.Percent)
            {
                pi++;
            }

            return pi == tokenCount;
        }

        private static string ExtractLiteral(PatternToken[] tokens, int start, int length, out bool isAsciiWithoutK)
        {
            char[] chars = new char[length];
            bool asciiWithoutK = true;
            for (int i = 0; i < length; i++)
            {
                char ch = tokens[start + i].Value;
                chars[i] = ch;
                // U+212A (Kelvin sign) is the only non-ASCII char whose ToLowerInvariant is ASCII ('k').
                if (ch > 0x7F || ch == 'k')
                {
                    asciiWithoutK = false;
                }
            }

            isAsciiWithoutK = asciiWithoutK;
            return new string(chars);
        }

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        private static bool ContainsNewline(string input, int start, int count)
        {
#if NET8_0_OR_GREATER
            return input.AsSpan(start, count).IndexOf('\n') >= 0;
#else
            return count > 0 && input.IndexOf('\n', start, count) >= 0;
#endif
        }

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        private static bool CharEquals(char lowerPatternChar, char inputChar)
        {
            if (inputChar == lowerPatternChar)
            {
                return true;
            }

            if (inputChar <= 0x7F)
            {
                return (uint)(inputChar - 'A') <= ('Z' - 'A')
                    && (char)(inputChar | 0x20) == lowerPatternChar;
            }

            // Matches RegexOptions.CultureInvariant | RegexOptions.IgnoreCase equivalence.
            return char.ToLowerInvariant(inputChar) == lowerPatternChar;
        }

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        private static bool EqualsLoweredAt(string input, int inputOffset, string literal, int literalOffset)
        {
            for (int i = literalOffset; i < literal.Length; i++)
            {
                if (!CharEquals(literal[i], input[inputOffset + i - literalOffset]))
                {
                    return false;
                }
            }

            return true;
        }

        private static int IndexOfLowered(string input, int length, string literal, bool isAsciiWithoutK)
        {
            if (isAsciiWithoutK)
            {
#if NET8_0_OR_GREATER
                return input.AsSpan(0, length).IndexOf(literal.AsSpan(), StringComparison.OrdinalIgnoreCase);
#else
                return input.IndexOf(literal, 0, length, StringComparison.OrdinalIgnoreCase);
#endif
            }

            int litLen = literal.Length;
            int maxStart = length - litLen;
            char firstLower = literal[0];
            for (int i = 0; i <= maxStart; i++)
            {
                if (CharEquals(firstLower, input[i]) && EqualsLoweredAt(input, i + 1, literal, 1))
                {
                    return i;
                }
            }

            return -1;
        }
    }
}
