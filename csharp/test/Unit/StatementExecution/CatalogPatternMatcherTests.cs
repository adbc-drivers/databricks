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
using System.Diagnostics;
using System.Globalization;
using System.Text;
using System.Text.RegularExpressions;
using System.Threading.Tasks;
using AdbcDrivers.Databricks.StatementExecution;
using Xunit;

namespace AdbcDrivers.Databricks.Tests.Unit.StatementExecution
{
    public class CatalogPatternMatcherTests
    {
        private static bool ReferenceRegexMatch(string pattern, string catalog)
        {
            StringBuilder regex = new StringBuilder("^");
            bool escaped = false;
            foreach (char character in pattern)
            {
                if (!escaped && character == '\\')
                {
                    escaped = true;
                    continue;
                }
                regex.Append(!escaped && character == '%' ? ".*"
                    : !escaped && character == '_' ? "."
                    : Regex.Escape(character.ToString()));
                escaped = false;
            }
            if (escaped) regex.Append(Regex.Escape("\\"));
            regex.Append('$');
            return Regex.IsMatch(
                catalog,
                regex.ToString(),
                RegexOptions.CultureInvariant | RegexOptions.IgnoreCase,
                TimeSpan.FromSeconds(1));
        }

        [Fact]
        public void CatalogFilter_NullDefaultAndExactSemantics()
        {
            CatalogFilter defaultFilter = default;
            Assert.True(MetadataRowReader.MatchesCatalog(defaultFilter, null));
            Assert.True(MetadataRowReader.MatchesCatalog(defaultFilter, "main"));
            Assert.True(MetadataRowReader.MatchesCatalog(CatalogFilter.Exact(null), null));
            Assert.True(MetadataRowReader.MatchesCatalog(CatalogFilter.Pattern(null), null));
            Assert.True(MetadataRowReader.MatchesCatalog(CatalogFilter.Pattern(null), "main"));

            Assert.False(MetadataRowReader.MatchesCatalog(CatalogFilter.Pattern("%"), null));
            Assert.False(MetadataRowReader.MatchesCatalog(CatalogFilter.Pattern(""), null));
            Assert.False(MetadataRowReader.MatchesCatalog(CatalogFilter.Exact("main"), null));

            // Exact filter does not expand wildcards or match trailing '\n'.
            Assert.True(MetadataRowReader.MatchesCatalog(CatalogFilter.Exact("foo_bar"), "FOO_BAR"));
            Assert.False(MetadataRowReader.MatchesCatalog(CatalogFilter.Exact("foo_bar"), "fooxbar"));
            Assert.False(MetadataRowReader.MatchesCatalog(CatalogFilter.Exact("main"), "main\n"));
        }

        [Theory]
        // MatchAll variants
        [InlineData("%", "", true)]
        [InlineData("%", "main", true)]
        [InlineData("%%", "main", true)]
        [InlineData("%%%", "main\n", true)]
        [InlineData("%", "\n", true)]
        [InlineData("%", "\n\n", false)]
        [InlineData("%", "a\nb", false)]
        [InlineData("%", "a\rb", true)]
        [InlineData("%", "a\r\nb", false)]
        // Exact literal patterns (no unescaped wildcards)
        [InlineData("", "", true)]
        [InlineData("", "a", false)]
        [InlineData("", "\n", true)]
        [InlineData("", "\n\n", false)]
        [InlineData("main", "MAIN", true)]
        [InlineData("main", "main\n", true)]
        [InlineData("main", "main\n\n", false)]
        [InlineData("main", "main\r", false)]
        [InlineData(@"foo\_bar", "FOO_BAR", true)]
        [InlineData(@"foo\_bar", "fooxbar", false)]
        [InlineData(@"foo\%bar", "foo%bar", true)]
        [InlineData(@"foo\%bar", "fooxbar", false)]
        [InlineData(@"a\", @"a\", true)]
        [InlineData(@"a\\", @"a\", true)]
        [InlineData(@"a\\\", @"a\\", true)]
        [InlineData(@"\", @"\", true)]
        [InlineData(@"a\nb", "anb", true)]
        [InlineData("a\nb", "a\nb", true)]
        [InlineData("a\nb", "a\nb\n", true)]
        [InlineData("a\n", "a\n", true)]
        [InlineData("a\n", "a\n\n", true)]
        [InlineData("a\n", "a\n\n\n", false)]
        // Prefix patterns
        [InlineData("ma%", "main", true)]
        [InlineData("ma%", "MA", true)]
        [InlineData("ma%", "m", false)]
        [InlineData("ma%", "ma_x\n", true)]
        [InlineData("ma%", "ma\nx", false)]
        [InlineData("ma%%", "marketing", true)]
        [InlineData(@"foo\_%", "foo_bar", true)]
        [InlineData(@"foo\_%", "fooxbar", false)]
        [InlineData("a\nb%", "a\nbcd", true)]
        [InlineData("a\nb%", "a\nb\nc", false)]
        // Suffix patterns
        [InlineData("%cat", "cat", true)]
        [InlineData("%cat", "MY_CAT", true)]
        [InlineData("%cat", "ca", false)]
        [InlineData("%cat", "my_cat\n", true)]
        [InlineData("%cat", "my\ncat", false)]
        [InlineData("%%cat", "xcat", true)]
        [InlineData(@"%\_cat", "my_cat", true)]
        [InlineData(@"%\_cat", "myxcat", false)]
        [InlineData("%a\nb", "xxa\nb", true)]
        [InlineData("%a\nb", "x\nxa\nb", false)]
        // Contains patterns (ASCII letters, ASCII non-letters, Kelvin 'k', newlines)
        [InlineData("%abc%", "abc", true)]
        [InlineData("%abc%", "xxABCyy", true)]
        [InlineData("%abc%", "ab", false)]
        [InlineData("%abc%", "aaabc", true)]
        [InlineData("%abc%", "xxabcyy\n", true)]
        [InlineData("%abc%", "x\nxabcyy", false)]
        [InlineData("%abc%", "xxabc\nyy", false)]
        [InlineData("%%abc%%", "zAbCz", true)]
        [InlineData(@"%\_123%", "foo_123_bar", true)]
        [InlineData(@"%\_123%", "foox123bar", false)]
        [InlineData("%123%", "foo123bar", true)]
        [InlineData("%123%", "foo12bar", false)]
        [InlineData("%a\nb%", "xxa\nbyy", true)]
        [InlineData("%a\nb%", "x\nxa\nbyy", false)]
        [InlineData("%a\nb%", "xxa\nb\nyy", false)]
        // General patterns (underscores, multi-percent, mixed)
        [InlineData("_", "a", true)]
        [InlineData("_", "a\n", true)]
        [InlineData("_", "\n", false)]
        [InlineData("_", "\r", true)]
        [InlineData("_", "", false)]
        [InlineData("__", "\U0001F600", true)]
        [InlineData("_", "\U0001F600", false)]
        [InlineData("a_b", "a\nb", false)]
        [InlineData("a_b", "a\rb", true)]
        [InlineData("m%a_b%", "m_data_axb_prod", true)]
        [InlineData("m%a_b%", "m_data_a\nb_prod", false)]
        [InlineData("m%a_b%", "m_data_axb\n", true)]
        [InlineData("m%a_b%", "m_data_axb\nx", false)]
        [InlineData("%a%b%c%", "xxayybzzcww", true)]
        [InlineData("%a%b%c%", "xxayybzz\ncww", false)]
        [InlineData("a%b", "ab", true)]
        [InlineData("a%b", "a\nb", false)]
        [InlineData("a%b", "ab\n", true)]
        [InlineData("a%b", "axxxb", true)]
        [InlineData("a%b%", "ab", true)]
        [InlineData("a%b%%", "ab", true)]
        [InlineData("%a\n%b", "xaa\nyyb", true)]
        [InlineData(@"%a\n%b", "xaanyyb", true)]
        [InlineData(@"a\n%b", "anxxb", true)]
        // Regex metacharacters treated literally
        [InlineData("a.b[0]+(c)$^", "a.b[0]+(c)$^", true)]
        [InlineData("a.b[0]+(c)$^", "axb0c", false)]
        [InlineData("%[a-z]+%", "foo[A-Z]+bar", true)]
        [InlineData("%[a-z]+%", "foobar", false)]
        [InlineData("a|b", "a|b", true)]
        [InlineData("a|b", "a", false)]
        [InlineData("a{2}?", "a{2}?", true)]
        [InlineData("a{2}?", "aa", false)]
        public void MatchesCatalog_PatternEdgeCases_MatchExpectedAndReferenceRegex(
            string pattern, string input, bool expected)
        {
            CatalogFilter filter = CatalogFilter.Pattern(pattern);
            bool actual = MetadataRowReader.MatchesCatalog(filter, input);
            bool reference = ReferenceRegexMatch(pattern, input);

            Assert.Equal(expected, reference);
            Assert.Equal(expected, actual);
        }

        [Fact]
        public void MatchesCatalog_UnicodeAndTurkishCulture_MatchReferenceRegex()
        {
            CultureInfo originalCulture = CultureInfo.CurrentCulture;
            try
            {
                CultureInfo.CurrentCulture = new CultureInfo("tr-TR");

                (string pattern, string input)[] cases =
                {
                    ("i", "I"),
                    ("I", "i"),
                    ("main", "MAIN"),
                    ("i%", "I_catalog"),
                    ("%i", "catalog_I"),
                    ("%i%", "cat_I_log"),
                    ("%i%", "xıx"),
                    ("%is%", "xısx"),
                    ("%s%", "xſx"),
                    ("%xi%", "xİ"),
                    ("i_1", "I_1"),
                    ("i", "\u0130"),
                    ("I", "\u0131"),
                    // Kelvin sign U+212A <-> 'k'/'K' across every fast path
                    ("k", "\u212A"),
                    ("K", "\u212A"),
                    ("\u212A", "k"),
                    ("\u212A", "K"),
                    ("k%", "\u212A_prod"),
                    ("%k", "prod_\u212A"),
                    ("%k%", "prod_\u212A_cat"),
                    ("%k%", "xx\u212Ayy"),
                    ("%K%", "xx\u212Ayy"),
                    ("%\u212A%", "xxKyy"),
                    ("%\u212A%", "xxkyy"),
                    ("a%k%b", "a_\u212A_b"),
                    ("abk%", "AB\u212A_prod"),
                    ("%abk%", "xxAB\u212Ayy"),
                    // Angstrom sign U+212B <-> Å/å
                    ("\u00C5", "\u212B"),
                    ("\u00E5", "\u212B"),
                    ("\u212B%", "\u00E5_cat"),
                    ("%\u212B%", "x\u00C5y"),
                    // Greek Sigma (final sigma does not match regular sigma under ToLowerInvariant)
                    ("\u03A3", "\u03C3"),
                    ("\u03A3", "\u03C2"),
                    ("\u03C3", "\u03C2"),
                    // Micro sign vs Greek Mu, long s vs s, German eszett
                    ("\u00B5", "\u03BC"),
                    ("\u00B5", "\u039C"),
                    ("s", "\u017F"),
                    ("S", "\u017F"),
                    ("\u00DF", "ss"),
                    // Line separators other than \n (matched by . in .NET Regex)
                    ("%", "a\u0085b"),
                    ("%", "a\u2028b"),
                    ("%", "a\u2029b"),
                    ("a_b", "a\u0085b"),
                    ("a_b", "a\u2028b"),
                };

                foreach ((string pattern, string input) in cases)
                {
                    bool expected = ReferenceRegexMatch(pattern, input);
                    bool actual = MetadataRowReader.MatchesCatalog(CatalogFilter.Pattern(pattern), input);
                    Assert.True(
                        expected == actual,
                        $"Mismatch under tr-TR for pattern='{pattern}' input='{input}': expected={expected}, actual={actual}");
                }
            }
            finally
            {
                CultureInfo.CurrentCulture = originalCulture;
            }
        }

        [Fact]
        public void MatchesCatalog_DifferentialFuzz_MatchesReferenceRegexAcrossThousandsOfInputs()
        {
            Random rng = new Random(20261210);
            char[] patternAlphabet =
            {
                'a', 'A', 'b', 'B', 'k', 'K', 'i', 'I', '0', '1',
                '%', '_', '\\', '\n', '\r', '.', '[', ']', '(', ')', '+', '*', '^', '$',
                '\u212A', '\u00C5', '\u00E5', '\u212B', '\u0130', '\u0131', '\u03A3', '\u03C3', '\u03C2',
            };
            char[] inputAlphabet =
            {
                'a', 'A', 'b', 'B', 'k', 'K', 'i', 'I', '0', '1',
                '%', '_', '\\', '\n', '\r', '.', '[', ']', 'x',
                '\u212A', '\u00C5', '\u00E5', '\u212B', '\u0130', '\u0131', '\u03A3', '\u03C3', '\u03C2',
            };

            string RandomString(char[] alphabet, int maxLen)
            {
                int len = rng.Next(0, maxLen + 1);
                char[] buf = new char[len];
                for (int i = 0; i < len; i++)
                {
                    buf[i] = alphabet[rng.Next(alphabet.Length)];
                }
                return new string(buf);
            }

            // Limit pattern length and avoid >2 '%' in random fuzz so ReferenceRegexMatch cannot ReDoS.
            int checkedPairs = 0;
            for (int p = 0; p < 250; p++)
            {
                string pattern = RandomString(patternAlphabet, 7);
                int percents = 0;
                for (int i = 0; i < pattern.Length; i++)
                {
                    if (pattern[i] == '%') percents++;
                }
                if (percents > 2) continue;

                CatalogFilter filter = CatalogFilter.Pattern(pattern);
                for (int t = 0; t < 25; t++)
                {
                    string input = RandomString(inputAlphabet, 9);
                    bool expected = ReferenceRegexMatch(pattern, input);
                    bool actual = MetadataRowReader.MatchesCatalog(filter, input);
                    Assert.True(
                        expected == actual,
                        $"Fuzz mismatch: pattern={Escape(pattern)} input={Escape(input)} expected={expected} actual={actual}");
                    checkedPairs++;
                }
            }

            Assert.True(checkedPairs >= 3000, $"Expected >= 3000 fuzzed pairs, checked {checkedPairs}");

            // Multi-star arm: 3-5 '%' wildcards on short inputs (<= 7 chars) so ReferenceRegexMatch stays fast
            // while exercising MatchGeneral's multi-star backtracking paths thoroughly.
            char[] multiStarAlphabet = { 'a', 'A', 'b', 'B', '_', '\\', '\n', '\r' };
            int multiStarPairs = 0;
            for (int p = 0; p < 150; p++)
            {
                int starCount = 3 + (p % 3); // 3, 4, or 5 '%'
                StringBuilder sb = new StringBuilder();
                for (int s = 0; s < starCount; s++)
                {
                    if (rng.Next(2) == 0)
                    {
                        sb.Append(multiStarAlphabet[rng.Next(multiStarAlphabet.Length)]);
                    }
                    sb.Append('%');
                }
                if (rng.Next(2) == 0)
                {
                    sb.Append(multiStarAlphabet[rng.Next(multiStarAlphabet.Length)]);
                }

                string pattern = sb.ToString();
                CatalogFilter filter = CatalogFilter.Pattern(pattern);
                for (int t = 0; t < 20; t++)
                {
                    string input = RandomString(multiStarAlphabet, 7);
                    bool expected = ReferenceRegexMatch(pattern, input);
                    bool actual = MetadataRowReader.MatchesCatalog(filter, input);
                    Assert.True(
                        expected == actual,
                        $"Multi-star fuzz mismatch: pattern={Escape(pattern)} input={Escape(input)} expected={expected} actual={actual}");
                    multiStarPairs++;
                }
            }

            Assert.Equal(3000, multiStarPairs);
        }

        [Fact]
        public void MatchesCatalog_ReDoSAdversarialPattern_CompletesLinearlyWithoutTimeout()
        {
            CatalogFilter filter = CatalogFilter.Pattern("%a%a%a%a%a%a%a%a%b");
            string nonMatch = new string('a', 200) + "c";
            string match = new string('a', 200) + "b";

            Stopwatch sw = Stopwatch.StartNew();
            for (int i = 0; i < 1000; i++)
            {
                Assert.False(MetadataRowReader.MatchesCatalog(filter, nonMatch));
                Assert.True(MetadataRowReader.MatchesCatalog(filter, match));
            }
            sw.Stop();

            // Pathological Regex backtracking would time out after 1s on a single call.
            Assert.True(sw.ElapsedMilliseconds < 2000, $"ReDoS pattern took {sw.ElapsedMilliseconds} ms");
        }

        [Fact]
        public void MatchesCatalog_ConcurrentReadsOnSharedFilter_ProduceConsistentResults()
        {
            CatalogFilter[] filters =
            {
                CatalogFilter.Pattern("%"),
                CatalogFilter.Pattern("main"),
                CatalogFilter.Pattern("ma%"),
                CatalogFilter.Pattern("%cat"),
                CatalogFilter.Pattern("%abc%"),
                CatalogFilter.Pattern("m%a_b%"),
            };
            string[] inputs = { "main", "marketing", "my_cat", "xxABCyy", "m_data_axb_prod", "other", "main\n" };
            bool[,] expected = new bool[filters.Length, inputs.Length];
            for (int f = 0; f < filters.Length; f++)
            {
                for (int i = 0; i < inputs.Length; i++)
                {
                    expected[f, i] = ReferenceRegexMatch(filters[f].Value!, inputs[i]);
                }
            }

            Parallel.For(0, 8, _ =>
            {
                for (int round = 0; round < 500; round++)
                {
                    for (int f = 0; f < filters.Length; f++)
                    {
                        for (int i = 0; i < inputs.Length; i++)
                        {
                            Assert.Equal(expected[f, i], MetadataRowReader.MatchesCatalog(filters[f], inputs[i]));
                        }
                    }
                }
            });
        }

        private static string Escape(string s) => s.Replace("\\", "\\\\").Replace("\n", "\\n").Replace("\r", "\\r");
    }
}
