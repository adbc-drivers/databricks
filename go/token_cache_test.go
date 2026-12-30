// Copyright (c) 2026 ADBC Drivers Contributors
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//         http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package databricks

import (
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"io"
	"maps"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/zalando/go-keyring"
	"golang.org/x/oauth2"
)

// memoryKeyring is a keyring kept in memory, for the tests that do not need
// the OS keyring. err makes every operation fail, as when there is no keyring.
type memoryKeyring struct {
	mu      sync.Mutex
	entries map[string]string
	err     error
}

func newMemoryKeyring() *memoryKeyring {
	return &memoryKeyring{entries: map[string]string{}}
}

func (k *memoryKeyring) Set(service, user, password string) error {
	k.mu.Lock()
	defer k.mu.Unlock()
	if k.err != nil {
		return k.err
	}
	k.entries[service+"/"+user] = password
	return nil
}

func (k *memoryKeyring) Get(service, user string) (string, error) {
	k.mu.Lock()
	defer k.mu.Unlock()
	if k.err != nil {
		return "", k.err
	}
	v, ok := k.entries[service+"/"+user]
	if !ok {
		return "", keyring.ErrNotFound
	}
	return v, nil
}

func (k *memoryKeyring) Delete(service, user string) error {
	k.mu.Lock()
	defer k.mu.Unlock()
	if k.err != nil {
		return k.err
	}
	if _, ok := k.entries[service+"/"+user]; !ok {
		return keyring.ErrNotFound
	}
	delete(k.entries, service+"/"+user)
	return nil
}

// cachedToken returns the token in c, failing the test on a keyring error.
func cachedToken(t *testing.T, c *tokenCache) *oauth2.Token {
	t.Helper()
	token, err := c.Token()
	require.NoError(t, err)
	return token
}

const testHost = "x.cloud.databricks.com"

var testKey = keyringService + "/" + tokenCacheKey(testHost, "", nil)

func tokenJSON(t *testing.T, token *oauth2.Token) string {
	t.Helper()
	value, err := json.Marshal(token)
	require.NoError(t, err)
	return string(value)
}

func TestTokenCacheKeyringChunksLargeTokens(t *testing.T) {
	k := newMemoryKeyring()
	key := tokenCacheKey(testHost, "", nil)
	// About 4500 bytes, like an Entra ID token.
	token := &oauth2.Token{AccessToken: strings.Repeat("abcdefghij", 400), RefreshToken: strings.Repeat("r", 500), TokenType: "Bearer", Expiry: time.Now().Add(time.Hour).Round(0)}

	require.NoError(t, newTokenCache(key, k).SetToken(token))
	set, chunked, err := parseChunkSet(k.entries[testKey])
	require.NoError(t, err)
	require.True(t, chunked)
	assert.Equal(t, 5, set.n)
	assert.Len(t, k.entries, 6, "5 chunks and the key naming them")

	// A new process reads the chunks back.
	got := cachedToken(t, newTokenCache(key, k))
	require.NotNil(t, got)
	assert.Equal(t, token.AccessToken, got.AccessToken)
	assert.Equal(t, token.RefreshToken, got.RefreshToken)
	assert.True(t, token.Expiry.Equal(got.Expiry))

	small := &oauth2.Token{AccessToken: "small-token"}
	require.NoError(t, newTokenCache(key, k).SetToken(small))
	assert.Equal(t, map[string]string{testKey: tokenJSON(t, small)}, k.entries, "the chunks are removed")
}

// A keyring that cannot be used is an error that names the memory mode.
func TestTokenCacheKeyringUnavailable(t *testing.T) {
	k := newMemoryKeyring()
	k.err = errors.New("no secret service")

	cache := newTokenCache(tokenCacheKey(testHost, "", nil), k)
	_, err := cache.Token()
	require.ErrorContains(t, err, "could not read the Databricks login token in the OS keyring: no secret service")
	assert.ErrorContains(t, err, `set databricks.oauth.token_cache to "memory"`)
	require.ErrorContains(t, cache.SetToken(&oauth2.Token{AccessToken: "a"}), "could not save the Databricks login token")

	k.err = nil
	setErr := errors.New("keyring locked")
	failSet := &failingSetKeyring{memoryKeyring: k, err: setErr}
	require.ErrorIs(t, newTokenCache(tokenCacheKey(testHost, "", nil), failSet).SetToken(&oauth2.Token{AccessToken: "a"}), setErr)
}

// failingSetKeyring reads and deletes, but cannot save.
type failingSetKeyring struct {
	*memoryKeyring

	err error
}

func (k *failingSetKeyring) Set(string, string, string) error { return k.err }

// With no keyring, the browser does not open: the login fails first.
func TestBrowserLoginFailsBeforeTheBrowserWithoutKeyring(t *testing.T) {
	k := newMemoryKeyring()
	k.err = errors.New("no secret service")

	_, err := authenticate(t, testAuthenticator(t, browserLoginConfig{host: testHost, tokenCache: tokenCacheKeyring, keyring: k}))
	require.ErrorContains(t, err, `set databricks.oauth.token_cache to "memory"`)
}

// A process that stops while saving a token in chunks leaves them incomplete;
// they are not used, and they are removed with the next token.
func TestTokenCacheKeyringIncompleteToken(t *testing.T) {
	for _, tc := range []struct {
		name    string
		entries map[string]string
	}{
		{
			name:    "missing chunk",
			entries: map[string]string{testKey: keyringChunksPrefix + "g1:2", testKey + "#g1.0": "first-half"},
		},
		{
			name:    "invalid chunk count",
			entries: map[string]string{testKey: keyringChunksPrefix + "g1:x"},
		},
		{
			name:    "chunks without an id",
			entries: map[string]string{testKey: keyringChunksPrefix + "2"},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			k := newMemoryKeyring()
			maps.Copy(k.entries, tc.entries)

			cache := newTokenCache(tokenCacheKey(testHost, "", nil), k)
			assert.Nil(t, cachedToken(t, cache), "the user logs in again")

			token := &oauth2.Token{AccessToken: "new-token"}
			require.NoError(t, cache.SetToken(token))
			assert.Equal(t, map[string]string{testKey: tokenJSON(t, token)}, k.entries)
		})
	}
}

// osKeyringOrSkip returns the OS keyring, and skips the test when there is
// none (e.g. Linux without a Secret Service).
func osKeyringOrSkip(t *testing.T) keyringBackend {
	t.Helper()
	probe := "probe-" + rand.Text()
	if err := keyring.Set(keyringService, probe, "probe"); err != nil {
		t.Skipf("no OS keyring available: %v", err)
	}
	require.NoError(t, keyring.Delete(keyringService, probe))
	return osKeyring{}
}

// forgetToken removes the token saved for key from k, now and after the test.
func forgetToken(t *testing.T, k keyringBackend, key string) {
	t.Helper()
	forget := func() { _ = (&tokenCache{key: key, keyring: k}).delete() }
	forget()
	t.Cleanup(forget)
}

func TestTokenCacheOSKeyring(t *testing.T) {
	k := osKeyringOrSkip(t)
	// A workspace of its own, so the test never touches a real token.
	key := tokenCacheKey(strings.ToLower(rand.Text())+".adbc-test.invalid", "", nil)
	forgetToken(t, k, key)

	for _, access := range []string{"small-token", strings.Repeat("abcdefghij", 450)} {
		require.NoError(t, newTokenCache(key, k).SetToken(&oauth2.Token{AccessToken: access, RefreshToken: "r"}))

		got := cachedToken(t, newTokenCache(key, k))
		require.NotNil(t, got, "a new process reads the token from the OS keyring")
		assert.Equal(t, access, got.AccessToken)
	}

	set := (&tokenCache{key: key, keyring: k}).storedChunks()
	require.Equal(t, 5, set.n)
	require.NoError(t, newTokenCache(key, k).SetToken(nil))
	for _, user := range []string{key, chunkKey(key, set.id, 0), chunkKey(key, set.id, 4)} {
		_, err := keyring.Get(keyringService, user)
		require.ErrorIs(t, err, keyring.ErrNotFound, user)
	}
}

// Databases with the same workspace, client and scopes share one cache in the
// process, and with "memory" nothing reaches the keyring.
func TestTokenCacheMemorySharedInTheProcess(t *testing.T) {
	cfg := browserLoginConfig{host: "shared.cloud.databricks.com", tokenCache: tokenCacheMemory, scopes: []string{"b", "a"}}
	first := tokenCacheFor(cfg)
	assert.Nil(t, first.keyring, "the keyring is not used")

	same := cfg
	same.scopes = []string{"a", "b"}
	assert.Same(t, first, tokenCacheFor(same), "the order of the scopes does not matter")

	other := cfg
	other.clientID = "another-app"
	assert.NotSame(t, first, tokenCacheFor(other))
	kept := cfg
	kept.tokenCache = tokenCacheKeyring
	assert.NotSame(t, first, tokenCacheFor(kept), "the memory cache is kept apart")
}

// testAuthenticator returns an authenticator whose login fails the test if it
// looks up the identity provider or opens the browser.
func testAuthenticator(t *testing.T, cfg browserLoginConfig) *browserAuthenticator {
	t.Helper()
	cfg.out = io.Discard
	if cfg.resolveConfig == nil {
		cfg.resolveConfig = func(context.Context, browserLoginConfig) (oauth2.Config, error) {
			t.Error("the identity provider was looked up")
			return oauth2.Config{}, errors.New("no lookup in this test")
		}
	}
	if cfg.openBrowser == nil {
		cfg.openBrowser = func(string) error {
			t.Error("the browser was opened")
			return errors.New("no browser in this test")
		}
	}
	return newBrowserAuthenticator(cfg)
}

func authenticate(t *testing.T, a *browserAuthenticator) (string, error) {
	t.Helper()
	req, err := http.NewRequest(http.MethodGet, "http://example.invalid", nil)
	require.NoError(t, err)
	err = a.Authenticate(req)
	return req.Header.Get("Authorization"), err
}

// A new process signs in with the token a previous one saved in the keyring.
func TestBrowserLoginReusesTheKeyringToken(t *testing.T) {
	k := newMemoryKeyring()
	k.entries[testKey] = tokenJSON(t, &oauth2.Token{AccessToken: "saved", TokenType: "Bearer", RefreshToken: "r", Expiry: time.Now().Add(time.Hour)})

	header, err := authenticate(t, testAuthenticator(t, browserLoginConfig{host: testHost, tokenCache: tokenCacheKeyring, keyring: k}))
	require.NoError(t, err)
	assert.Equal(t, "Bearer saved", header)
}

// A token that can no longer be refreshed is removed from the keyring before
// the browser login. Here the user then declines the login.
func TestBrowserLoginReplacesRejectedToken(t *testing.T) {
	k := newMemoryKeyring()
	k.entries[testKey] = tokenJSON(t, &oauth2.Token{AccessToken: "expired", Expiry: time.Now().Add(-time.Hour)})
	addr := freeLoopbackAddr(t)
	opened := 0
	a := testAuthenticator(t, browserLoginConfig{
		host:       testHost,
		tokenCache: tokenCacheKeyring,
		keyring:    k,
		resolveConfig: func(context.Context, browserLoginConfig) (oauth2.Config, error) {
			return oauth2.Config{ClientID: "c", RedirectURL: "http://" + addr, Endpoint: oauth2.Endpoint{AuthURL: "https://" + testHost + "/authorize", TokenURL: "https://" + testHost + "/token"}}, nil
		},
		openBrowser: func(loginURL string) error {
			opened++
			u, err := url.Parse(loginURL)
			if err != nil {
				return err
			}
			resp, err := http.Get("http://" + addr + "/?error=access_denied&state=" + url.QueryEscape(u.Query().Get("state")))
			if err == nil {
				_ = resp.Body.Close()
			}
			return err
		},
	})

	_, err := authenticate(t, a)
	require.ErrorContains(t, err, "access_denied")
	assert.Equal(t, 1, opened)
	assert.Empty(t, k.entries, "the rejected token is removed")
}

// A refresh that fails for another reason, such as an unreachable token
// endpoint, is reported: the keyring token is kept and no browser opens.
func TestBrowserLoginKeepsTokenWhenRefreshFails(t *testing.T) {
	k := newMemoryKeyring()
	k.entries[testKey] = tokenJSON(t, &oauth2.Token{AccessToken: "expired", RefreshToken: "r", Expiry: time.Now().Add(-time.Hour)})
	closed := "http://" + freeLoopbackAddr(t) // nothing listens there, so the request is refused
	a := testAuthenticator(t, browserLoginConfig{
		host:       testHost,
		tokenCache: tokenCacheKeyring,
		keyring:    k,
		resolveConfig: func(context.Context, browserLoginConfig) (oauth2.Config, error) {
			return oauth2.Config{ClientID: "c", Endpoint: oauth2.Endpoint{AuthURL: closed + "/authorize", TokenURL: closed + "/token"}}, nil
		},
	})

	_, err := authenticate(t, a)
	require.ErrorContains(t, err, "unable to refresh the login token")
	assert.Contains(t, k.entries, testKey, "the keyring token is kept")
}

// A database that waited for another one's login uses its token instead of
// logging in too.
func TestBrowserLoginWaitsForAnotherDatabase(t *testing.T) {
	cfg := browserLoginConfig{host: "wait.cloud.databricks.com", tokenCache: tokenCacheMemory}
	first := testAuthenticator(t, cfg)
	require.NoError(t, first.cache.SetToken(nil))
	// The first database is logging in.
	release, err := acquireBrowserFlow(context.Background())
	require.NoError(t, err)

	waiting := make(chan struct{})
	cfg.resolveConfig = func(context.Context, browserLoginConfig) (oauth2.Config, error) {
		close(waiting) // the second database found no token and is about to wait
		return oauth2.Config{}, nil
	}
	done := make(chan string, 1)
	go func() {
		header, err := authenticate(t, testAuthenticator(t, cfg))
		assert.NoError(t, err)
		done <- header
	}()
	<-waiting
	require.NoError(t, first.cache.SetToken(&oauth2.Token{AccessToken: "first", TokenType: "Bearer", Expiry: time.Now().Add(time.Hour)}))
	release()
	assert.Equal(t, "Bearer first", <-done)
}

// tokenServer is a token endpoint that answers every refresh with respond,
// counting the requests.
func tokenServer(t *testing.T, respond func(w http.ResponseWriter)) (url string, requests *int) {
	t.Helper()
	n := 0
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		n++
		w.Header().Set("Content-Type", "application/json")
		respond(w)
	}))
	t.Cleanup(srv.Close)
	return srv.URL, &n
}

func tokenEndpointConfig(tokenURL string) func(context.Context, browserLoginConfig) (oauth2.Config, error) {
	return func(context.Context, browserLoginConfig) (oauth2.Config, error) {
		return oauth2.Config{ClientID: "c", Endpoint: oauth2.Endpoint{AuthURL: tokenURL + "/authorize", TokenURL: tokenURL + "/token"}}, nil
	}
}

// An expired token is refreshed without the browser, and the rotated refresh
// token is saved in the keyring for the next process.
func TestBrowserLoginSavesRefreshedToken(t *testing.T) {
	k := newMemoryKeyring()
	k.entries[testKey] = tokenJSON(t, &oauth2.Token{AccessToken: "expired", RefreshToken: "r1", Expiry: time.Now().Add(-time.Hour)})
	tokenURL, _ := tokenServer(t, func(w http.ResponseWriter) {
		_, _ = w.Write([]byte(`{"access_token":"new","token_type":"Bearer","refresh_token":"r2","expires_in":3600}`))
	})
	a := testAuthenticator(t, browserLoginConfig{host: testHost, tokenCache: tokenCacheKeyring, keyring: k, resolveConfig: tokenEndpointConfig(tokenURL)})

	header, err := authenticate(t, a)
	require.NoError(t, err)
	assert.Equal(t, "Bearer new", header)
	var saved oauth2.Token
	require.NoError(t, json.Unmarshal([]byte(k.entries[testKey]), &saved))
	assert.Equal(t, "r2", saved.RefreshToken)
}

// When another process refreshed the token after this one read it, this one
// uses the newer token instead of refreshing with its stale refresh token.
func TestBrowserLoginUsesTokenAnotherProcessRefreshed(t *testing.T) {
	k := newMemoryKeyring()
	k.entries[testKey] = tokenJSON(t, &oauth2.Token{AccessToken: "expired", RefreshToken: "r1", Expiry: time.Now().Add(-time.Hour)})
	tokenURL, requests := tokenServer(t, func(w http.ResponseWriter) {
		w.WriteHeader(http.StatusBadRequest)
		_, _ = w.Write([]byte(`{"error":"invalid_grant"}`))
	})
	a := testAuthenticator(t, browserLoginConfig{host: testHost, tokenCache: tokenCacheKeyring, keyring: k, resolveConfig: tokenEndpointConfig(tokenURL)})
	require.Equal(t, "r1", cachedToken(t, a.cache).RefreshToken)

	k.entries[testKey] = tokenJSON(t, &oauth2.Token{AccessToken: "fresh", TokenType: "Bearer", RefreshToken: "r2", Expiry: time.Now().Add(time.Hour)})
	header, err := authenticate(t, a)
	require.NoError(t, err)
	assert.Equal(t, "Bearer fresh", header)
	assert.Zero(t, *requests, "no refresh with the stale token")
}

// A refresh token rotated by another process while this refresh was in flight
// is kept, not cleared, when this refresh is rejected.
func TestBrowserLoginKeepsTokenRotatedDuringRefresh(t *testing.T) {
	k := newMemoryKeyring()
	k.entries[testKey] = tokenJSON(t, &oauth2.Token{AccessToken: "expired", RefreshToken: "r1", Expiry: time.Now().Add(-time.Hour)})
	rotated := tokenJSON(t, &oauth2.Token{AccessToken: "fresh", TokenType: "Bearer", RefreshToken: "r2", Expiry: time.Now().Add(time.Hour)})
	tokenURL, _ := tokenServer(t, func(w http.ResponseWriter) {
		k.mu.Lock()
		k.entries[testKey] = rotated // the other process saves its token meanwhile
		k.mu.Unlock()
		w.WriteHeader(http.StatusBadRequest)
		_, _ = w.Write([]byte(`{"error":"invalid_grant"}`))
	})
	a := testAuthenticator(t, browserLoginConfig{host: testHost, tokenCache: tokenCacheKeyring, keyring: k, resolveConfig: tokenEndpointConfig(tokenURL)})

	header, err := authenticate(t, a)
	require.NoError(t, err)
	assert.Equal(t, "Bearer fresh", header)
	assert.Equal(t, rotated, k.entries[testKey], "the newer token stays in the keyring")
}

// failingChunkDeleteKeyring cannot delete token chunks.
type failingChunkDeleteKeyring struct {
	*memoryKeyring

	err error
}

func (k *failingChunkDeleteKeyring) Delete(service, user string) error {
	if strings.Contains(user, "#") {
		return k.err
	}
	return k.memoryKeyring.Delete(service, user)
}

// A chunk that cannot be removed is reported, instead of leaving part of the
// old token in the keyring.
func TestTokenCacheReportsChunkDeleteFailure(t *testing.T) {
	deleteErr := errors.New("keyring locked")
	k := &failingChunkDeleteKeyring{memoryKeyring: newMemoryKeyring(), err: deleteErr}
	key := tokenCacheKey(testHost, "", nil)
	require.NoError(t, newTokenCache(key, k.memoryKeyring).SetToken(&oauth2.Token{AccessToken: strings.Repeat("a", 2*keyringChunkSize)}))
	err := newTokenCache(key, k).SetToken(&oauth2.Token{AccessToken: "a"})
	require.ErrorIs(t, err, deleteErr)
	assert.ErrorContains(t, err, "could not remove the Databricks login token")
}

// flakySetKeyring cannot save while failing is set.
type flakySetKeyring struct {
	*memoryKeyring

	failing bool
}

func (k *flakySetKeyring) Set(service, user, password string) error {
	if k.failing {
		return errors.New("keyring locked")
	}
	return k.memoryKeyring.Set(service, user, password)
}

// A token the keyring did not take is kept, so a refresh token the identity
// provider rotated is not lost, and it is saved once the keyring works again.
// The old entry stays until then.
func TestTokenCacheRetriesUnsavedToken(t *testing.T) {
	k := &flakySetKeyring{memoryKeyring: newMemoryKeyring(), failing: true}
	old := tokenJSON(t, &oauth2.Token{AccessToken: "old", RefreshToken: "r1"})
	k.entries[testKey] = old
	cache := newTokenCache(tokenCacheKey(testHost, "", nil), k)
	rotated := &oauth2.Token{AccessToken: "new", RefreshToken: "r2"}

	require.ErrorContains(t, cache.SetToken(rotated), "could not save the Databricks login token")
	assert.Equal(t, "r2", cachedToken(t, cache).RefreshToken)
	assert.Equal(t, old, k.entries[testKey], "the old entry is not removed before the new one is saved")

	k.failing = false
	assert.Equal(t, "r2", cachedToken(t, cache).RefreshToken)
	assert.Equal(t, tokenJSON(t, rotated), k.entries[testKey])
}

// gapKeyring fails the test if the token's main entry is ever missing.
type gapKeyring struct {
	*memoryKeyring

	t   *testing.T
	key string
}

func (k *gapKeyring) check() {
	k.t.Helper()
	k.mu.Lock()
	defer k.mu.Unlock()
	if _, ok := k.entries[k.key]; !ok {
		k.t.Error("the token was missing from the keyring while it was replaced")
	}
}

func (k *gapKeyring) Set(service, user, password string) error {
	defer k.check()
	return k.memoryKeyring.Set(service, user, password)
}

func (k *gapKeyring) Delete(service, user string) error {
	defer k.check()
	return k.memoryKeyring.Delete(service, user)
}

// Replacing a token never leaves the keyring without one, so another process
// never finds it missing, and the old token's extra chunks are removed.
func TestTokenCacheReplacesTokenWithoutGap(t *testing.T) {
	k := &gapKeyring{memoryKeyring: newMemoryKeyring(), t: t, key: testKey}
	cache := newTokenCache(tokenCacheKey(testHost, "", nil), k)
	big := &oauth2.Token{AccessToken: strings.Repeat("a", 3*keyringChunkSize)}
	require.NoError(t, newTokenCache(tokenCacheKey(testHost, "", nil), k.memoryKeyring).SetToken(big))
	require.Greater(t, len(k.entries), 1, "the first token is chunked")

	require.NoError(t, cache.SetToken(&oauth2.Token{AccessToken: "small"}))
	assert.Len(t, k.entries, 1, "the old chunks are removed")
	assert.Equal(t, "small", cachedToken(t, newTokenCache(tokenCacheKey(testHost, "", nil), k.memoryKeyring)).AccessToken)
}

// A reader never combines chunks from two saves: a save writes new chunks and
// only then switches the key to them, so a reader that read the old key still
// finds the old chunks, and one that reads the new key finds the new ones.
func TestTokenCacheReaderNeverMixesSaves(t *testing.T) {
	k := newMemoryKeyring()
	key := tokenCacheKey(testHost, "", nil)
	first := &oauth2.Token{AccessToken: strings.Repeat("a", 2*keyringChunkSize), RefreshToken: "r1"}
	require.NoError(t, newTokenCache(key, k).SetToken(first))
	oldKey := k.entries[testKey]

	writer := &pausingKeyring{memoryKeyring: k, pauseBefore: keyringService + "/" + key}
	second := &oauth2.Token{AccessToken: strings.Repeat("b", 2*keyringChunkSize), RefreshToken: "r2"}
	writer.onPause = func() {
		// The new chunks are written and the key still names the old ones.
		assert.Equal(t, oldKey, k.entries[testKey])
		got := cachedToken(t, newTokenCache(key, k))
		require.NotNil(t, got)
		assert.Equal(t, first.AccessToken, got.AccessToken, "a reader now gets the whole old token")
		assert.Equal(t, "r1", got.RefreshToken)
	}
	require.NoError(t, newTokenCache(key, writer).SetToken(second))

	got := cachedToken(t, newTokenCache(key, k))
	require.NotNil(t, got)
	assert.Equal(t, second.AccessToken, got.AccessToken)
	set, _, err := parseChunkSet(k.entries[testKey])
	require.NoError(t, err)
	assert.Len(t, k.entries, set.n+1, "only the new chunks and their key remain")
}

// pausingKeyring calls onPause once, before it sets pauseBefore.
type pausingKeyring struct {
	*memoryKeyring

	pauseBefore string
	onPause     func()
}

func (k *pausingKeyring) Set(service, user, password string) error {
	if service+"/"+user == k.pauseBefore && k.onPause != nil {
		pause := k.onPause
		k.onPause = nil
		pause()
	}
	return k.memoryKeyring.Set(service, user, password)
}

// A save that fails partway removes the chunks it already wrote.
func TestTokenCacheFailedSaveRemovesItsChunks(t *testing.T) {
	k := &failAfterSetsKeyring{memoryKeyring: newMemoryKeyring(), left: 2}
	err := newTokenCache(tokenCacheKey(testHost, "", nil), k).SetToken(&oauth2.Token{AccessToken: strings.Repeat("a", 3*keyringChunkSize)})
	require.Error(t, err)
	assert.Empty(t, k.entries)
}

// failAfterSetsKeyring fails every Set after the first left ones.
type failAfterSetsKeyring struct {
	*memoryKeyring

	left int
}

func (k *failAfterSetsKeyring) Set(service, user, password string) error {
	if k.left == 0 {
		return errors.New("keyring full")
	}
	k.left--
	return k.memoryKeyring.Set(service, user, password)
}
