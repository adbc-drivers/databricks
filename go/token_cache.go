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
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strconv"
	"strings"
	"sync"

	"github.com/zalando/go-keyring"
	"golang.org/x/oauth2"
)

// The token cache is ported from the Trino driver
// (https://github.com/adbc-drivers/trino/blob/main/go/token_cache.go), so the
// drivers keep their login tokens the same way, except that a keyring that
// cannot be used is an error here rather than a fallback to memory. The token
// is stored as JSON, because a Databricks login also has a refresh token and
// an expiry.
const (
	// tokenCacheKeyring also keeps the token in the OS keyring, so that later
	// processes reuse it. This is the default.
	tokenCacheKeyring = "keyring"
	// tokenCacheMemory keeps the token in memory only.
	tokenCacheMemory = "memory"

	keyringService = "adbc-driver-databricks"
	// keyringChunkSize keeps each keyring entry under the Windows Credential
	// Manager limit of 2560 bytes and the macOS limit of about 3000 bytes.
	keyringChunkSize    = 1000
	keyringChunksPrefix = "adbc-databricks-chunks:"
)

// errCorruptToken marks a stored token that cannot be read back, such as one a
// process stopped saving halfway. It counts as no token: the user logs in
// again and the new token replaces it.
var errCorruptToken = errors.New("the stored login token is incomplete or invalid")

// keyringError reports a keyring that cannot be used, and how to do without it.
func keyringError(action string, err error) error {
	return fmt.Errorf("could not %s the Databricks login token in the OS keyring: %w; set %s to %q to keep it in memory only",
		action, err, OptionTokenCache, tokenCacheMemory)
}

// keyringBackend is the subset of the go-keyring API the token cache uses.
type keyringBackend interface {
	Set(service, user, password string) error
	Get(service, user string) (string, error)
	Delete(service, user string) error
}

type osKeyring struct{}

func (osKeyring) Set(service, user, password string) error {
	return keyring.Set(service, user, password)
}
func (osKeyring) Get(service, user string) (string, error) { return keyring.Get(service, user) }
func (osKeyring) Delete(service, user string) error        { return keyring.Delete(service, user) }

// tokenCache keeps the token of external-browser login in memory, since it is
// read for every request, and writes it through to keyring unless that is nil.
type tokenCache struct {
	key     string
	keyring keyringBackend

	mu     sync.Mutex
	token  *oauth2.Token
	loaded bool
	// unsaved is set when the keyring did not take token: it is kept in
	// memory, so a rotated refresh token is not lost, and saved again later.
	unsaved bool
}

// tokenCaches holds a cache per mode, workspace, client and scopes.
var tokenCaches sync.Map

// tokenCacheFor returns the cache for the workspace, client and scopes of cfg,
// which every database with them shares: when one logs in, the others then
// reuse its token instead of logging in too. A keyring in cfg (for tests) gets
// a cache of its own.
func tokenCacheFor(cfg browserLoginConfig) *tokenCache {
	var backend keyringBackend
	if cfg.tokenCache != tokenCacheMemory {
		backend = cfg.keyring
		if backend == nil {
			backend = osKeyring{}
		}
	}
	cache := newTokenCache(tokenCacheKey(cfg.host, cfg.clientID, cfg.scopes), backend)
	if cfg.keyring != nil {
		return cache
	}
	// The memory cache is kept apart, so that it never writes to the keyring.
	shared, _ := tokenCaches.LoadOrStore(cfg.tokenCache+"|"+cache.key, cache)
	return shared.(*tokenCache)
}

// newTokenCache returns a cache for the token stored under key, which also
// keeps it in backend unless that is nil.
func newTokenCache(key string, backend keyringBackend) *tokenCache {
	return &tokenCache{key: key, keyring: backend}
}

// tokenCacheKey identifies the workspace, client and scopes a token belongs to.
func tokenCacheKey(host, clientID string, scopes []string) string {
	sorted := slices.Sorted(slices.Values(scopes))
	return strings.ToLower(host) + "|" + clientID + "|" + strings.Join(sorted, " ")
}

// Token returns the cached token, or nil. Its access token may have expired:
// the refresh token can still be used. It fails when the keyring cannot be
// read, which is checked before any browser login.
func (c *tokenCache) Token() (*oauth2.Token, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.unsaved {
		// The save failed earlier and was reported then: try it again.
		if err := c.save(c.token); err == nil {
			c.unsaved = false
		}
		return c.token, nil
	}
	if !c.loaded && c.keyring != nil {
		token, err := c.load()
		if err != nil && !errors.Is(err, keyring.ErrNotFound) && !errors.Is(err, errCorruptToken) {
			return nil, keyringError("read", err)
		}
		c.token = token
	}
	c.loaded = true
	return c.token, nil
}

// Reload reads the token from the keyring again, as another process may have
// refreshed it since it was read. A memory cache keeps its token.
func (c *tokenCache) Reload() (*oauth2.Token, error) {
	c.mu.Lock()
	if c.keyring != nil && !c.unsaved {
		c.loaded = false
	}
	c.mu.Unlock()
	return c.Token()
}

// SetToken is called with nil when the identity provider rejects the token,
// before logging in again, so the rejected token is removed from the keyring
// too.
func (c *tokenCache) SetToken(token *oauth2.Token) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.keyring != nil {
		if err := c.save(token); err != nil {
			if token != nil {
				c.token, c.loaded, c.unsaved = token, true, true
			}
			return err
		}
	}
	c.token, c.loaded, c.unsaved = token, true, false
	return nil
}

// save writes token to the keyring, or removes it when token is nil. A new
// token is written before the old one's leftover chunks are removed, so other
// processes always find a token.
func (c *tokenCache) save(token *oauth2.Token) error {
	if token == nil {
		if err := c.delete(); err != nil && !errors.Is(err, keyring.ErrNotFound) {
			return keyringError("remove", err)
		}
		return nil
	}
	value, err := json.Marshal(token)
	if err != nil {
		return fmt.Errorf("could not encode the Databricks login token: %w", err)
	}
	n, err := c.store(string(value))
	if err != nil {
		return keyringError("save", err)
	}
	if err := c.deleteChunksFrom(n); err != nil {
		return keyringError("remove", err)
	}
	return nil
}

func (c *tokenCache) load() (*oauth2.Token, error) {
	value, err := c.loadValue()
	if err != nil {
		return nil, err
	}
	var token oauth2.Token
	if err := json.Unmarshal([]byte(value), &token); err != nil {
		return nil, fmt.Errorf("%w: %v", errCorruptToken, err)
	}
	return &token, nil
}

// store saves value under the key, or in chunks when it is too big for one
// keyring entry, with the key holding the number of chunks. Big values are
// not tried in one entry first: on macOS, go-keyring leaves the security
// process it started running when it rejects them. The number of chunks is
// saved last, so that other processes do not read chunks that are not saved
// yet.
func (c *tokenCache) store(value string) (chunks int, err error) {
	if len(value) <= keyringChunkSize {
		return 0, c.keyring.Set(keyringService, c.key, value)
	}
	n := (len(value) + keyringChunkSize - 1) / keyringChunkSize
	for i := range n {
		chunk := value[i*keyringChunkSize : min((i+1)*keyringChunkSize, len(value))]
		if err := c.keyring.Set(keyringService, chunkKey(c.key, i), chunk); err != nil {
			return 0, err
		}
	}
	return n, c.keyring.Set(keyringService, c.key, keyringChunksPrefix+strconv.Itoa(n))
}

func (c *tokenCache) loadValue() (string, error) {
	value, err := c.keyring.Get(keyringService, c.key)
	if err != nil {
		return "", err
	}
	n, chunked, err := chunkCount(value)
	if err != nil {
		return "", fmt.Errorf("%w: %v", errCorruptToken, err)
	}
	if !chunked {
		return value, nil
	}
	var b strings.Builder
	for i := range n {
		chunk, err := c.keyring.Get(keyringService, chunkKey(c.key, i))
		if errors.Is(err, keyring.ErrNotFound) {
			return "", fmt.Errorf("%w: token chunk %d of %d is missing", errCorruptToken, i+1, n)
		}
		if err != nil {
			return "", err
		}
		b.WriteString(chunk)
	}
	return b.String(), nil
}

// delete removes the token, and its chunks until one is missing, which also
// removes the chunks that an interrupted store left without their number.
func (c *tokenCache) delete() error {
	if err := c.deleteChunksFrom(0); err != nil {
		return err
	}
	return c.keyring.Delete(keyringService, c.key)
}

// deleteChunksFrom removes the chunks from number first on, until one is
// missing.
func (c *tokenCache) deleteChunksFrom(first int) error {
	for i := first; ; i++ {
		err := c.keyring.Delete(keyringService, chunkKey(c.key, i))
		if errors.Is(err, keyring.ErrNotFound) {
			return nil
		}
		if err != nil {
			return err
		}
	}
}

func chunkKey(key string, i int) string {
	return key + "#" + strconv.Itoa(i)
}

func chunkCount(value string) (n int, chunked bool, err error) {
	count, ok := strings.CutPrefix(value, keyringChunksPrefix)
	if !ok {
		return 0, false, nil
	}
	n, err = strconv.Atoi(count)
	if err != nil || n < 1 {
		return 0, true, fmt.Errorf("invalid token chunk count %q", count)
	}
	return n, true, nil
}
