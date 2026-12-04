package cache

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"sort"
	"sync"
	"time"

	"github.com/ryantr-statinops/Flowforge/engine/internal/scheduler"
)

// CacheEntry stores the cached output artifact mapping for a deterministic Merkle node hash.
type CacheEntry struct {
	MerkleHash string
	Outputs    map[string]string
	CreatedAt  time.Time
}

// MerkleCache provides sub-millisecond in-memory content-addressed cache lookups.
type MerkleCache struct {
	mu      sync.RWMutex
	entries map[string]CacheEntry
	hits    uint64
	misses  uint64
}

// NewMerkleCache constructs an empty MerkleCache.
func NewMerkleCache() *MerkleCache {
	return &MerkleCache{
		entries: make(map[string]CacheEntry),
	}
}

// ComputeNodeHash calculates a deterministic SHA-256 hash over AST, params, and sorted upstream artifacts.
func ComputeNodeHash(astHash string, paramsJSON []byte, upstreamArtifacts map[string]string, envTag string) string {
	h := sha256.New()
	h.Write([]byte(astHash))
	h.Write([]byte("|"))
	h.Write([]byte(envTag))
	h.Write([]byte("|"))
	h.Write(paramsJSON)
	h.Write([]byte("|"))

	if len(upstreamArtifacts) > 0 {
		keys := make([]string, 0, len(upstreamArtifacts))
		for k := range upstreamArtifacts {
			keys = append(keys, k)
		}
		sort.Strings(keys)
		for _, k := range keys {
			h.Write([]byte(k))
			h.Write([]byte("="))
			h.Write([]byte(upstreamArtifacts[k]))
			h.Write([]byte(";"))
		}
	}
	return hex.EncodeToString(h.Sum(nil))
}

// LookupAndMark evaluates whether a task execution can be skipped via Merkle cache hit.
func (c *MerkleCache) LookupAndMark(
	_ context.Context,
	_ string,
	task scheduler.TaskSubmission,
	upstreamArtifacts map[string]string,
) (map[string]string, bool) {
	if !task.CachePolicy.Enabled {
		return nil, false
	}
	key := ComputeNodeHash(task.ASTHash, task.Params, upstreamArtifacts, "py312")

	c.mu.RLock()
	entry, ok := c.entries[key]
	c.mu.RUnlock()

	c.mu.Lock()
	if ok {
		c.hits++
	} else {
		c.misses++
	}
	c.mu.Unlock()

	if !ok {
		return nil, false
	}
	cloned := make(map[string]string, len(entry.Outputs))
	for k, v := range entry.Outputs {
		cloned[k] = v
	}
	return cloned, true
}

// Record stores a completed task's outputs under its computed Merkle hash.
func (c *MerkleCache) Record(task scheduler.TaskSubmission, upstreamArtifacts map[string]string, outputs map[string]string) string {
	key := ComputeNodeHash(task.ASTHash, task.Params, upstreamArtifacts, "py312")
	cloned := make(map[string]string, len(outputs))
	for k, v := range outputs {
		cloned[k] = v
	}

	c.mu.Lock()
	c.entries[key] = CacheEntry{
		MerkleHash: key,
		Outputs:    cloned,
		CreatedAt:  time.Now(),
	}
	c.mu.Unlock()
	return key
}

// Stats returns total cache hits and misses.
func (c *MerkleCache) Stats() (hits, misses uint64) {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return c.hits, c.misses
}

// EntryCount returns the number of cached Merkle entries currently in memory.
func (c *MerkleCache) EntryCount() int {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return len(c.entries)
}

// Clear removes all cached entries and resets hit/miss counters, returning the cleared count.
func (c *MerkleCache) Clear() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	n := len(c.entries)
	c.entries = make(map[string]CacheEntry)
	c.hits = 0
	c.misses = 0
	return n
}
