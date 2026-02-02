package logstorage

import (
	"fmt"
	"sync"
	"sync/atomic"
	"time"

	"github.com/VictoriaMetrics/VictoriaMetrics/lib/bytesutil"
	"github.com/VictoriaMetrics/VictoriaMetrics/lib/encoding"
	"github.com/VictoriaMetrics/VictoriaMetrics/lib/fs"
	"github.com/VictoriaMetrics/VictoriaMetrics/lib/logger"
	"github.com/VictoriaMetrics/VictoriaMetrics/lib/mergeset"
)

const (
	// nsPrefixStreamCounter is the namespace prefix for stream counter items
	nsPrefixStreamCounter = 10
)

// streamCounter maintains per-(streamID, day) counters with persistent storage
type streamCounter struct {
	tb             *mergeset.Table
	cache          *counterCache
	path           string
	partitionName  string
	flushInterval  time.Duration
}

// counterCache provides thread-safe in-memory caching with automatic cleanup
type counterCache struct {
	curr atomic.Pointer[sync.Map]
	prev atomic.Pointer[sync.Map]

	// operationCount tracks the number of set() operations
	// Cleanup is triggered every cleanupInterval operations
	operationCount atomic.Uint64
	cleanupInterval uint64
}

// streamDayKey is used to index (streamID, day) pairs
type streamDayKey struct {
	streamID string
	day      int64
}

const (
	// defaultCleanupInterval is the number of set() operations after which cleanup is triggered
	// This balances between memory usage and cleanup frequency
	// 10000 operations means cleanup happens after ~10K stream counter updates
	defaultCleanupInterval = 10000
)

// newCounterCache creates a new counterCache with automatic cleanup
func newCounterCache() *counterCache {
	var cc counterCache
	cc.curr.Store(&sync.Map{})
	cc.prev.Store(&sync.Map{})
	cc.cleanupInterval = defaultCleanupInterval
	cc.operationCount.Store(0)

	return &cc
}

// clean swaps curr and prev, allowing old data to be GC'd
// clean swaps curr and prev using atomic CompareAndSwap for thread safety
func (cc *counterCache) clean() {
	for {
		// Load current curr pointer
		curr := cc.curr.Load()

		// Try to swap curr with a new empty map using CompareAndSwap
		// This ensures atomicity - if another goroutine modified curr between
		// our Load() and CompareAndSwap(), the swap fails and we retry
		newCurr := &sync.Map{}
		if cc.curr.CompareAndSwap(curr, newCurr) {
			// Successfully swapped curr, now move old curr to prev
			cc.prev.Store(curr)
			return
		}
		// CAS failed, retry with the new curr value
	}
}

// get retrieves the counter value from cache
func (cc *counterCache) get(streamID string, day int64) (uint64, bool) {
	key := makeStreamDayKey(streamID, day)

	curr := cc.curr.Load()
	if v, ok := curr.Load(key); ok {
		if count, ok := v.(uint64); ok {
			return count, true
		}
	}

	prev := cc.prev.Load()
	if v, ok := prev.Load(key); ok {
		if count, ok := v.(uint64); ok {
			// Promote to current cache
			curr.Store(key, count)
			return count, true
		}
	}

	return 0, false
}

// set stores the counter value in cache and triggers cleanup if needed
func (cc *counterCache) set(streamID string, day int64, count uint64) {
	key := makeStreamDayKey(streamID, day)
	curr := cc.curr.Load()
	curr.Store(key, count)

	// Increment operation count and trigger cleanup if interval reached
	opCount := cc.operationCount.Add(1)
	if opCount%cc.cleanupInterval == 0 {
		cc.clean()
	}
}

// makeStreamDayKey creates a cache key for (streamID, day)
func makeStreamDayKey(streamID string, day int64) string {
	// Use a string key for sync.Map
	return fmt.Sprintf("%s:%d", streamID, day)
}

// mustCreateStreamCounter creates a new streamCounter at the given path
func mustCreateStreamCounter(path string) {
	fs.MustMkdirFailIfExist(path)
	fs.MustSyncPathAndParentDir(path)
}

// mustOpenStreamCounter opens streamCounter at the given path
func mustOpenStreamCounter(path, partitionName string, flushInterval time.Duration) *streamCounter {
	sc := &streamCounter{
		path:          path,
		partitionName: partitionName,
		flushInterval: flushInterval,
		cache:         newCounterCache(),
	}

	var isReadOnly atomic.Bool
	sc.tb = mergeset.MustOpenTable(path, flushInterval, nil, nil, &isReadOnly)

	return sc
}

// MustClose closes the streamCounter
func (sc *streamCounter) MustClose() {
	sc.tb.MustClose()
	sc.tb = nil

	// Clean up cache
	if sc.cache != nil {
		sc.cache = nil
	}

	sc.partitionName = ""
	sc.path = ""
}

// DebugFlush flushes in-memory data to disk. This is useful for tests.
func (sc *streamCounter) DebugFlush() {
	sc.tb.DebugFlush()
}

// marshalItem marshals a (streamID, day, count) item for storage
// Format: [nsPrefix:8][streamID][day:8][count:8]
func (sc *streamCounter) marshalItem(streamID string, day int64, count uint64) []byte {
	var bb bytesutil.ByteBuffer
	bb.B = encoding.MarshalUint64(bb.B, uint64(nsPrefixStreamCounter))
	bb.B = append(bb.B, streamID...)
	// Store day as fixed 8 bytes for easier unmarshaling
	bb.B = encoding.MarshalInt64(bb.B, day)
	bb.B = encoding.MarshalUint64(bb.B, count)
	return bb.B
}

// unmarshalItem unmarshals a (streamID, day, count) item from storage
func (sc *streamCounter) unmarshalItem(item []byte) (streamID string, day int64, count uint64, err error) {
	src := item

	// Skip namespace prefix (uint64)
	if len(src) < 8 {
		return "", 0, 0, fmt.Errorf("invalid item: too short for namespace prefix")
	}
	src = src[8:]

	// Unmarshal count (last 8 bytes)
	if len(src) < 16 { // Need at least 8 bytes for day + 8 bytes for count
		return "", 0, 0, fmt.Errorf("invalid item: too short for day and count")
	}
	count = encoding.UnmarshalUint64(src[len(src)-8:])
	src = src[:len(src)-8]

	// Unmarshal day (last 8 bytes of remaining)
	day = encoding.UnmarshalInt64(src[len(src)-8:])
	src = src[:len(src)-8]

	// Everything remaining is streamID
	streamID = string(src)

	return streamID, day, count, nil
}

// IncIfAllowed increments the counter for (streamID, day) if it doesn't exceed maxCount.
// Returns (allowed, newCount) where allowed is true if increment was permitted.
func (sc *streamCounter) IncIfAllowed(sid *streamID, day int64, maxCount uint64) (bool, uint64) {
	if maxCount == 0 {
		// No limit configured
		return true, 0
	}

	streamIDStr := sid.String()

	// Try to get from cache first
	count, ok := sc.cache.get(streamIDStr, day)
	if ok {
		if count >= maxCount {
			// Already exceeded limit
			return false, count
		}
		// Increment in cache and storage
		newCount := count + 1
		sc.cache.set(streamIDStr, day, newCount)
		sc.writeToStorage(sid, day, newCount)
		return true, newCount
	}

	// Not in cache, check persistent storage
	count = sc.getFromStorage(sid, day)
	if count >= maxCount {
		// Store in cache to avoid future storage lookups
		sc.cache.set(streamIDStr, day, count)
		return false, count
	}

	// Increment and store in both cache and storage
	newCount := count + 1
	sc.cache.set(streamIDStr, day, newCount)
	sc.writeToStorage(sid, day, newCount)
	return true, newCount
}

// writeToStorage writes the current count for (streamID, day) to persistent storage
func (sc *streamCounter) writeToStorage(sid *streamID, day int64, count uint64) {
	streamIDStr := sid.String()
	item := sc.marshalItem(streamIDStr, day, count)
	sc.tb.AddItems([][]byte{item})
}

// getFromStorage retrieves the counter value from persistent storage
func (sc *streamCounter) getFromStorage(sid *streamID, day int64) uint64 {
	// Create search key for the (streamID, day)
	searchKey := sc.marshalSearchKey(sid, day)

	var ts mergeset.TableSearch
	ts.Init(sc.tb, false)
	defer ts.MustClose()

	var count uint64

	// Search for exact match
	err := ts.FirstItemWithPrefix(searchKey)
	if err != nil {
		return 0
	}

	// Check if this is the exact item we're looking for
	for ts.NextItem() {
		item := ts.Item
		streamIDStr, itemDay, itemCount, err := sc.unmarshalItem(item)
		if err != nil {
			logger.Panicf("FATAL: error unmarshaling counter item: %s", err)
		}

		// Verify this is the exact (streamID, day) we're looking for
		if itemDay == day {
			sidStr := sid.String()
			if streamIDStr == sidStr {
				count = itemCount
				break
			}
		}
	}

	return count
}

// marshalSearchKey creates a search key for finding a (streamID, day) counter
func (sc *streamCounter) marshalSearchKey(sid *streamID, day int64) []byte {
	var bb bytesutil.ByteBuffer
	bb.B = encoding.MarshalUint64(bb.B, uint64(nsPrefixStreamCounter))
	bb.B = sid.marshal(bb.B)
	bb.B = encoding.MarshalInt64(bb.B, day)
	return bb.B
}

// Get returns the current count for (streamID, day)
func (sc *streamCounter) Get(sid *streamID, day int64) uint64 {
	streamIDStr := sid.String()

	// Try cache first
	if count, ok := sc.cache.get(streamIDStr, day); ok {
		return count
	}

	// Fall back to storage
	return sc.getFromStorage(sid, day)
}

// CleanupOldDays removes counter entries for days older than minDay
func (sc *streamCounter) CleanupOldDays(minDay int64) {
	// This is a no-op for now. In production, you might want to implement
	// periodic cleanup of old counter entries to prevent unbounded growth.
	// The mergeset.Table should handle compaction, but explicit cleanup
	// could be added here if needed.
	logger.Infof("partition %s: streamCounter cleanup not yet implemented for minDay=%d", sc.partitionName, minDay)
}
