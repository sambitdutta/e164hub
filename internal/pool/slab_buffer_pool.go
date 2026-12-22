package pool

// ADVANCED SLAB BUFFER POOL INTEGRATION
//
// Custom BufferPool implementation that allocates column page buffers
// from the slab arena instead of system heap. This provides maximum
// memory efficiency for high-throughput CDC workloads.

import (
	"io"

	"github.com/parquet-go/parquet-go"
	"github.com/sambitdutta/e164hub/internal/buffer"
)

// SlabBufferPool - Custom buffer pool that allocates from slab arena
type SlabBufferPool struct {
	arena   *buffer.BufferArena
	buffers []*buffer.Buffer // Pool of reusable buffers
	watcher *PoolWatcher
}

// NewSlabBufferPool creates a buffer pool that allocates from arena
func NewSlabBufferPool(arena *buffer.BufferArena) *SlabBufferPool {
	return &SlabBufferPool{
		arena:   arena,
		buffers: make([]*buffer.Buffer, 0, 16), // Pre-allocate pool
		watcher: &PoolWatcher{},
	}
}

// GetBuffer - Get a buffer from the pool (parquet.BufferPool interface)
func (pool *SlabBufferPool) GetBuffer() io.ReadWriteSeeker {
	// Try to reuse an existing buffer from pool
	if len(pool.buffers) > 0 {
		buf := pool.buffers[len(pool.buffers)-1]
		pool.buffers = pool.buffers[:len(pool.buffers)-1]
		buf.Reset()                      // Clear but keep arena allocation
		pool.watcher.RegisterBuffer(buf) // Register with watcher
		return &SlabReadWriteSeeker{buf: buf, pool: pool}
	}

	// Allocate new buffer from arena
	buf := pool.arena.NewBuffer()
	pool.watcher.RegisterBuffer(buf) // Register with watcher
	return &SlabReadWriteSeeker{buf: buf, pool: pool}
}

// PutBuffer - Return buffer to pool for reuse
func (pool *SlabBufferPool) PutBuffer(seeker io.ReadWriteSeeker) {
	if sbw, ok := seeker.(*SlabReadWriteSeeker); ok {
		// Return to pool for reuse (keep arena memory allocated)
		if len(pool.buffers) < cap(pool.buffers) {
			pool.watcher.UnregisterBuffer(sbw.buf)
			pool.buffers = append(pool.buffers, sbw.buf)
		} else {
			pool.watcher.UnregisterBuffer(sbw.buf)
			// Pool is full, let buffer be garbage collected
			sbw.buf.Reset() // Return arena memory

		}
	}
}

func (pool *SlabBufferPool) Reset() {
	for _, buf := range pool.buffers {
		buf.Reset()
	}
}

func (pool *SlabBufferPool) Len() int {
	count := 0
	bufs := pool.watcher.GetBuffers()
	for _, buf := range bufs {
		if buf != nil {
			count += buf.Len()
		}
	}
	return count
}

// SlabReadWriteSeeker - Wrapper to implement io.ReadWriteSeeker interface
type SlabReadWriteSeeker struct {
	buf    *buffer.Buffer
	pool   parquet.BufferPool // Reference to the pool for PutBuffer
	offset int64              // Current read/write position
}

func (w *SlabReadWriteSeeker) Write(data []byte) (int, error) {
	n, err := w.buf.Write(data)
	if err == nil {
		w.offset += int64(n)
	}
	return n, err
}

func (w *SlabReadWriteSeeker) Read(data []byte) (int, error) {
	if w.offset >= int64(w.buf.Len()) {
		return 0, io.EOF
	}

	// Calculate how much we can read
	available := int64(w.buf.Len()) - w.offset
	toRead := int64(len(data))
	if toRead > available {
		toRead = available
	}

	// Read from the chunked buffer by traversing chunks
	bytesRead, err := w.readFromChunkedBuffer(data[:toRead])
	if err == nil {
		w.offset += int64(bytesRead)
	}

	return bytesRead, err
}

// readFromChunkedBuffer - Read data from the chunked slab buffer structure
func (w *SlabReadWriteSeeker) readFromChunkedBuffer(data []byte) (int, error) {
	return w.buf.ReadAt(data, w.offset)
}

func (w *SlabReadWriteSeeker) Seek(offset int64, whence int) (int64, error) {
	switch whence {
	case io.SeekStart:
		w.offset = offset
	case io.SeekCurrent:
		w.offset += offset
	case io.SeekEnd:
		w.offset = int64(w.buf.Len()) + offset
	}
	if w.offset < 0 {
		w.offset = 0
	}
	return w.offset, nil
}
