package buffer

import (
	"errors"
	"io"

	slab "github.com/steveyen/go-slab"
)

type BufferArena struct {
	slabSize  int
	chunkSize int
	allocated *int
	arena     *slab.Arena
}

func NewBufferArena(chunkSize, slabSize int) *BufferArena {
	a := &BufferArena{
		slabSize:  slabSize,
		chunkSize: chunkSize,
		allocated: new(int),
	}
	a.Reset()
	return a
}

func (p *BufferArena) Allocated() int {
	return *p.allocated
}

func (p *BufferArena) ChunkSize() int {
	return p.chunkSize
}

func (p *BufferArena) SlabSize() int {
	return p.slabSize
}

func (p *BufferArena) Reset() {
	p.arena = slab.NewArena(p.chunkSize, p.slabSize, 1, func(size int) []byte {
		b := make([]byte, size)
		*p.allocated += cap(b)
		return b
	})
	*p.allocated = 0
}

func (p *BufferArena) NewBuffer() *Buffer {
	return &Buffer{p: p}
}

type Buffer struct {
	p    *BufferArena
	head []byte
	curr []byte
	len  int
}

func (b *Buffer) Write(buf []byte) (int, error) {
	if b.head == nil {
		b.allocHeadChunk()
	}

	pos := b.len % b.p.chunkSize
	if pos == 0 && b.len > 0 {
		// the current chunk is full, alloc a new one
		b.allocNextChunk()
	}

	var written int
	for {
		n := copy(b.curr[pos:], buf)
		written += n
		b.len += n
		if n == len(buf) {
			break
		} else {
			buf = buf[n:]
			pos = 0
			b.allocNextChunk()
		}
	}

	return written, nil
}

func (b *Buffer) Read(p []byte) (n int, err error) {
	var chunk []byte
	bytesRead := 0
	for chunk = b.head; bytesRead < len(p) && chunk != nil; chunk = b.p.arena.GetNext(chunk) {
		bytesRead += copy(p[bytesRead:], chunk)
		b.p.arena.DecRef(chunk)
	}

	if chunk != nil {
		b.p.arena.DecRef(chunk)
	}

	if bytesRead == 0 && len(p) > 0 {
		return 0, io.EOF
	}

	return bytesRead, nil
}

// ReadAt reads len(p) bytes into p starting at offset off in the buffer.
// It returns the number of bytes read and an error if any.
// At end of file, that error is io.EOF.
func (b *Buffer) ReadAt(p []byte, off int64) (n int, err error) {
	if off < 0 {
		return 0, errors.New("buffer.Buffer.ReadAt: negative offset")
	}
	if off >= int64(b.len) {
		return 0, io.EOF
	}

	// Find the starting chunk and position
	chunk := b.head
	b.p.arena.AddRef(chunk) // Initial reference for the loop
	chunkOffset := int64(0)
	for off >= chunkOffset+int64(b.p.chunkSize) {
		chunkOffset += int64(b.p.chunkSize)
		next := b.p.arena.GetNext(chunk)
		b.p.arena.DecRef(chunk) // Decrement the old chunk's ref
		chunk = next
		if chunk == nil {
			// This should not happen if offset is managed correctly, but as a safeguard:
			return 0, io.EOF
		}
	}

	bytesCopied := 0
	inChunkOffset := off - chunkOffset

	// Read from chunks until p is full or buffer ends
	for bytesCopied < len(p) && chunk != nil {
		toCopy := copy(p[bytesCopied:], chunk[inChunkOffset:])
		bytesCopied += toCopy
		inChunkOffset = 0 // Subsequent chunks are read from the beginning

		next := b.p.arena.GetNext(chunk)
		b.p.arena.DecRef(chunk) // Decrement the chunk we just read from
		chunk = next
	}

	if chunk != nil {
		b.p.arena.DecRef(chunk)
	}

	// Per io.Reader contract, returning a non-zero number of bytes
	// at the end of the input stream may return either err == EOF or err == nil.
	// The next Read should return 0, io.EOF. We choose to return nil here if we read anything.
	if bytesCopied > 0 && bytesCopied < len(p) {
		return bytesCopied, nil
	}

	if bytesCopied == 0 && len(p) > 0 {
		return 0, io.EOF
	}

	return bytesCopied, nil
}

func (b *Buffer) WriteTo(dst io.Writer) (n int64, err error) {
	if b.len == 0 {
		return 0, nil
	}

	b.p.arena.AddRef(b.head)

	remaining := b.len
	for chunk := b.head; chunk != nil; chunk = b.p.arena.GetNext(chunk) {
		c, err := dst.Write(chunk[0:b.min(remaining, len(chunk))])
		b.p.arena.DecRef(chunk)
		if err != nil {
			return n, err
		}
		remaining -= c
		n += int64(c)
	}

	return n, err
}

func (b *Buffer) Len() int {
	return b.len
}

func (b *Buffer) Reset() {
	if b.head == nil {
		return
	}
	b.p.arena.DecRef(b.head)
	b.head = nil
	b.curr = nil
	b.len = 0
}

func (b *Buffer) allocHeadChunk() {
	b.head = b.p.arena.Alloc(b.p.chunkSize)
	b.curr = b.head
}

func (b *Buffer) allocNextChunk() {
	next := b.p.arena.Alloc(b.p.chunkSize)
	b.p.arena.SetNext(b.curr, next)
	b.p.arena.DecRef(next)
	b.curr = next
}

func (b *Buffer) min(x, y int) int {
	if x < y {
		return x
	}
	return y
}
