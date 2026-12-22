package pool

import "github.com/sambitdutta/e164hub/internal/buffer"

type PoolWatcher struct {
	buffers []*buffer.Buffer
}

func (w *PoolWatcher) RegisterBuffer(buffer *buffer.Buffer) {
	w.buffers = append(w.buffers, buffer)
}

func (w *PoolWatcher) UnregisterBuffer(buffer *buffer.Buffer) {
	for i, b := range w.buffers {
		if b == buffer {
			w.buffers = append(w.buffers[:i], w.buffers[i+1:]...)
			return
		}
	}
}

func (w *PoolWatcher) GetBufferCount() int {
	return len(w.buffers)
}

func (w *PoolWatcher) GetBuffers() []*buffer.Buffer {
	return w.buffers
}
