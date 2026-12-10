// Package bytestream is a Go port of CS144 Checkpoint 0:
// "An in-memory reliable byte stream".
//
// Mental model (from the handout): bytes are written on the Writer side and
// come out, in the same order, on the Reader side. The stream is finite: the
// writer can Close() it, and once the reader has drained everything the
// stream is "finished" (EOF). The stream is bounded by a *capacity*, which
// limits the number of bytes held in memory at once (pushed but not yet
// popped) -- NOT the total length of the stream. A stream with capacity 1 can
// carry terabytes if the reader keeps up.
//
// The stream is used from a single goroutine. No locking is needed.
package bytestream

import "errors"

// ErrEmptyPeek is returned by ReadUpTo when Peek() returned an empty view even
// though BytesBuffered() > 0 (which violates the Reader contract).
var ErrEmptyPeek = errors.New("bytestream: Peek() returned an empty slice while bytes are buffered")

// Writer is the input side of the stream.
type Writer interface {
	// Push appends as much of data as currently fits, i.e. at most
	// AvailableCapacity() bytes, taken from the front of data. The rest is
	// silently discarded (it is NOT an error; the caller is expected to look
	// at AvailableCapacity()/BytesPushed() and retry later).
	//
	// Push must NOT retain data (or alias it): the caller may reuse or modify
	// the slice as soon as Push returns. Copy what you keep.
	//
	// Pushing an empty slice is always fine, including after Close().
	Push(data []byte)

	// Close signals that the stream has reached its ending: nothing more will
	// be written. Calling Close more than once is fine.
	Close()

	// IsClosed reports whether Close has been called.
	IsClosed() bool

	// AvailableCapacity is how many bytes can be pushed right now:
	// capacity minus the bytes currently buffered.
	AvailableCapacity() uint64

	// BytesPushed is the total number of bytes *accepted* by the stream since
	// its creation (bytes discarded by Push because of lack of capacity do
	// not count).
	BytesPushed() uint64
}

// Reader is the output side of the stream.
type Reader interface {
	// Peek returns a read-only view of the next buffered bytes, without
	// consuming them.
	//
	//   - If BytesBuffered() > 0, the view MUST be non-empty, and must be a
	//     prefix of the buffered bytes (never longer than BytesBuffered()).
	//   - It does not have to be the *whole* buffer (e.g. a ring buffer may
	//     return only the part up to the wrap-around point) but the longer
	//     the better: callers that get 1 byte at a time do a lot more work.
	//   - If nothing is buffered, return an empty slice.
	//   - The caller must not modify the returned slice, and it is only valid
	//     until the next call to Push or Pop.
	//   - Peek must be cheap: no O(buffer) copying.
	Peek() []byte

	// Pop removes n bytes from the front of the buffer. Callers only pop
	// bytes they know are there (n <= BytesBuffered(), usually n <= len of
	// the last Peek). What to do for larger n is not tested; decide
	// (clamp, panic, ...) and document it.
	//
	// Pop must be cheap: O(1) in the size of the buffer, not O(buffer).
	Pop(n uint64)

	// IsFinished reports whether the stream is closed AND fully popped.
	IsFinished() bool

	// BytesBuffered is the number of bytes currently buffered
	// (pushed and not yet popped).
	BytesBuffered() uint64

	// BytesPopped is the total number of bytes popped since creation.
	BytesPopped() uint64
}

// ByteStream owns the state shared by both ends. It implements both Writer
// and Reader; hand out the narrow views with Writer() and Reader() so that
// code which should only write (or only read) cannot do the other thing.
type ByteStream struct {
	err    bool
	closed bool

	buffer   []byte
	capacity uint64
	pushed   uint64
	popped   uint64
}

// Compile-time checks that *ByteStream satisfies both interfaces.
var (
	_ Writer = (*ByteStream)(nil)
	_ Reader = (*ByteStream)(nil)
)

// New creates a stream that holds at most capacity bytes at a time.
// capacity must be greater than 0; New panics otherwise.
func New(capacity uint64) *ByteStream {
	if capacity == 0 {
		panic("bytestream: capacity must be > 0")
	}
	return &ByteStream{
		capacity: capacity,
		buffer:   make([]byte, capacity),
	}
}

// Writer returns the writing end of the stream.
func (b *ByteStream) Writer() Writer { return b }

// Reader returns the reading end of the stream.
func (b *ByteStream) Reader() Reader { return b }

// SetError signals that the stream suffered an error.
func (b *ByteStream) SetError() { b.err = true }

// HasError reports whether the stream has had an error.
func (b *ByteStream) HasError() bool { return b.err }

func (b *ByteStream) Push(data []byte) {
	if b.closed {
		return
	}

	end := min(uint64(len(data)), b.AvailableCapacity())

	data = data[:end]

	start := b.pushed % b.capacity
	copied := copy(b.buffer[start:], data)
	copy(b.buffer, data[copied:])

	b.pushed += end
}

func (b *ByteStream) Close() {
	b.closed = true
}

func (b *ByteStream) IsClosed() bool {
	return b.closed
}

func (b *ByteStream) AvailableCapacity() uint64 {
	return b.capacity - b.BytesBuffered()
}

func (b *ByteStream) BytesPushed() uint64 {
	return b.pushed
}

func (b *ByteStream) Peek() []byte {
	if b.BytesBuffered() == 0 {
		return nil
	}

	start := b.popped % b.capacity
	end := min(start+b.BytesBuffered(), b.capacity)
	return b.buffer[start:end]
}

func (b *ByteStream) Pop(n uint64) {
	b.popped += min(n, b.BytesBuffered())
}

func (b *ByteStream) IsFinished() bool {
	return b.closed && b.BytesBuffered() == 0
}

func (b *ByteStream) BytesBuffered() uint64 {
	return b.pushed - b.popped
}

func (b *ByteStream) BytesPopped() uint64 {
	return b.popped
}

// ReadUpTo peeks and pops at most maxLen bytes from r and returns them as a
// freshly allocated slice. It returns fewer bytes if fewer are buffered.
// Mirrors the C++ helper `read(Reader&, uint64_t max_len, string& out)`.
func ReadUpTo(r Reader, maxLen uint64) ([]byte, error) {
	out := make([]byte, 0, min(maxLen, r.BytesBuffered()))
	for uint64(len(out)) < maxLen && r.BytesBuffered() > 0 {
		view := r.Peek()
		if len(view) == 0 {
			return out, ErrEmptyPeek
		}

		view = view[:min(uint64(len(view)), maxLen-uint64(len(out)))]
		out = append(out, view...)
		r.Pop(uint64(len(view)))
	}
	return out, nil
}
