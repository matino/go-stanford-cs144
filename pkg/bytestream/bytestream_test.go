package bytestream_test

import (
	"fmt"
	"math/rand"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/matino/go-stanford-cs144/pkg/bytestream"
)

// state is a snapshot of everything observable about a stream except its
// contents. Comparing whole structs gives one readable diff on failure.
type state struct {
	closed    bool
	finished  bool
	buffered  uint64
	available uint64
	pushed    uint64
	popped    uint64
}

func snapshot(b *bytestream.ByteStream) state {
	return state{
		closed:    b.IsClosed(),
		finished:  b.IsFinished(),
		buffered:  b.BytesBuffered(),
		available: b.AvailableCapacity(),
		pushed:    b.BytesPushed(),
		popped:    b.BytesPopped(),
	}
}

// drain pops everything using only Peek/Pop and returns what it saw. Along
// the way it checks the Reader contract: Peek is non-empty while bytes are
// buffered, never longer than what is buffered, and Pop(n) removes exactly n.
func drain(t *testing.T, r bytestream.Reader) []byte {
	t.Helper()
	var out []byte
	for buffered := r.BytesBuffered(); buffered > 0; buffered = r.BytesBuffered() {
		view := r.Peek()
		require.NotEmpty(t, view, "Peek() is empty although %d bytes are buffered", buffered)
		require.LessOrEqual(t, uint64(len(view)), buffered, "Peek() is longer than the buffer")
		out = append(out, view...)
		r.Pop(uint64(len(view)))
		require.Equal(t, buffered-uint64(len(view)), r.BytesBuffered(), "Pop(%d) removed the wrong amount", len(view))
	}
	return out
}

// An op is one step performed on a stream.
type op func(*bytestream.ByteStream)

func push(s string) op { return func(b *bytestream.ByteStream) { b.Push([]byte(s)) } }
func pop(n uint64) op  { return func(b *bytestream.ByteStream) { b.Pop(n) } }
func closeStream() op  { return func(b *bytestream.ByteStream) { b.Close() } }
func setError() op     { return func(b *bytestream.ByteStream) { b.SetError() } }
func repeat(n int, o op) op {
	return func(b *bytestream.ByteStream) {
		for range n {
			o(b)
		}
	}
}

func TestNew(t *testing.T) {
	b := bytestream.New(15)

	assert.Equal(t, state{available: 15}, snapshot(b))
	assert.False(t, b.HasError())
	assert.Empty(t, b.Peek(), "Peek() of an empty stream")
}

func TestNewPanicsOnZeroCapacity(t *testing.T) {
	assert.Panics(t, func() { bytestream.New(0) })
}

func TestSetError(t *testing.T) {
	b := bytestream.New(15)
	b.SetError()

	assert.True(t, b.HasError())
	assert.Equal(t, state{available: 15}, snapshot(b), "an error must not close or finish the stream")
}

// TestScenarios runs a sequence of operations and checks the resulting state
// and the bytes that come out. It covers the Stanford one-write, two-writes
// and capacity tests, plus the ring-buffer wrap-around cases.
func TestScenarios(t *testing.T) {
	tests := []struct {
		name     string
		capacity uint64
		ops      []op
		want     state
		contents string // what Peek/Pop yields afterwards
	}{
		{
			name:     "write",
			capacity: 15,
			ops:      []op{push("cat")},
			want:     state{buffered: 3, available: 12, pushed: 3},
			contents: "cat",
		},
		{
			name:     "write then close",
			capacity: 15,
			ops:      []op{push("cat"), closeStream()},
			want:     state{closed: true, buffered: 3, available: 12, pushed: 3},
			contents: "cat",
		},
		{
			name:     "write, close, pop all: finished",
			capacity: 15,
			ops:      []op{push("cat"), closeStream(), pop(3)},
			want:     state{closed: true, finished: true, available: 15, pushed: 3, popped: 3},
		},
		{
			name:     "write, pop all, close: finished",
			capacity: 15,
			ops:      []op{push("cat"), pop(3), closeStream()},
			want:     state{closed: true, finished: true, available: 15, pushed: 3, popped: 3},
		},
		{
			name:     "write, pop all: not finished while open",
			capacity: 15,
			ops:      []op{push("cat"), pop(3)},
			want:     state{available: 15, pushed: 3, popped: 3},
		},
		{
			name:     "partial pops",
			capacity: 15,
			ops:      []op{push("cat"), pop(1)},
			want:     state{buffered: 2, available: 13, pushed: 3, popped: 1},
			contents: "at",
		},
		{
			name:     "close is idempotent",
			capacity: 15,
			ops:      []op{push("hello"), closeStream(), closeStream(), closeStream(), pop(4)},
			want:     state{closed: true, buffered: 1, available: 14, pushed: 5, popped: 4},
			contents: "o",
		},
		{
			name:     "empty push after close is fine",
			capacity: 15,
			ops:      []op{push("hello world"), closeStream(), push("")},
			want:     state{closed: true, buffered: 11, available: 4, pushed: 11},
			contents: "hello world",
		},
		{
			name:     "empty push on closed empty stream",
			capacity: 15,
			ops:      []op{closeStream(), push("")},
			want:     state{closed: true, finished: true, available: 15},
		},
		{
			name:     "two writes",
			capacity: 15,
			ops:      []op{push("cat"), push("tac")},
			want:     state{buffered: 6, available: 9, pushed: 6},
			contents: "cattac",
		},
		{
			name:     "two writes, partial pop",
			capacity: 15,
			ops:      []op{push("cat"), push("tac"), closeStream(), pop(2)},
			want:     state{closed: true, buffered: 4, available: 11, pushed: 6, popped: 2},
			contents: "ttac",
		},
		{
			name:     "write, pop, write",
			capacity: 15,
			ops:      []op{push("cat"), pop(2), push("tac")},
			want:     state{buffered: 4, available: 11, pushed: 6, popped: 2},
			contents: "ttac",
		},
		{
			name:     "empty pushes change nothing",
			capacity: 2,
			ops:      []op{repeat(5, push("")), push("cat"), repeat(5, push("")), pop(1), repeat(3, push(""))},
			want:     state{buffered: 1, available: 1, pushed: 2, popped: 1},
			contents: "a",
		},

		// Capacity: only what fits is kept, from the front of the data.
		{
			name:     "push beyond capacity is truncated",
			capacity: 2,
			ops:      []op{push("cat")},
			want:     state{buffered: 2, available: 0, pushed: 2},
			contents: "ca",
		},
		{
			name:     "push to a full stream is dropped",
			capacity: 2,
			ops:      []op{push("cat"), push("t")},
			want:     state{buffered: 2, available: 0, pushed: 2},
			contents: "ca",
		},
		{
			name:     "overwrite, clear, overwrite",
			capacity: 2,
			ops:      []op{push("cat"), pop(2), push("tac")},
			want:     state{buffered: 2, available: 0, pushed: 4, popped: 2},
			contents: "ta",
		},
		{
			name:     "overwrite, pop one, overwrite",
			capacity: 2,
			ops:      []op{push("cat"), pop(1), push("tac")},
			want:     state{buffered: 2, available: 0, pushed: 3, popped: 1},
			contents: "at",
		},
		{
			name:     "data wraps around the end of the buffer",
			capacity: 8,
			ops:      []op{push("abcdef"), pop(5), push("ghijkl"), pop(3), push("mnopqrs")},
			want:     state{buffered: 8, available: 0, pushed: 16, popped: 8},
			contents: "ijklmnop",
		},
		{
			name:     "write fills exactly to the end, then wraps",
			capacity: 4,
			ops:      []op{push("abcd"), pop(4), push("efgh"), pop(2), push("ij")},
			want:     state{buffered: 4, available: 0, pushed: 10, popped: 6},
			contents: "ghij",
		},

		// Edge cases.
		{
			name:     "pop more than buffered is clamped",
			capacity: 8,
			ops:      []op{push("abc"), pop(5)},
			want:     state{available: 8, pushed: 3, popped: 3},
		},
		{
			name:     "pop on an empty stream does nothing",
			capacity: 8,
			ops:      []op{pop(3)},
			want:     state{available: 8},
		},
		{
			name:     "SetError does not affect the stream's data",
			capacity: 15,
			ops:      []op{push("cat"), setError()},
			want:     state{buffered: 3, available: 12, pushed: 3},
			contents: "cat",
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			b := bytestream.New(tc.capacity)
			for _, o := range tc.ops {
				o(b)
			}

			require.Equal(t, tc.want, snapshot(b))
			// Peeking is read-only: asking twice gives the same answer.
			require.Equal(t, string(b.Peek()), string(b.Peek()))
			require.Equal(t, tc.contents, string(drain(t, b)))

			// Fully drained: nothing buffered, all capacity available again.
			assert.Equal(t, snapshot(b).pushed, snapshot(b).popped)
			assert.Equal(t, tc.capacity, b.AvailableCapacity())
			assert.Empty(t, b.Peek())
		})
	}
}

// ReadUpTo must return the first maxLen bytes in order, also when they wrap
// around the end of the underlying buffer.
func TestReadUpTo(t *testing.T) {
	tests := []struct {
		name     string
		maxLen   uint64
		want     string
		leftover string
	}{
		{"fewer than buffered", 5, "ghwxy", "zab"},
		{"exactly what is buffered", 8, "ghwxyzab", ""},
		{"more than buffered", 100, "ghwxyzab", ""},
		{"zero", 0, "", "ghwxyzab"},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			b := bytestream.New(8)
			push("abcdefgh")(b)
			pop(6)(b)         // "gh" left, near the end of the buffer
			push("wxyzab")(b) // buffered data is now "ghwxyzab" and wraps

			got, err := bytestream.ReadUpTo(b, tc.maxLen)
			require.NoError(t, err)
			assert.Equal(t, tc.want, string(got))
			assert.Equal(t, tc.leftover, string(drain(t, b)))
		})
	}
}

// Push takes a []byte the caller owns; like io.Writer.Write, the stream must
// copy what it keeps.
func TestPushDoesNotRetainCallerSlice(t *testing.T) {
	for _, tc := range []struct {
		name     string
		capacity uint64
		want     string
	}{
		{"everything fits", 15, "hello"},
		{"only a prefix fits", 3, "hel"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			b := bytestream.New(tc.capacity)
			buf := []byte("hello")
			b.Push(buf)
			copy(buf, "XXXXX") // caller reuses its buffer

			assert.Equal(t, tc.want, string(drain(t, b)))
		})
	}
}

// Capacity bounds the bytes held at once, not the stream length: a stream of
// capacity 1 can carry arbitrarily many bytes if the reader keeps up.
func TestCapacityOneCarriesLongStream(t *testing.T) {
	const n = 100_000
	b := bytestream.New(1)

	for i := range n {
		b.Push([]byte{byte(i)})
		require.Equal(t, []byte{byte(i)}, b.Peek(), "round %d", i)
		b.Pop(1)
	}

	assert.Equal(t, state{available: 1, pushed: n, popped: n}, snapshot(b))
}

// TestRandomized compares the stream with a trivial model (a slice of the
// input plus two counters) after every step. Pushes are random in size and
// often larger than what fits; pops are random up to the length of the last
// Peek. Seeds are fixed, so failures reproduce.
func TestRandomized(t *testing.T) {
	tests := []struct {
		inputLen, capacity int
		seed               int64
	}{
		{19, 3, 10110},
		{18, 17, 12345},
		{1111, 17, 98765},
		{4097, 4096, 11101},
		{100_000, 100_000, 144}, // capacity >= input: nothing is ever dropped
	}

	for _, tc := range tests {
		t.Run(fmt.Sprintf("input=%d capacity=%d", tc.inputLen, tc.capacity), func(t *testing.T) {
			rd := rand.New(rand.NewSource(tc.seed))
			data := make([]byte, tc.inputLen)
			rd.Read(data)

			b := bytestream.New(uint64(tc.capacity))
			var pushed, popped int // the model

			for popped < len(data) {
				// Write a random amount of the not-yet-accepted input.
				toPush := rd.Intn(len(data) - pushed + 1)
				b.Push(data[pushed : pushed+toPush])
				pushed += min(toPush, tc.capacity-(pushed-popped))
				if pushed == len(data) {
					b.Close()
				}

				// Read a random amount of the current Peek.
				view := b.Peek()
				if pushed > popped {
					require.NotEmpty(t, view)
				}
				require.LessOrEqual(t, popped+len(view), pushed)
				require.Equal(t, string(data[popped:popped+len(view)]), string(view))
				toPop := rd.Intn(len(view) + 1)
				b.Pop(uint64(toPop))
				popped += toPop

				require.Equal(t, uint64(pushed), b.BytesPushed())
				require.Equal(t, uint64(popped), b.BytesPopped())
				require.Equal(t, uint64(pushed-popped), b.BytesBuffered())
				require.Equal(t, uint64(tc.capacity-(pushed-popped)), b.AvailableCapacity())
			}

			assert.True(t, b.IsClosed())
			assert.True(t, b.IsFinished())
		})
	}
}
