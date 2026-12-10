package bytestream_test

// Port of tests/byte_stream_speed_test.cc
//
// The handout: "Anything faster than 0.1 Gbit/s (in other words, 100 million
// bits per second) is acceptable for purposes of this class, for the three
// pop lengths tested."
//
// 0.1 Gbit/s = 12.5 MB/s, so moving the 10,000,000 test bytes must take less
// than 0.8 s for each of the three pop lengths (4096, 128 and 32).
//
// What is measured (exactly like the C++ test): a 10 MB random payload cut
// into 1500-byte writes is pushed through a stream of capacity 32768. In every
// loop iteration the writer pushes at most one chunk (only if the whole chunk
// fits) and the reader peeks, takes at most `readSize` bytes of the peeked
// view, appends them to an output slice and pops them. Setup and the final
// comparison with the input are outside of the timed region.
//
//	go test -run TestSpeed -v          # pass/fail against 0.1 Gbit/s, with numbers
//	go test -bench . -benchmem         # steadier numbers + allocations, for tuning

import (
	"bytes"
	"fmt"
	"math/rand"
	"testing"
	"time"

	"github.com/matino/go-stanford-cs144/pkg/bytestream"
)

const (
	speedInputLen   = 10_000_000
	speedCapacity   = 32768
	speedSeed       = 789
	speedWriteSize  = 1500
	minGbitPerSec   = 0.1
	speedTimeLimit  = 10 * time.Second // safety net: a correct run needs < 1 s
	speedCheckEvery = 1 << 16          // iterations between deadline checks
)

var speedReadSizes = []int{4096, 128, 32}

// makeInput returns the payload and its split into writeSize-byte chunks (the
// chunks are sub-slices of data: building them costs nothing during timing).
func makeInput(inputLen int, seed int64, writeSize int) ([]byte, [][]byte) {
	data := make([]byte, inputLen)
	rand.New(rand.NewSource(seed)).Read(data)
	chunks := make([][]byte, 0, inputLen/writeSize+1)
	for i := 0; i < len(data); i += writeSize {
		chunks = append(chunks, data[i:min(i+writeSize, len(data))])
	}
	return data, chunks
}

// transfer runs the C++ speed-test loop and appends everything received to out.
func transfer(bs *bytestream.ByteStream, chunks [][]byte, readSize int, out []byte) ([]byte, error) {
	w, r := bs.Writer(), bs.Reader()
	deadline := time.Now().Add(speedTimeLimit)
	next := 0

	for iter := 1; !r.IsFinished(); iter++ {
		if next == len(chunks) {
			if !w.IsClosed() {
				w.Close()
			}
		} else if uint64(len(chunks[next])) <= w.AvailableCapacity() {
			w.Push(chunks[next])
			next++
		}

		if r.BytesBuffered() > 0 {
			peeked := r.Peek()
			if len(peeked) > readSize {
				peeked = peeked[:readSize]
			}
			if len(peeked) == 0 {
				return out, bytestream.ErrEmptyPeek
			}
			out = append(out, peeked...)
			r.Pop(uint64(len(peeked)))
		}

		if iter%speedCheckEvery == 0 && time.Now().After(deadline) {
			return out, fmt.Errorf("gave up after %v: stream is not making progress", speedTimeLimit)
		}
	}
	return out, nil
}

func TestSpeed(t *testing.T) {
	data, chunks := makeInput(speedInputLen, speedSeed, speedWriteSize)

	broken := false // set when a run fails outright, so we don't wait 10 s three times
	for _, readSize := range speedReadSizes {
		t.Run(fmt.Sprintf("pop length %d", readSize), func(t *testing.T) {
			if broken {
				t.Skip("skipped: the previous pop length did not complete")
			}
			bs := bytestream.New(speedCapacity)
			out := make([]byte, 0, len(data))

			start := time.Now()
			out, err := transfer(bs, chunks, readSize, out)
			elapsed := time.Since(start)
			if err != nil {
				broken = true
				t.Fatal(err)
			}

			if !bytes.Equal(data, out) {
				broken = true
				t.Fatal("mismatch between data written and data read")
			}

			gbit := 8 * float64(len(data)) / elapsed.Seconds() / 1e9
			t.Logf("ByteStream with capacity=%d, write_size=%d, read_size=%d reached %.2f Gbit/s (%v)",
				speedCapacity, speedWriteSize, readSize, gbit, elapsed.Round(time.Millisecond))
			if gbit < minGbitPerSec {
				t.Fatalf("ByteStream did not meet minimum speed of %.1f Gbit/s", minGbitPerSec)
			}
		})
	}
}

// BenchmarkByteStream moves the same 10 MB payload per iteration. Use it to
// compare designs: `go test -bench . -benchmem`. "MB/s" is the interesting
// column (the course threshold is 12.5 MB/s); allocs/op shows how much garbage
// the design creates per 10 MB transferred.
func BenchmarkByteStream(b *testing.B) {
	data, chunks := makeInput(speedInputLen, speedSeed, speedWriteSize)
	out := make([]byte, 0, len(data))

	for _, readSize := range speedReadSizes {
		b.Run(fmt.Sprintf("pop_%d", readSize), func(b *testing.B) {
			b.SetBytes(int64(len(data)))
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				bs := bytestream.New(speedCapacity)
				var err error
				if out, err = transfer(bs, chunks, readSize, out[:0]); err != nil {
					b.Fatal(err)
				}
			}
			b.StopTimer()
			if !bytes.Equal(data, out) {
				b.Fatal("mismatch between data written and data read")
			}
		})
	}
}
