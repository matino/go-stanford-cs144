# CS144 Checkpoint 0 in Go: an in-memory reliable byte stream

A Go port of the *starter code and tests* for
[CS144 check0](https://cs144.github.io/assignments/check0.pdf) (C++ originals:
<https://github.com/CS144/imp>). The interfaces, the stub and the tests are
here; **the implementation is yours to write.**

```
go.mod
bytestream/
  bytestream.go       <- YOU EDIT THIS: Writer/Reader interfaces + ByteStream stub
  bytestream_test.go  table-driven scenarios, edge cases and a randomized model check (testify)
  speed_test.go       port of byte_stream_speed_test.cc  + a `go test -bench`
```

## Running

```sh
go test ./...                       # everything
go test -run TestScenarios -v ./... # one group; add /name to pick one subtest
go test -run TestSpeed -v ./...     # speed test, prints the Gbit/s it reached
go test -bench . -benchmem ./...    # steadier throughput numbers + allocations
go test -race ./...                 # data-race/memory checks (slower, but TestSpeed still passes)
```

## What the stream must do

Distilled from the handout and the tests:

| Method | Contract |
|---|---|
| `Push(data)` | Keep at most `AvailableCapacity()` bytes from the **front** of `data`; silently drop the rest (not an error). Must **copy** what it keeps (caller may reuse the slice). `Push(nil)`/empty is always fine, also after `Close()`. |
| `Close()` | Idempotent. |
| `IsClosed()` | `Close()` was called. |
| `AvailableCapacity()` | `capacity - BytesBuffered()`. |
| `BytesPushed()` | Bytes *accepted* so far (dropped bytes don't count). |
| `Peek()` | Non-empty read-only view of the next bytes whenever `BytesBuffered() > 0`; never longer than `BytesBuffered()`; empty when nothing is buffered. Needn't be the whole buffer (a ring buffer may stop at its wrap point). Valid until the next `Push`/`Pop`. **No O(buffer) copying.** |
| `Pop(n)` | Drop `n` bytes from the front. **O(1)-ish, not O(buffer).** `n > BytesBuffered()` isn't tested: decide and document. |
| `IsFinished()` | closed **and** nothing buffered. |
| `BytesBuffered()` / `BytesPopped()` | currently buffered / total popped. |
| `SetError()` / `HasError()` | Provided already; independent of everything else. |

Capacity bounds the bytes held **at once**, not the stream length: a capacity-1
stream can carry gigabytes if the reader keeps up.

## Design notes (no spoilers on the data structure itself)

Things worth deciding on purpose:

- **Where do the bytes live?** The two classic options are a fixed ring buffer
  and a queue of chunks. Compare them on: `Peek` length (ring buffers wrap),
  allocations per `Push`, and how easy `Pop(n)` is when `n` spans chunks.
- **`Push` must copy**, because the argument is `[]byte`, which the caller still owns.
- **Unsigned arithmetic**: all sizes are `uint64`. `capacity - buffered` and
  `n - len(x)` underflow silently instead of going negative.
- **Capacity 0 and 1** are legal. Watch for `% capacity` with capacity 0.
- `b.buf = b.buf[n:]` style "pop by reslicing" is simple, but think about what
  `append` then does to memory over a long-running stream.
