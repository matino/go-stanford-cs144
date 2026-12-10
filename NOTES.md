## Lab 0

- `copy` is much faster than iterating over a slice
- A nice trick to write the data in a ring buffer:

```
copied := copy(buffer[start:], data)
copy(buffer, data[copied:])
```

- Interesting design choice to split `Peek()` and `Pop()`. Potential reason - the caller doesn't know how many bytes will be used in another operation:

```
view := r.Peek()
n, _ := conn.Write(view)   // may accept fewer bytes than len(view)
r.Pop(n)                   // consume only what was actually taken
```

- The `Push()` method silently discards the overflow. Implementing `io.Writer` interface (`Write(p []byte) (n int, err error)`) would be more idiomatic.