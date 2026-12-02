# Poll prefetched work and fuse blocking stream adapters

`FileStream` polls the next file's open future while consuming the current reader. Rust futures
need polling to make progress; storing that future alone would not overlap file opening with
decoding. `NextOpen` retains either the pending future or its completed reader until the current
file ends, including when the configured error policy skips a failed file.

The synchronous stream adapters move a stream into the executor future and return it with the
next item because executor futures own their inputs. They restore it only after a yielded item.
After `None`, the adapter remains fused so it cannot poll a stream that has already ended.

Cancellation races both initial stream construction and subsequent polls. Losing the race drops
the future and its stream, releases buffered work, and leaves the adapter without a stream. It
then produces one terminal cancellation error. Tests include futures that never complete on their
own and tokens fired after polling begins, exercising the race beyond the already-cancelled path.

Source: [`file_stream.rs`](../../default-engine/src/file_stream.rs), `NextOpen` and
`FileStream::poll_inner`; [`lib.rs`](../../default-engine/src/lib.rs),
`block_on_or_cancelled`, `BlockingStreamIterator`, and `CancellableStreamIterator`.
