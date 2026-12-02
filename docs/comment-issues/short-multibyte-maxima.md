Retain valid maximum statistics for short multibyte strings

`default-engine/src/stats.rs::truncate_max_string` returns the original string early only when
its byte length is at most the prefix length. Its later search uses character indices. A string
with fewer than 32 characters but more than 32 UTF-8 bytes can therefore reach an empty search
range and return `None`, dropping an otherwise representable maximum statistic. The accumulator
tests explicitly cover this conservative omission.

Recognize strings within the character limit before concluding that no safe maximum exists.
Keep the ASCII fast path if useful, and preserve conservative upper bounds for longer strings,
the U+10FFFF search limit, and truncation only after file-level reduction.

Acceptance: short multibyte inputs retain their original maxima across Utf8, LargeUtf8, and
Utf8View single-batch and accumulator paths. Existing unrepresentable-bound and Unicode-boundary
tests must continue to pass. The change must never publish an underestimated maximum.
