Distinguish duplicate requests from repeated polling in OrderedGetStore

`default-engine/src/json.rs::tests::OrderedGetStore` uses one queue entry and one waker per path.
It rejects duplicate paths at construction. Its pending-future branch also inserts a waker and
panics if a previous waker exists, conflating a distinct duplicate request with a valid re-poll
of the same pending future. The removed TODO proposed supporting duplicate requests.

Make the fixture handle ordinary future re-polling without panicking or losing a wakeup. Decide
whether distinct requests for the same path should be supported through request identities or
rejected by an explicit fixture contract. Keep HEAD probes outside the content-ordering queue.

Acceptance: deterministic tests re-poll a pending GET before its predecessor completes, exercise
successor registration before and after dequeueing, and verify the chosen duplicate-request
behavior without hangs. Run the ordering tests with both executor implementations.
