Test custom URL-handler dispatch without relying on an HDFS connection error

`default-engine/src/storage.rs::tests::test_add_hdfs_scheme` registers an HDFS handler and infers
that dispatch worked by asserting that construction fails with the string `HdfsObjectStore`.
The assertion depends on a backend's connection and error behavior rather than observing the
registry callback. It also registers a handler in process-global state without cleaning it up.

Add a deterministic dispatch test using a uniquely named custom scheme and an in-memory store.
Observe callback invocation, the received URL and options, and the returned store. Restore or
remove the registration after the test. Keep any HDFS-specific integration coverage separate
from the registry test.

Acceptance: the dispatch test passes offline, does not depend on backend error strings, verifies
forwarded options, and leaves no registration that can interfere with concurrent tests.
