# Use version-scoped rule environments

The target design binds each rule's evidence to the effective protocol and metadata of the version
it concerns, including updates anywhere in that commit, independently of action line order.
Transition checks also use preceding table state; historical serialization schemas retain their
own [evidence origin](0003-retain-historical-file-evidence.md). Facts carry provenance and preserve
unknown, malformed, or ambiguous states, including conflicting same-commit updates.

One global current schema would misinterpret historical versions and serialization evidence;
using only preceding P&M would miss same-commit changes. Normalized writer constructors can hide
malformed observations and cannot establish these facts independently. This boundary requires
separately qualified environments and historical evidence, but keeps rule adapters from repeatedly
choosing their own interpretation of the same observations. Content-only inspection still needs
the environment facts required by its rules, independently of metadata-check selection.
