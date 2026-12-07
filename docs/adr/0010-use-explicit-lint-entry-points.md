# Register each lint through a named entry point

Each lint has an explicit named entry point registered with its required input and prerequisites.
Prefer a free function; introduce a trait or stateful type only when its interface or retained state
requires one. This keeps a rule's applicability and assertion readable together, while preparation
and pure predicates can be shared across rules.

Routing semantic behavior through diagnostic identifiers makes a rule depend on hidden branches in
unrelated modules. Identifiers therefore label findings and select already-prepared observations;
they never choose an assertion, algorithm or prerequisite. Framework dispatch by evidence phase
remains explicit. Rule-mode enums or boolean switches would preserve the same hidden coupling.

The [lint conventions](../lint-conventions.md) define the authoring contract. A lint can call shared
helpers and emit several findings; this decision does not require one file, trait or type per rule.
