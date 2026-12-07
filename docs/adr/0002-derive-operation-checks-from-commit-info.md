# Derive operation checks from commitInfo

Operation interpretation comes from the selected commit's `commitInfo`, including its
`operationParameters`; callers do not supply an independent operation label. Known operation
families constrain the log action pattern, while unknown names or modes produce explicit
incomplete operation coverage. Optional provenance remains optional unless a feature or writer
expectation requires it.

These checks establish consistency between a commit's claims and its actions. They cannot prove
that the claimed operation occurred or that a rewrite preserved rows; those need independent
file or row evidence. Stronger writer expectations, such as mandatory statistics or positive
timestamps, remain separate from general table validity.
