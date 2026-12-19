# Omnigent PR workflows

Three questions come up on a pull request.

| Question | Where to look on GitHub | Start in the code |
| --- | --- | --- |
| What should I fix? | AI review summary and finding threads | [Reviewer](reviewer/README.md) |
| Did I address the feedback? | App approval or **Not Approved** comment | [Verdict](verdict.py) |
| How many people should I ask for review? | `human-reviewers` label and **Show evaluation** | [Classifier](classifier/assess.py) |

## From opening a PR to a verdict

```text
   Ready PR or /review                     /verdict
           |                                  |
           v                                  v
   +----------------+                 +----------------+
   | AI PR Review   |                 | AI PR Verdict  |
   | choose scope   |                 | verify head,   |
   | run reviewers  |                 | base, review   |
   | check findings |                 | and feedback   |
   +----------------+                 +----------------+
           |                                  ^
           v                                  |
   review report and threads -----------------+
```

[AI PR Review](../workflows/ai-review.yml) runs on eligible open, reopen and ready events.
On a push, the author requests a fresh review with `/review`. Use `/review full` to force
a full pass. [AI PR Verdict](../workflows/ai-verdict.yml) starts separately. It reads the
published review and the PR discussion. Both workflows also support authorized manual runs.

```text
                      verify
                  /      |      \
                 /       |       \
     feedback clear   withheld    verification crashed
              |          |                   |
           approve     report         failure notice
              |          |                   |
      App approval   Not Approved           stop
              |          |
              +----+-----+
                   v
               classify  (read only)
                   |
             assessment.json
                   |
                   v
        publish_classification
                   |
         one label and one report
```

Only `approve` has the App key. It rechecks the PR and avoids a duplicate approval on the
same commit. Either completed verdict can start classification. A cancelled run or a failed
approval produces no new assessment. Classification never changes the verdict, assigns a
reviewer or controls merging.

## Where to change behavior

### Review

The [reviewer directory](reviewer/) holds the agent configuration, roles and instructions.
The workflow calls Python helpers in this directory to prepare model inputs and publish results.

```text
review_scope.py + review_incremental.py  select the range
                   |
prepare_reviewer.py + review_guidance.py  assemble trusted instructions
                   |
reviewer/ + child_task.py                 route inputs to the selected reviewers
                   |
reviewer_result.py                        validate each reviewer's response
                   |
inline_review.py + review_publish.py      validate and render the final report
                   |
finding_publication.py                    post findings and confirm links
```

PR files and comments are evidence. The [source tools](source_tools/) let reviewers inspect
the PR snapshot without running its code. See [review flow](reviewer/README.md#review-flow)
for the orchestrator, specialists and checker.

### Verdict

[`verdict.py`](verdict.py) reads review history, threads and replies. Its tool-free model
checks requested fixes against the patch and source excerpts. Before approval, Python compares
the discussion fingerprint with the one from verification. The workflow's marked classifier
report stays out of that comparison. A human quoting it stays in.
See [approval requirements](reviewer/README.md#ai-pr-verdict-verdict).

### Classification

The [classifier package](classifier/) has two entry points. The Actions jobs run
`python3 -m classifier.assess` and `python3 -m classifier.publish` from this directory,
each with its own permissions. The jobs share only the assessment artifact and workflow inputs.

```text
classifier.assess                         classifier.publish
       |                                         |
       +-- evidence.py   scoped diff and size ---+ recheck live inputs
       +-- rubric.py     model judgments         |
       +-- golden.py     test summaries          |
       +-- GitHub        author write access     |
       +-- policy.py     reviewer rules   -------+ recompute all minimums
       |                                         |
       +-- record.py --> assessment.json --------+ validate attempt and order
                                                 |
                                          update the PR
```

The classifier always considers the full scoped change, even after an incremental review.
It counts additions and deletions before summarizing test patches.
New human feedback triggers a full assessment on the next verdict. An unchanged repeat can
reuse the entire model answer. Each assessment checks the PR author's write access to the
target repository independently of who requested the verdict.
See the [example report](reviewer/README.md#example-report),
[policy](reviewer/README.md#classification-policy) and
[replay instructions](reviewer/README.md#tune-and-replay).

### What happens when pushes overlap a verdict?

The count describes the last published assessment. Suppose an author with write access
starts at commit A and simplifies the change by commit D.

```text
Author                                  Published report
  |
  +-- /verdict on A completes --------> A: 1 reviewer
  |
  +-- push B, /review, /verdict
  |       |
  +-- push C, then D
  |       |
  |       +-- B finishes late --------> still A (B is stale)
  |
  +-- /review, /verdict on D ---------> D: 0 reviewers, down from 1
```

The publisher checks the live head and base, stack scope and human discussion before it writes.
The per-PR publication queue serializes writers. The run number and attempt recorded in the
comment prevent a late retry from replacing a newer report, even after a force-push back to A.
If two verdicts assess identical inputs before either publishes, the first matching report
and label stand. The hidden `run` marker advances, while `source` and the visible link still
point to the assessment that supplied the count. This prevents a slower, intervening run
from replacing that decision. To repair an incomplete update the publisher needs a validated
artifact. It never recreates labels from the comment alone.

## Test a change

Read [AGENTS.md](AGENTS.md) for authoring conventions and [TESTING.md](TESTING.md) for local
checks and live review previews. A review preview exercises the reviewer. The verdict workflow
requires the default branch for verification and approval.

On a designated test PR, check the assessment and publication job summaries after an approval
and a posted withheld verdict. Check the assessed commit, workflow link, count and label.
Retry only publication and confirm it downloads the original attempt without a model call.
After merge, verify the automatic handoff on the default branch. Repeat without changes and
look for full reuse and zero model calls. Correct a claim in a human comment and verify a
fresh assessment on the next verdict. Preview artifacts cannot supply trusted history.
