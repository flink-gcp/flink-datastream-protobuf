<!--
Copyright 2026 The flink-gcp authors

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
-->

# Contributing

For a substantial change, agree on its problem and approach before implementation.
An issue can hold that discussion; do not open an issue solely to mirror an already agreed task without the maintainer's routing decision.
Use [Development](docs/development.md) to prepare the toolchain.

## Pull requests

1. Create a dedicated worktree from `origin/main` under `/tmp/worktrees/flink-datastream-protobuf/`.
2. Implement the agreed change and update the relevant documentation.
3. Run `just format`, the affected tests, and `just lint` when documentation or workflows change.
4. Commit, fetch, and rebase onto `origin/main` before squashing or pushing. Inspect the explicit deletion list against that base.
5. Use `gh pr create --draft` and fill in the repository template's WHAT and WHY sections, including validation and material limits.
6. Run both self-review rounds and an independent review before calling the PR ready. Record reviewed base and head SHAs, findings, and justified deferrals as inline comments on the relevant changed lines. Do not post a standalone review summary.
7. Resolve verified findings and wait for the current PR's aggregate `CI passed` check before marking it Ready. The maintainer merges.

Keep review rounds distinct: the first checks implementation against the stated behavior; the second verifies the claims in the documentation, tests, and description.
The independent reviewer must not have authored the change or its repairs and reviews the diff without the PR description or private agent memories.
The detailed procedures are in the repository's [agent skills](.agents/skills/).
If independent review cannot run, record the reason under the shared skill's original unavailable-reviewer exception; the PR may become Ready once its other requirements are complete.
A running or uncollected review is incomplete and does not qualify for that exception.

Write commit messages, PR text, documentation, code comments, and Javadoc in English.
Preserve third-party license headers and update NOTICE when adapting third-party material.
After the maintainer confirms a merge and requests cleanup, remove only that PR's verified worktree and branch.

## AI-assisted contributions

Using an AI model is optional, and a commit written without one needs no marker.
A commit that a model wrote or helped write names that model and its version in a trailer, and any of three common forms is accepted:

```text
Co-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>
Generated-by: Claude Opus 5.5
Assisted-by: GPT-5.4
```

`Co-Authored-By` lists the model as a co-author on GitHub; a contributor who does not want that writes `Generated-by` or `Assisted-by` instead.
A bare `AI` or a tool name alone does not say which model produced the change, so it does not count as disclosure.
Squashing a branch rewrites its commit message, so copy these trailers into the squashed commit's message.

Maintainers may close without review a pull request that, in their judgement, appears to be AI-generated and carries no such trailer.
No check enforces the trailer; review is where an undisclosed contribution shows.
Disclosure does not oblige a maintainer's review either: a pull request whose author cannot explain the change or answer review comments in their own words may be closed too.

## Design records

An ADR records a settled design choice whose rationale would otherwise be lost.
Routine changes following an existing design do not need a new ADR.
Update an existing ADR for a refinement; add a superseding ADR for a reversal.
Keep current user instructions in the README or development documentation, and link them to the relevant decision.
