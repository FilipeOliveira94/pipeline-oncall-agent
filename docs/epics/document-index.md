# Document index

Epic issue: [POA-2](https://github.com/FilipeOliveira94/pipeline-oncall-agent/issues/2) · Slug: `document-index`
Its issues are the epic issue's sub-issues on GitHub; this doc does not list them.

## Definition

The index of platform documents that the agent can search, with checks that block a bad index.

## Decisions

All of 2026-12-26, approved by Filipe with the plan of the repository setup PR.

- **Not in v0.1.** The work starts in v0.2, and the release reports whether the index beat v0.1.
- **pgvector in a container of this repo.** An index on the platform's PostgreSQL would break rule 1, read-only.
- **`BAAI/bge-small-en-v1.5`, local, pinned by revision.** Vectors of two model versions cannot be compared, so an unpinned update would silently spoil the index.
- **Documents enter by name.** Each one is read for planted defects before it is added.

## Reports

None yet.

## User feedback

None yet.

## Contributing factors

- The platform's documents keep growing, and some of them describe the planted defects (list in [docs/CONTEXT.md](../CONTEXT.md#rules)).

## Limitations

None yet.

## Risks

- A document that describes a planted defect enters the index: `eval-leak`.
