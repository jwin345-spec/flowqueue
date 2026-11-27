# Contributing

Thanks for your interest in flowqueue. Bug reports, design discussion and pull requests are all
welcome.

## Development setup

Requires Node.js 20 or later and npm.

```sh
npm install
npm test          # Vitest, including the PostgreSQL suite on embedded PGlite
npm run lint      # ESLint (type-aware) + Prettier check
npm run typecheck
npm run build     # tsup: ESM + CJS + type declarations
npm run example   # email demo in examples/
```

No database server or Docker is needed: PostgreSQL tests run against
[PGlite](https://pglite.dev), an in-process WASM build of Postgres.

## Guidelines

- **Open an issue first** for anything beyond a small fix, so the design can be agreed before
  code is written.
- **Keep the public API small.** New options need a concrete use case; prefer composition (events,
  hooks, custom adapters) over flags.
- **Storage changes go through the conformance suite.** Behaviour shared by adapters belongs in
  `test/conformance/storage-conformance.ts`, so every adapter is held to the same contract. A
  new adapter is done when it passes that suite unchanged.
- **Schema changes ship as a new numbered migration** in `migrations/`, mirrored in
  `src/storage/postgres/schema.ts`. Never edit a released migration.
- **Tests use fake timers** for anything time-based in core logic; real time only where the
  storage clock is involved.
- Run `npm run format` before committing. CI runs lint, typecheck, test and build on Node 20
  and 22.
- Update `CHANGELOG.md` under the unreleased section for user-visible changes.

## Reporting security issues

Please do not open public issues for security problems. Contact the maintainer privately via the
email on their GitHub profile.
