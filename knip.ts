import type { KnipConfig } from 'knip';

/**
 * Dead-code detection: unused files, exports and dependencies.
 *
 * Run by `pnpm run lint:dead-code` and by CI. It earns its place here because this
 * repo just narrowed its public API — once the barrel stops re-exporting the whole engine, an
 * internal symbol that loses its last caller becomes genuinely unreachable rather than
 * "maybe someone imports it", and nothing else in the toolchain notices. `tsc` does not report an
 * unused export, and oxlint only sees one file at a time.
 */
const config: KnipConfig = {
  workspaces: {
    '.': {
      entry: [
        'tests/support/requires.ts',
        'tests/support/pubsub-fixtures.ts',
        'tests/support/fake-transport.ts',
      ],
      project: ['*.ts', 'tests/**/*.ts'],
      /**
       * Dev copy of an optional peer of @werken/nestjs-google-pubsub. The package loads it lazily
       * through `optionalRequire`, so Knip sees no import anywhere; it is installed here only so
       * the push-auth tests can exercise the real verifier.
       */
      ignoreDependencies: ['google-auth-library'],
    },

    'packages/cloudevents': {
      // The public entry point, named explicitly: Knip would otherwise map `exports` back from
      // dist/ to src/ through the package tsconfig.json's outDir/rootDir, which now live in
      // tsconfig.build.json (tsconfig.json must include the tests for type-aware linting).
      entry: ['src/index.ts'],
      project: ['src/**/*.ts', 'tests/**/*.ts'],
    },

    'packages/nestjs-google-pubsub': {
      entry: [
        // The public entry points (`.` and `./testing`); see packages/cloudevents above.
        'src/index.ts',
        'src/testing/index.ts',
        // Spawned as child processes by the integration suite rather than imported, so nothing in
        // the module graph points at them and Knip would otherwise call them unused files.
        'tests/integration/dist-smoke-worker.mjs',
        'tests/integration/dist-smoke-worker.cjs',
        'tests/integration/sigterm-worker.mjs',
      ],
      project: ['src/**/*.ts', 'tests/**/*.ts'],
      /**
       * `src/internal.ts` is deliberately absent from the package's `exports` map, so Node cannot
       * resolve it from an installed copy — only this repo's tests reach it, through a vitest
       * alias. Teaching Knip the same alias is what makes the report truthful: without it the file
       * looks unused and every symbol behind it looks dead, which would bury any real finding in
       * noise.
       *
       * Deliberately NOT listed as an entry point. An entry's exports are exempt from the
       * unused-export report, and the whole reason this file exists is to keep the internals
       * reviewable — a re-export here that no test uses is exactly the dead code worth hearing
       * about.
       */
      paths: {
        '@werken/nestjs-google-pubsub/internal': ['src/internal.ts'],
        '@werken/test-support/transport': ['../../tests/support/fake-transport.ts'],
        // Shared skip and fixture helpers, aliased the same way in vitest.shared.ts. Without this
        // Knip sees an import it cannot resolve to any installed package and reports it as an
        // unlisted dependency.
        '@werken/test-support': ['../../tests/support/requires.ts'],
        '@werken/test-support/pubsub': ['../../tests/support/pubsub-fixtures.ts'],
      },
      /**
       * Optional on purpose. It is loaded lazily through `optionalRequire`, and every telemetry
       * call degrades to a no-op when it is absent — a consumer who does not want tracing should
       * not have to install it. Knip reports a referenced optional peer as an issue by default,
       * which here describes the design rather than a defect.
       */
      ignoreDependencies: ['@opentelemetry/api'],
    },

    'examples/minimal-consumer': {
      entry: ['src/main.worker.ts'],
      project: ['src/**/*.ts', 'tests/**/*.ts'],
      // Shared skip and fixture helpers, aliased the same way in vitest.shared.ts. Without this
      // Knip sees an import it cannot resolve to any installed package and reports it as an
      // unlisted dependency.
      paths: {
        '@werken/test-support': ['../../tests/support/requires.ts'],
        '@werken/test-support/pubsub': ['../../tests/support/pubsub-fixtures.ts'],
      },
    },

    'examples/advanced-consumer': {
      // Spawned by the integration test rather than imported.
      entry: ['src/main.worker.ts', 'scripts/provision.mjs'],
      // scripts/**/*.mjs is here, not just in entry, because provision.mjs is also referenced by
      // package.json's `provision` script and by the integration test — not imported from
      // anywhere in the module graph — so Knip needs it in-project to resolve it at all.
      project: ['src/**/*.ts', 'tests/**/*.ts', 'scripts/**/*.mjs'],
      // Shared skip and fixture helpers, aliased the same way in vitest.shared.ts. Without this
      // Knip sees an import it cannot resolve to any installed package and reports it as an
      // unlisted dependency.
      paths: {
        '@werken/test-support': ['../../tests/support/requires.ts'],
        '@werken/test-support/pubsub': ['../../tests/support/pubsub-fixtures.ts'],
      },
    },

    'examples/publisher': {
      entry: ['src/main.ts'],
      project: ['src/**/*.ts', 'tests/**/*.ts'],
    },
  },

  /**
   * Declared at the root so every workspace resolves one copy under pnpm, but imported from inside
   * `packages/` and `examples/` — which reads to Knip as an unused root dependency. They are the
   * peer dependencies the suites exercise; removing any one breaks the build immediately.
   */
  ignoreDependencies: [
    // Run by scripts/verify-pack.mjs, which resolves them as commands on PATH (not imported), so
    // Knip cannot see the use.
    '@arethetypeswrong/cli',
    'publint',
    '@google-cloud/pubsub',
    '@nestjs/common',
    '@nestjs/core',
    '@nestjs/microservices',
    '@nestjs/testing',
    'rxjs',
  ],

  // Optional by design: the pre-commit hook runs it only `if command -v gitleaks`.
  ignoreBinaries: ['gitleaks'],
};

export default config;
