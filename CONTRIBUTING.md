# Contributing

Thanks for helping improve `delta-lake-ts`! Contributions of every size are
welcome, including ideas, bug reports, code, tests, examples, and
documentation. You can send a pull request whenever you have something to
share.

## AI-assisted contributions

AI tools are welcome throughout the contribution process. Use them as much as
you like for exploring, planning, writing, reviewing, and improving your work.
Fully AI-generated contributions are welcome, and you do not need to disclose
AI use. Please check the result for correctness and fit with the project.

## Development

Use Node.js and npm. From the repository root, install the dependencies and
run the standard build, lint, and test commands:

```sh
npm ci
npm run build
npm run lint
npm test
```

The project also supports `npm run test:bun`, `npm run test:deno`, and
`npm run test:race`. See the [parity suite guide](parity/README.md) for setup
instructions for the Spark and delta-rs comparison suites.
