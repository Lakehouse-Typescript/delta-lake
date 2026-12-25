# Arrow development package

The lockfile uses the [Arrow build at e237f84](https://github.com/Lakehouse-Typescript/arrow-typescript/tree/e237f846a4b6a14c6c348c2efbe4cef40ad3c06d)
for reproducible installs ahead of the npm release. The tarball comes from
`npm pack` and includes the Apache-2.0 license. The published package uses
the lower bound in `package.json`.

After publication, refresh the lockfile with the registry release, run
`npm ci` and the tests, then remove the development fixture.
