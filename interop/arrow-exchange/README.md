# Arrow exchange check

Run `npm run test:interop:arrow` from the Delta package root to install the
fixture dependencies and verify a streamed Iceberg Arrow scan into a Delta
table. The example checks an exact 64-bit integer and a nullable string.
