# Arrow exchange check

Run `npm run build` and `npm run test:interop:arrow` from the Delta package
root. The check streams native Iceberg batches into Delta, then verifies
64-bit integers, nulls, added columns, and renamed fields.

To check an upcoming release, set `ICEBERG_PACKAGE` to the absolute path of
the tarball from `npm pack` in the Iceberg checkout.
