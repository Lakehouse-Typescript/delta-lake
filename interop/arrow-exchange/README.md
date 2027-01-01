# Arrow exchange check

Run `npm run build` and `npm run test:interop:arrow` from the Delta package
root. The check streams native Iceberg batches into Delta, then verifies
64-bit integers, nulls, added columns, and renamed fields. The Iceberg v3
case also checks exact decimal(38,9) values and timestamps on both sides
of the Unix epoch.

Delta stores timestamps in microseconds. Arrow seconds and milliseconds scale
to microseconds, and nanoseconds convert exactly when divisible by 1,000.
Zoned timestamps map to Delta `timestamp` and preserve the instant. Local
timestamps map to `timestamp_ntz` and preserve wall-clock time. A batch with
finer precision leaves the destination at its previous version.

To check an upcoming release, set `ICEBERG_PACKAGE` to the absolute path of
the tarball from `npm pack` in the Iceberg checkout.
