# Upgrade to 0.2.0

Version 0.2.0 uses option objects for row changes and history. These forms keep
filters, values, and limits together in one call.

```ts
await table.update({
  where: { op: 'eq', column: 'id', value: 2 },
  values: { label: 'east' },
});

await table.delete({
  where: { op: 'eq', column: 'id', value: 2 },
});

const commits = await table.history({ limit: 20 });
```

Replace `metadataCleanupPreview()` with `metadataCleanupDryRun()` to preview
expired transaction-log files, then call `metadataCleanup()` to remove eligible
files:

```ts
const candidates = await table.metadataCleanupDryRun();
await table.metadataCleanup();
```
