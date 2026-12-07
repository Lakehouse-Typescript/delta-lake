export function hasValidNullCount<Statistics extends { readonly null_count?: bigint | undefined }>(
  statistics: Statistics | undefined,
  rowCount: bigint,
): statistics is Statistics & { readonly null_count: bigint } {
  if (!statistics) {return false;}
  const count = statistics.null_count;
  return count !== undefined && count >= 0n && count <= rowCount;
}
