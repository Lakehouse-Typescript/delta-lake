export type ProgressOperation = 'read' | 'write' | 'optimize' | 'vacuum';

export interface ProgressUpdate {
  readonly operation: ProgressOperation;
  readonly phase?: 'planning' | 'reading' | 'writing' | 'removing';
  readonly filesProcessed: number;
  readonly filesTotal?: number;
  readonly rowsProcessed?: number;
}

export type ProgressCallback = (update: ProgressUpdate) => void;

export function throwIfAborted(signal?: AbortSignal): void {
  signal?.throwIfAborted();
}
