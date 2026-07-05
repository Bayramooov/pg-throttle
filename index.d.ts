export interface Db {
  query(text: string, params?: unknown[]): Promise<{ rows: any[]; rowCount: number }>;
}

export interface RateWindow {
  max: number;
  windowMs: number;
}
export type Rate = RateWindow | RateWindow[];

export interface Job<D = any> {
  id: number;
  topic: string;
  scope: string | null;
  data: D;
  priority: number;
  retryCount: number;
  startAfter: Date | null;
  createdAt: Date;
}

export interface WorkerOptions<D = any, R = any> {
  topic?: string;
  handler: (job: Job<D>) => R | Promise<R>;
  topicRate?: Rate;
  scopeRate?: Rate;
  batchSize?: number;
  concurrency?: number;
  retryLimit?: number;
  retryDelayMs?: number;
  handlerTimeoutMs?: number;
  onError?: (err: Error) => void;
}

export interface JobInput<D = any> {
  topic?: string;
  scope?: string | null;
  data?: D;
  priority?: number;
  startAfter?: Date | null;
  batchId?: string;
}

export interface WorkerEvents<D = any, R = any> {
  started: () => void;
  active: (job: Job<D>) => void;
  completed: (job: Job<D>, result: R) => void;
  retrying: (job: Job<D>, err: Error, delayMs: number) => void;
  failed: (job: Job<D>, err: Error) => void;
  stopped: () => void;
}

export interface Worker<D = any, R = any> {
  start(): void;
  stop(): Promise<void>;
  wake(): void;
  addJob(job: Omit<JobInput<D>, 'batchId'>): Promise<number>;
  addBatch(jobs: JobInput<D>[]): Promise<{ batchId: string; ids: number[] }>;
  run(job: Omit<JobInput<D>, 'batchId'>, opts?: { timeoutMs?: number }): Promise<R>;
  getResult(id: number, opts?: { timeoutMs?: number }): Promise<R>;
  on<E extends keyof WorkerEvents<D, R>>(event: E, listener: WorkerEvents<D, R>[E]): void;
  off<E extends keyof WorkerEvents<D, R>>(event: E, listener: WorkerEvents<D, R>[E]): void;
  once<E extends keyof WorkerEvents<D, R>>(event: E, listener: WorkerEvents<D, R>[E]): void;
}

export function createWorker<D = any, R = any>(db: Db, opts: WorkerOptions<D, R>): Worker<D, R>;
export function migrate(db: Db): Promise<unknown>;
