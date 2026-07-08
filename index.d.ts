export interface Db {
  query(text: string, params?: unknown[]): Promise<{ rows: any[]; rowCount: number | null }>;
}

export interface RateWindow {
  max: number;
  windowMs: number;
}
export type Rate = RateWindow | RateWindow[];

export interface Job<Data = any> {
  id: string;
  topic: string;
  scope: string | null;
  data: Data;
  priority: number;
  status: 'P' | 'R' | 'C' | 'F';
  retryCount: number;
  startAfter: Date | null;
  result: any;
  batchId: string | null;
  createdAt: Date;
  startedAt: Date | null;
  completedAt: Date | null;
}

export interface WorkerOptions<Data = any, Result = any> {
  topic?: string;
  handler: (job: Job<Data>) => Result | Promise<Result>;
  topicRate?: Rate;
  scopeRate?: Rate;
  batchSize?: number;
  concurrency?: number;
  retryLimit?: number;
  retryDelayMs?: number;
  handlerTimeoutMs?: number;
  onError?: (err: Error) => void;
}

export interface JobInput<Data = any> {
  topic?: string;
  scope?: string | null;
  data?: Data;
  priority?: number;
  startAfter?: Date | null;
  batchId?: string;
}

export interface WorkerEvents<Data = any, Result = any> {
  started: () => void;
  active: (job: Job<Data>) => void;
  completed: (job: Job<Data>, result: Result) => void;
  retrying: (job: Job<Data>, err: Error, delayMs: number) => void;
  failed: (job: Job<Data>, err: Error) => void;
  stopped: () => void;
}

export interface Worker<Data = any, Result = any> {
  start(): void;
  stop(): Promise<void>;
  wake(): void;
  addJob(job: JobInput<Data>): Promise<string>;
  addBatch(jobs: JobInput<Data>[]): Promise<{ batchId: string; ids: string[] }>;
  run(job: Omit<JobInput<Data>, 'topic'>, opts?: { timeoutMs?: number }): Promise<Result>;
  getResult(id: string, opts?: { timeoutMs?: number }): Promise<Result>;
  on<E extends keyof WorkerEvents<Data, Result>>(event: E, listener: WorkerEvents<Data, Result>[E]): void;
  off<E extends keyof WorkerEvents<Data, Result>>(event: E, listener: WorkerEvents<Data, Result>[E]): void;
  once<E extends keyof WorkerEvents<Data, Result>>(event: E, listener: WorkerEvents<Data, Result>[E]): void;
}

export function createWorker<Data = any, Result = any>(db: Db, opts: WorkerOptions<Data, Result>): Worker<Data, Result>;
export function setup(db: Db): Promise<unknown>;
