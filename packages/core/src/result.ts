export type Result<T, E extends DomainError = DomainError> =
  | { readonly ok: true; readonly value: T }
  | { readonly ok: false; readonly error: E };

export const ok = <T>(value: T): Result<T, never> => ({ ok: true, value });
export const err = <E extends DomainError>(error: E): Result<never, E> => ({ ok: false, error });

export type DomainErrorCode =
  | 'VALIDATION_ERROR'
  | 'NOT_FOUND'
  | 'CONFLICT'
  | 'SHARD_CLOSED'
  | 'THROUGHPUT_EXCEEDED'
  | 'DELIVERY_FAILED'
  | 'OFFLINE_NETWORK_BLOCKED';

export class DomainError extends Error {
  constructor(
    readonly code: DomainErrorCode,
    message: string,
    readonly metadata?: Readonly<Record<string, unknown>>
  ) {
    super(message);
    this.name = 'DomainError';
  }
}
