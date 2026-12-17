// The errors of the package: each call that fails rejects with a `ZemdbError`, with its code and
// its details.

/**
 * The codes of the errors, in the order of the codec of the client: one for each error of the
 * client, and two of the package, `OutOfRange` (a value that the page cannot take as it is) and
 * `Terminated` (the Worker of the page no longer runs).
 */
export const ERROR_CODES = Object.freeze([
  'Config',
  'Storage',
  'RoomClosed',
  'Network',
  'FailedClosed',
  'ConstraintViolation',
  'RowMissing',
  'OutcomeUnknown',
  'Validation',
  'InvalidOperation',
  'Crypto',
  'Decryption',
  'PrecheckFailed',
  'Offline',
  'InUse',
  'OutOfRange',
  'Terminated',
] as const);

/** The code of a `ZemdbError`. */
export type ErrorCode = (typeof ERROR_CODES)[number];

/**
 * What an error says besides its code:
 * - `roomId`, in `RoomClosed`, `FailedClosed` and `Offline`;
 * - `violation`, and `constraint` for one that has a name, in `ConstraintViolation` and
 *   `PrecheckFailed` (whose `violation` may be `rowMissing`);
 * - `table` and `column`, in `OutOfRange`.
 *
 * `InUse` has none.
 */
export interface ErrorDetails {
  roomId?: string;
  violation?: 'unique' | 'foreignKey' | 'restrict' | 'duplicate' | 'notOwner' | 'rowMissing';
  constraint?: string;
  table?: string;
  column?: string;
}

/** The error of a call of the package. */
export class ZemdbError extends Error {
  readonly code: ErrorCode;
  readonly details: ErrorDetails;

  constructor(code: ErrorCode, message: string, details: ErrorDetails = {}) {
    super(message);
    this.name = 'ZemdbError';
    this.code = code;
    this.details = details;
  }
}

/** An error as the Worker posts it. */
export interface PostedError {
  code: ErrorCode;
  message: string;
  details: ErrorDetails;
}

export const posted = ({ code, message, details }: PostedError): ZemdbError =>
  new ZemdbError(code, message, details);

export const config = (why: string): ZemdbError =>
  new ZemdbError('Config', `Invalid configuration: ${why}`);

export const terminated = (): ZemdbError =>
  new ZemdbError('Terminated', 'The Worker of the page no longer runs');

export const outcomeUnknown = (): ZemdbError =>
  new ZemdbError('OutcomeUnknown', 'The outcome of the write or the discard is unknown');

/** The `InUse` of a call that does not fit among those that wait for a restoration of the client. */
export const restoring = (waiting: number): ZemdbError =>
  new ZemdbError(
    'InUse',
    `The directory of the client is in use, or no tab serves it: ${waiting} calls wait for the restoration of the client`,
  );

/** Reports the error of a callback of the application, as an error that nobody caught. */
export function report(error: unknown): void {
  const reportError = (globalThis as { reportError?: (error: unknown) => void }).reportError;
  if (reportError !== undefined) {
    reportError(error);
  } else {
    queueMicrotask(() => {
      throw error;
    });
  }
}
