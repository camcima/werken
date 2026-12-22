/**
 * The text of anything a handler, driver or SDK can throw.
 *
 * Reads `message` off plain objects too: Nest replaces an ordinary handler error with
 * `{ status, message }` before the transport sees it, and `String()` on that is "[object Object]".
 */
export function errorMessage(error: unknown): string {
  if (error instanceof Error) return error.message;
  const message = (error as { message?: unknown } | null | undefined)?.message;
  return typeof message === 'string' ? message : String(error);
}

/**
 * The stack without the message that heads it. The message can quote producer-controlled text, and a
 * raw newline in it would let a producer forge log lines; the frames are this process's own.
 */
export function stackFrames(error: unknown): string | undefined {
  if (!(error instanceof Error) || error.stack === undefined) return undefined;
  const at = error.stack.indexOf(error.message);
  return at === -1 ? undefined : error.stack.slice(at + error.message.length).trimStart();
}
