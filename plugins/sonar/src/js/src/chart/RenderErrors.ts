/** Keep editable style/theme failures local while treating resource failures as terminal. */
export class RenderErrors {
  private message?: string;

  constructor(
    private readonly terminal: (error: Error) => void,
    private readonly visual: (error: Error | undefined) => void
  ) {}

  /** Report invalid live values without retiring the subscriptions needed to correct them. */
  report(reason: unknown): void {
    const error = reason instanceof Error ? reason : new Error(String(reason));
    if (!/^(INVALID_STYLE|INVALID_THEME):/.test(error.message)) {
      this.terminal(error);
      return;
    }
    if (this.message === error.message) return;
    this.message = error.message;
    this.visual(error);
  }

  /** Clear the visible error only after a complete successful draw. */
  clear(): void {
    if (this.message === undefined) return;
    this.message = undefined;
    this.visual(undefined);
  }
}
