export function compileGeneratedFunction(parameters: readonly string[], body: string): Function | undefined {
  try {
    return new Function(...parameters, body);
  } catch (error) {
    if (error instanceof EvalError) {return;}
    throw error;
  }
}
