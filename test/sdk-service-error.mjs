export function sdkServiceError(name, statusCode) {
  const error = new Error(name);
  error.name = name;
  error.$metadata = { httpStatusCode: statusCode };
  return error;
}
