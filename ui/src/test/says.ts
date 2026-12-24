// The stand-ins for the servers speak another protocol than gRPC-web, which drops the `grpc-status` that every answer of
// a server carries. An error thrown with `SAYS` arrives with one, as a server's own words do.
import { ConnectError, type Interceptor } from "@connectrpc/connect";

export const SAYS = { "x-says": "1" };

export const says: Interceptor = (next) => async (request) => {
  try {
    return await next(request);
  } catch (error) {
    const { metadata, code } = ConnectError.from(error);
    if (metadata.has("x-says")) metadata.set("grpc-status", String(code));
    throw error;
  }
};
