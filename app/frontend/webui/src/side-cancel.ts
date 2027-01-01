import type { Api } from "./transport/wire.ts";

export function sideCancellation(request: {
  id: string;
  active?: Api["SideAdmission"];
}): Api["SideCancel"] {
  return request.active?.turn_id
    ? { side_id: request.active.side_id, turn_id: request.active.turn_id }
    : { turn_id: request.id };
}
