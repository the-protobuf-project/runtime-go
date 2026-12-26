// The life of a stream.

import { flow } from "../../../docs/assets/layout.ts";

export default flow("A stream is declared by Create, bound any number of times, and gone after Delete.", {
  nodes: {
    declared: [0, 0, "Declared", "Update stays here"],
    bound: [1, 0, "Bound", "any number of managers"],
    deleted: [2, 0, "Deleted", ["Get, Bind, Update and", "Delete return ErrNotFound"]],
  },
  edges: [
    ["", "declared", "Create"],
    ["declared", "bound", "Bind"],
    ["bound", "deleted", "Delete"],
    ["declared", "deleted", "Delete", { via: "top" }],
  ],
});
