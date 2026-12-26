// A durable delivery: settled once, or lent again.

import { flow } from "../../../docs/assets/layout.ts";

export default flow("A delivery is lent until it is acknowledged; every other way out lends it again as the next attempt.", {
  nodes: {
    lent: [0, 1.5, "Lent", "attempt n"],
    settled: [1, 0, "Settled", "done"],
    returned: [1, 1, "Returned"],
    waiting: [1, 2, "Waiting"],
    abandoned: [1, 3, "Abandoned", ["never settled, or the", "process died"]],
    again: [2, 2, "Lent", "attempt n+1"],
  },
  edges: [
    ["", "lent", "Consume"],
    ["lent", "settled", "Ack"],
    ["lent", "returned", "Nak"],
    ["lent", "waiting", "NakAfter(delay)"],
    ["lent", "abandoned", "", { bend: "source" }],
    ["returned", "again", "redelivered", { bend: "target" }],
    ["waiting", "again", "after the delay"],
    ["abandoned", "again", "broker's own timeout", { bend: "target" }],
  ],
});
