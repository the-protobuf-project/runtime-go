// The life of a subscription.

import { flow } from "../../../docs/assets/layout.ts";

export default flow("A subscription is live when Subscribe returns, is restored after a lost connection, and closes with its context.", {
  nodes: {
    active: [0, 0, "Active", "messages are delivered"],
    reconnecting: [1, 0, "Reconnecting"],
    closed: [0, 1, "Closed", "server-side state removed"],
  },
  edges: [
    ["", "active", "Subscribe returns"],
    ["active", "reconnecting", "connection lost"],
    ["reconnecting", "active", "dialed again, subscription restored", { via: "top" }],
    ["active", "closed", "ctx canceled"],
  ],
  rowGap: 44,
});
