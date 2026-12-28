// Package sim is the simulated CAN bus of the tests of Link (api.md section 7.4): a bus of
// nodes, each a [can.Port], with the arbitration of the identifiers, the bits of every
// frame counted, the ACK slot, error counts and the four states, bus-off and its recovery,
// receive queues that overrun, and faults: loss, corruption that the frame CRC does not see,
// and an old frame delivered late. It is a model written from the text of spec.md 4.8 and
// from memory of CAN, not a measurement of any controller.
//
// Two modes. In manual mode the test calls [Bus.Run] with the time in milliseconds of a
// [Clock] that it advances, and the run is exact: a frame takes the time of its bits and
// the time never depends on a goroutine ([Bus.RunFor] steps a bus and its drivers
// together). In immediate mode ([WithImmediate]) a frame is delivered when it is
// written, with no time at all, and the tests with Link above the bus run on the real
// clock. Arbitration still picks the lowest identifier among the frames that wait.
package sim
