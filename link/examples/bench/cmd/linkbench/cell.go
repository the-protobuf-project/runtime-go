package main

import (
	"context"
	"fmt"
	"time"

	benchv1 "example.test/gen/tpp/bench/v1"
	"github.com/the-protobuf-project/runtime-go/link/examples/bench/cells"
	"github.com/the-protobuf-project/runtime-go/link/examples/bench/drivers"
	"github.com/the-protobuf-project/runtime-go/link/examples/bench/report"
	"github.com/the-protobuf-project/runtime-go/link/examples/bench/runner"
	"google.golang.org/protobuf/proto"
)

// sizes returns the encoded sizes that the entry records: the request and the reply of an echo, the item of a stream
// (per item, as benchmarks.md section 3 counts), and the reply of a client stream.
func sizes(c cells.Case) (request, reply int) {
	data := make([]byte, c.N)
	size := func(m proto.Message) int { return proto.Size(m) }
	switch c.Kind {
	case cells.Echo:
		return size(&benchv1.EchoDataRequest{Data: data}), size(&benchv1.EchoDataResponse{Data: data})
	case cells.Feed:
		n := size(&benchv1.FeedItemsResponse{Seq: 1000, Data: data})
		return n, n
	}
	return size(&benchv1.SinkItemsRequest{Seq: 1000, Data: data}), size(&benchv1.SinkItemsResponse{Count: cells.Items, Bytes: int64(cells.Items * c.N)})
}

// template returns the identity fields of the entry of one cell.
func template(o *options, c cells.Case, layer, role string) report.Entry {
	req, rep := sizes(c)
	return report.Entry{Case: c.Name(), Layer: layer, Transport: jsonTransport(o.transport), Label: label(o.transport), UnitBytes: o.unit,
		Role: role, PairID: o.pairID, HostRuntime: "go", DeviceRuntime: "go", DataLen: c.N, RequestBytes: req, ReplyBytes: rep,
		InFlight: o.inFlight, ReadingPeriod: o.reading, Variant: o.variant}
}

// linkCell is the cell of a case at the layer gen or raw over the transport of this side.
func linkCell(o *options, sd *side, c cells.Case, layer string) runner.Cell {
	raw := layer == "raw"
	role := o.role
	cell := runner.Cell{Entry: template(o, c, layer, role), BytesPerOp: c.BytesPerOp(), ItemsPerOp: c.ItemsPerOp()}
	if c.Streams() {
		cell.Notes = append(cell.Notes, "rtt_* of a stream is the time of one whole stream call of 1000 items; p99 of the 20 calls of a run is its largest")
	}
	if !raw {
		cell.Codec = func() (float64, float64) { return cells.CodecBatches(c, true) }
	}
	cell.Open = func(ctx context.Context) (*runner.Session, error) {
		var he, de *drivers.End
		var err error
		hcfg, dcfg := hostConfig(o.unit, raw, o.variant), deviceConfig(o.unit, raw, o.variant)
		if sd.pair != nil {
			he, de, err = sd.pair(hcfg, dcfg)
		} else {
			he, err = sd.open(ctx, hcfg)
		}
		if err != nil {
			return nil, err
		}
		sctx, cancel := context.WithCancel(ctx)
		var stops []func()
		if de != nil {
			serve := cells.ServeGen
			if raw {
				serve = cells.ServeRaw
			}
			stop, err := serve(de.Link)
			if err != nil {
				cancel()
				he.Close()
				return nil, err
			}
			stops = append(stops, stop)
			if c.Reading {
				stops = append(stops, cells.Publisher(sctx, de.Link, 250*time.Millisecond))
			}
		}
		closeAll := func() {
			cancel()
			for i := len(stops) - 1; i >= 0; i-- {
				stops[i]()
			}
			he.Close()
		}
		if err := waitOpen(ctx, he); err != nil {
			closeAll()
			return nil, fmt.Errorf("the session did not open: %w", err)
		}
		if c.Reading {
			drain := cells.Drain
			if raw {
				drain = cells.DrainRaw
			}
			if err := drain(sctx, he.Link); err != nil {
				closeAll()
				return nil, err
			}
		}
		snap := he.Snap
		if de != nil {
			snap = func() runner.Snapshot { return drivers.Add(he.Snap(), de.Snap()) }
		}
		return &runner.Session{Op: hostOp(c, raw, he), Snap: snap, Close: closeAll}, nil
	}
	return cell
}

// hostOp picks the operation of the case and the layer.
func hostOp(c cells.Case, raw bool, e *drivers.End) runner.Op {
	l := e.Link
	switch {
	case c.Kind == cells.Echo && raw:
		return cells.EchoRaw(l, c.N)
	case c.Kind == cells.Echo:
		return cells.EchoGen(l, c.N)
	case c.Kind == cells.Feed && raw:
		return cells.FeedRaw(l, c.N)
	case c.Kind == cells.Feed:
		return cells.FeedGen(l, c.N)
	case raw:
		return cells.SinkRaw(l, c.N)
	}
	return cells.SinkGen(l, c.N)
}
