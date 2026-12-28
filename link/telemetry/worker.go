package linktelemetry

import (
	"context"
	"fmt"
	"strings"

	"github.com/the-protobuf-project/runtime-go/link/trace"
	"github.com/the-protobuf-project/runtime-go/telemetry"
)

// handle is what the worker does with one event (docs/tracing-adapters.md, section 1).
func (a *Adapter) handle(e trace.Event) {
	defer a.report()
	switch {
	case e.Code == trace.SessionLost:
		a.ops.lost(e.MyNonce, e.PeerNonce)
	case e.Code < trace.Start || e.Code > trace.Done || e.Kind > 3:
	case e.Kind == 0:
		a.publish(e)
	default:
		a.call(e)
	}
}

func (a *Adapter) call(e trace.Event) {
	k := callKeyOf(e)
	o := a.ops.calls[k]
	switch {
	case e.Code == trace.Start && e.Side == 0 && e.Kind == 1:
		a.ops.calls[k] = a.start(e, "call", telemetry.SpanKindClient)
		return
	case e.Code == trace.In && e.Side == 1 && e.Kind == 1:
		a.ops.calls[k] = a.start(e, "serve", telemetry.SpanKindServer)
		return
	case o == nil: // the CANCEL after a cancelled call, or a call this adapter did not see begin
		return
	}
	a.moment(o, e)
	if e.Code == trace.Done {
		delete(a.ops.calls, k)
		a.finish(o, e)
	}
}

func (a *Adapter) publish(e trace.Event) {
	k, q := pubKeyOf(e), a.ops.pubs[pubKeyOf(e)]
	switch {
	case e.Code == trace.Start && e.Side == 0 && e.AckReq == 1:
		q = append(q, a.start(e, "publish", telemetry.SpanKindProducer))
		a.ops.pubs[k] = q
		return
	case e.Code == trace.In && e.Side == 1:
		q = append(q, a.start(e, "receive", telemetry.SpanKindConsumer))
		a.ops.pubs[k] = q
		a.setKey(q[len(q)-1], e)
		return
	case len(q) == 0:
		return
	}
	o := q[0]
	a.moment(o, e)
	if e.Code == trace.FirstOut {
		a.setKey(o, e)
	}
	if (e.Side == 0 && e.Code == trace.Done) || (e.Side == 1 && e.Code == trace.HandlerEnd) {
		a.ops.pubs[k] = q[1:]
		a.finish(o, e)
	}
}

// start begins the operation of the event e, at the time of the event.
func (a *Adapter) start(e trace.Event, operation string, kind telemetry.SpanKind) *op {
	_, o := a.obs.Start(context.Background(), a.transport, operation, kind,
		telemetry.WithStartTime(a.wall(e.AtNs)), telemetry.WithSpanAttributes(a.attributes(e)))
	return &op{o: o, at: e.AtNs, req: e.Size, session: [2]uint32{e.MyNonce, e.PeerNonce}}
}

// attributes are the attributes of a span at its start: only numbers and the
// names of the table, never a payload byte, a key or a topic text.
func (a *Adapter) attributes(e trace.Event) map[string]any {
	name := fmt.Sprintf("id:%d", e.ID)
	if a.names != nil {
		if n := a.names(e.ID); n != "" {
			name = n
		}
	}
	service, method := "", name
	if i := strings.LastIndexAny(name, "/."); i >= 0 {
		service, method = name[:i], name[i+1:]
	}
	at := map[string]any{"rpc.system": "tpp.link", "rpc.service": service, "rpc.method": method,
		"link.session": fmt.Sprintf("%x/%x", e.MyNonce, e.PeerNonce), "link.channel": int(e.Channel),
		"link.transport": a.transport, "link.request.bytes": int(e.Size)}
	if e.Kind != 0 {
		at["link.call_id"] = int(e.CallID)
		at["link.call.key"] = fmt.Sprintf("%x/%d", callerOf(e), e.CallID)
	}
	return at
}

// setKey sets the key of a publish once its seq is known.
func (a *Adapter) setKey(o *op, e trace.Event) {
	space := "b"
	if e.AckReq == 1 {
		space = "a"
	}
	o.o.Span().SetAttribute("link.publish.key", fmt.Sprintf("%x/%d/%s%d", callerOf(e), e.Channel, space, e.Seq))
}

var momentNames = map[trace.Code]string{trace.FirstOut: "first_out", trace.Retx: "retx", trace.Acked: "acked",
	trace.In: "in", trace.HandlerBegin: "handler_begin", trace.HandlerEnd: "handler_end",
	trace.ReplyQueued: "reply_queued", trace.Done: "done"}

// moment adds the event to the span, and its real time as an attribute: the span
// event is stamped when the worker adds it, which is later.
func (a *Adapter) moment(o *op, e trace.Event) {
	name, ok := momentNames[e.Code]
	if !ok {
		return
	}
	if e.Kind == 2 && e.Code != trace.ReplyQueued {
		name = "reply_" + name
	}
	switch e.Code {
	case trace.Retx:
		o.retx++
	case trace.ReplyQueued:
		o.rep = e.Size
	case trace.In:
		if e.Kind == 2 {
			o.rep = e.Size
		}
	}
	sp := o.o.Span()
	sp.AddEvent(name)
	sp.SetAttribute("link.t."+name+"_us", (e.AtNs-o.at)/1000)
}

// finish ends the operation with the status of its last event.
func (a *Adapter) finish(o *op, e trace.Event) {
	sp := o.o.Span()
	sp.SetAttribute("link.retransmits", o.retx)
	sp.SetAttribute("link.reply.bytes", int(o.rep))
	outcome := telemetry.OutcomeOK
	if e.Code == trace.Done {
		sp.SetAttribute("link.status", statusName(e.Status))
		outcome = outcomeOf(e.Status)
	} else if e.Status != 0 { // the handler of a publish refused it: an ACK status
		sp.SetAttribute("link.ack_status", int(e.Status))
		outcome = telemetry.OutcomeError
	}
	o.o.Finish(outcome)
}
