package transcode

// websocket_send.go writes a call's outbound frames and ends it with its one
// status (protocol 6.4.5, 6.4.7).

import (
	"bytes"
	"context"
	"encoding/json"
	"strconv"
	"strings"

	"github.com/the-protobuf-project/runtime-go/transcode/apierr"
	"github.com/the-protobuf-project/runtime-go/transcode/ws"
)

// messageFrame is one response message as a frame: {"message": M} in a text
// frame under the JSON codec, the bytes as they are in a binary frame under the
// proto codec.
func (x *socket) messageFrame(encoded []byte) (ws.Opcode, []byte) {
	if x.binary {
		return ws.OpBinary, encoded
	}
	frame := make([]byte, 0, len(encoded)+12)
	frame = append(frame, `{"message":`...)
	frame = append(frame, encoded...)
	return ws.OpText, append(frame, '}')
}

// send writes one response message to the socket.
func (x *socket) send(ctx context.Context, encoded []byte) error {
	op, payload := x.messageFrame(encoded)
	return x.io.Send(ctx, op, payload)
}

// last writes the one response of a client-streaming call. A socket that
// cannot take it is gone, and the call ends with no status.
func (x *socket) last(encoded []byte) (error, bool) {
	if err := x.send(context.Background(), encoded); err != nil {
		return err, true
	}
	return nil, false
}

// send writes one response message. A client-streaming call keeps its one
// message until it is over, so that the message is the last frame before an OK
// status and never goes out for a call that fails.
func (s *session) send(encoded []byte) error {
	s.sendMu.Lock()
	defer s.sendMu.Unlock()
	if s.sealed {
		return errCallEnded
	}
	if s.mode == clientStream {
		if s.hasPending {
			return apierr.UnexpectedResponse(s.h.domain, s.call.Method.FullName)
		}
		s.pending, s.hasPending = append([]byte(nil), encoded...), true
		return nil
	}
	return s.out.send(s.ctx, encoded)
}

// setTrailer sets a response trailer, under its metadata name.
func (s *session) setTrailer(name, value string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.trailers == nil {
		s.trailers = map[string]string{}
	}
	s.trailers[strings.ToLower(name)] = value
}

// conclude turns the call's one ending into what the connection sends.
func (s *session) conclude() sessionEnd {
	s.mu.Lock()
	if s.timer != nil {
		s.timer.Stop()
	}
	f := *s.fin
	trailers := s.trailers
	call := s.call
	s.mu.Unlock()
	method := s.routed // Nil for a call that ended before it was routed.
	if call != nil {
		method = &call.Method
	}
	name := ""
	if method != nil {
		name = method.FullName
	}

	// After this no message of the handler's reaches the queue.
	s.sendMu.Lock()
	s.sealed = true
	pending, hasPending := s.pending, s.hasPending
	s.sendMu.Unlock()

	if f.abort {
		cancelled := apierr.New(apierr.Cancelled, "The client went away.").
			WithErrorInfo("CANCELLED", s.h.domain, map[string]string{"method": name})
		return sessionEnd{abort: true, code: f.code, reason: f.reason, failure: s.h.failure(cancelled, method)}
	}

	err := f.err
	if err == nil && s.mode == clientStream {
		if !hasPending {
			err = apierr.MissingResponse(s.h.domain, name)
		} else {
			var abort bool
			if err, abort = s.out.last(pending); abort {
				return sessionEnd{abort: true, code: ws.CloseGoingAway}
			}
		}
	}

	status := s.h.statusOf(method, err)
	if f.panicked && status.Error != nil {
		// The panic error is a 500 over HTTP whatever the method overrides.
		status.Error.HTTP = s.h.failure(err, nil).HTTP
	}
	return sessionEnd{
		frame:   statusFrame(status, trailers),
		code:    status.Close,
		reason:  status.Code.String(),
		failure: status.Error,
	}
}

// statusFrame is the last frame of a call: "status", "error" when the call
// failed, "trailers" when there are any, in that order.
func statusFrame(status CallStatus, trailers map[string]string) []byte {
	var b bytes.Buffer
	name, _ := json.Marshal(status.Code.String())
	b.WriteString(`{"status":{"code":`)
	b.WriteString(strconv.Itoa(int(status.Code)))
	b.WriteString(`,"name":`)
	b.Write(name)
	b.WriteString("}")
	if status.Error != nil {
		object, err := status.Error.ObjectJSON()
		if err != nil {
			object = []byte(`{"code":500,"message":"Internal error.","status":"INTERNAL"}`)
		}
		b.WriteString(`,"error":`)
		b.Write(object)
	}
	if len(trailers) > 0 {
		encoded, _ := json.Marshal(trailers) // Sorted by key.
		b.WriteString(`,"trailers":`)
		b.Write(encoded)
	}
	b.WriteString("}")
	return b.Bytes()
}
