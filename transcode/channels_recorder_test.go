package transcode_test

// channels_recorder_test.go is middleware and handlers that tests of channels
// watch and hold.

import (
	"net/http"
	"sync"
	"testing"
	"time"

	"github.com/the-protobuf-project/runtime-go/transcode"
	"github.com/the-protobuf-project/runtime-go/transcode/middleware"
)

// recorder is middleware that records what each channel's call saw, and can
// refuse it.
type recorder struct {
	mu        sync.Mutex
	headers   []http.Header
	outcomes  []middleware.Outcome
	reject    func(*middleware.RouteCx) error
	hold      chan struct{} // OnComplete waits for it to close, when set
	completed chan struct{}
}

func newRecorder() *recorder { return &recorder{completed: make(chan struct{}, 1024)} }

func (*recorder) Name() string { return "recorder" }

func (r *recorder) OnRoute(cx *middleware.RouteCx) error {
	r.mu.Lock()
	r.headers = append(r.headers, cx.Request.Header.Clone())
	reject := r.reject
	r.mu.Unlock()
	if reject != nil {
		return reject(cx)
	}
	return nil
}

func (r *recorder) OnComplete(_ *middleware.CallCx, o middleware.Outcome) {
	r.mu.Lock()
	r.outcomes = append(r.outcomes, o)
	hold := r.hold
	r.mu.Unlock()
	if hold != nil {
		<-hold
	}
	r.completed <- struct{}{}
}

// seen is the headers each call's middleware saw, in the order they arrived.
func (r *recorder) seen() []http.Header {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]http.Header(nil), r.headers...)
}

// waitComplete waits for n completion hooks and returns the outcomes.
func (r *recorder) waitComplete(t *testing.T, n int) []middleware.Outcome {
	t.Helper()
	for i := 0; i < n; i++ {
		select {
		case <-r.completed:
		case <-time.After(10 * time.Second):
			t.Fatalf("only %d of %d completion hooks ran", i, n)
		}
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]middleware.Outcome(nil), r.outcomes...)
}

// stuck is a handler of every kind that ignores the end of its call until
// released, as one that is busy does.
func stuck(release <-chan struct{}, started chan<- struct{}) funcs {
	return funcs{
		stream: func(*transcode.Call, *transcode.Stream) error {
			started <- struct{}{}
			<-release
			return nil
		},
		duplex: func(*transcode.Call, *transcode.Duplex) error {
			started <- struct{}{}
			<-release
			return nil
		},
	}
}

// outcomesSeen is the outcomes recorded so far.
func (r *recorder) outcomesSeen() []middleware.Outcome {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]middleware.Outcome(nil), r.outcomes...)
}
