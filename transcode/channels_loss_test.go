package transcode_test

import (
	"runtime"
	"testing"
	"time"

	"github.com/the-protobuf-project/runtime-go/transcode"
)

func TestWhenTheConnectionIsLostEveryCallIsCancelledAndCompletes(t *testing.T) {
	for name, lose := range map[string]func(*conn){
		"the client closes":   func(c *conn) { c.closeWith(1000) },
		"the socket drops":    func(c *conn) { _ = c.nc.Close() },
		"a protocol error":    func(c *conn) { c.text("nonsense") },
		"a masking violation": func(c *conn) { c.writeRaw(frameBytes(true, 1, false, []byte("{}"))) },
	} {
		t.Run(name, func(t *testing.T) {
			before := runtime.NumGoroutine()
			started, ended := make(chan struct{}, 4), make(chan struct{}, 4)
			rec := newRecorder()
			srv := newChannelServer(t, full{funcs{
				stream: func(c *transcode.Call, _ *transcode.Stream) error {
					started <- struct{}{}
					<-c.Context().Done()
					ended <- struct{}{}
					return c.Context().Err()
				},
				duplex: func(_ *transcode.Call, d *transcode.Duplex) error {
					started <- struct{}{}
					<-d.Context().Done()
					ended <- struct{}{}
					return d.Context().Err()
				},
			}}, quiet, transcode.Use(rec))
			c := srv.channels(t)
			c.open(1, "/v1/watch")
			c.open(2, "/v1/chat/x")
			c.open(3, "/v1/watch")
			for range 3 {
				<-started
			}
			lose(c)
			for range 3 {
				select {
				case <-ended:
				case <-time.After(5 * time.Second):
					t.Fatal("a handler's context did not end")
				}
			}
			for _, o := range rec.waitComplete(t, 3) {
				if o.Err == nil {
					t.Errorf("a call that was cut off completed without a failure: %+v", o)
				}
			}
			_ = c.nc.Close()
			srv.Close()
			deadline := time.Now().Add(5 * time.Second)
			for runtime.NumGoroutine() > before+2 && time.Now().Before(deadline) {
				time.Sleep(20 * time.Millisecond)
			}
			if after := runtime.NumGoroutine(); after > before+2 {
				buf := make([]byte, 1<<16)
				t.Errorf("%d goroutines before, %d after:\n%s", before, after, buf[:runtime.Stack(buf, true)])
			}
		})
	}
}
