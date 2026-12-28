package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"os/signal"
	"sync"
	"syscall"
	"time"

	"github.com/the-protobuf-project/runtime-go/link/examples/starter/device"
	"github.com/the-protobuf-project/runtime-go/link/mqtt"
)

const (
	exitFailed = 1
	exitUsage  = 2
	usage      = "usage: starter_device -mqtt tcp://HOST:PORT -device ID [-prefix tpp/link] [-seconds N]"
)

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()
	os.Exit(run(ctx, os.Args[1:], os.Stdout, os.Stderr))
}

// printer writes the lines of the device from the goroutines of the binding and of the device.
type printer struct {
	mu sync.Mutex
	w  io.Writer
}

func (p *printer) say(format string, args ...any) {
	p.mu.Lock()
	defer p.mu.Unlock()
	_, _ = fmt.Fprintf(p.w, "device: "+format+"\n", args...)
}

// run is the program: the exit code, with the lines on out and the usage on errw.
func run(ctx context.Context, args []string, out, errw io.Writer) int {
	fs := flag.NewFlagSet("starter_device", flag.ContinueOnError)
	fs.SetOutput(io.Discard)
	broker := fs.String("mqtt", "", "URL of the broker, tcp://HOST:PORT")
	prefix := fs.String("prefix", mqtt.DefaultPrefix, "first levels of the topics")
	id := fs.String("device", "", "device_id, also the MQTT client identifier")
	seconds := fs.Int("seconds", 0, "stop after this many seconds (0: run until a signal)")
	if err := fs.Parse(args); err != nil || fs.NArg() != 0 || *broker == "" || *seconds < 0 || !mqtt.ValidDeviceID(*id) || !mqtt.ValidPrefix(*prefix) {
		_, _ = fmt.Fprintln(errw, usage)
		return exitUsage
	}
	p := &printer{w: out}
	if *seconds > 0 {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, time.Duration(*seconds)*time.Second)
		defer cancel()
	}
	ctx, cancel := context.WithCancelCause(ctx)
	defer cancel(nil)
	p.say("%s", device.BannerMQTT(*broker, *prefix, *id))
	p.say("%s", device.TableLine())
	var listening sync.Once
	l, err := mqtt.Connect(ctx, device.Config(), mqtt.WithBroker(*broker), mqtt.WithPrefix(*prefix), mqtt.WithDeviceID(*id),
		mqtt.WithOnEvent(func(e mqtt.Event) { onEvent(p, &listening, cancel, e) }))
	if err != nil {
		p.say("set-up failed: %v", err)
		return exitFailed
	}
	stop, err := device.New(l, func(s string) { p.say("%s", s) }).Start(ctx)
	if err != nil {
		p.say("set-up failed: %v", err)
		_ = l.Close()
		return exitFailed
	}
	go func() {
		if l.WaitOpen(ctx) == nil {
			p.say("session open")
		}
	}()
	<-ctx.Done()
	stop()
	_ = l.Close()
	p.say("stopped")
	if errors.Is(context.Cause(ctx), errTakenOver) {
		return exitFailed
	}
	return 0
}
