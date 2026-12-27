// Command broker is a small MQTT 5 broker for the tests of link/mqtt: one
// process on 127.0.0.1 built from mochi-mqtt, with switches for what a test needs
// from a broker that a real one does not do on request (a small Maximum Packet
// Size, a Receive Maximum, a refused subscription, a rejected PUBLISH, a PUBLISH
// that is taken and not delivered or delivered twice).
package main

import (
	"flag"
	"fmt"
	"io"
	"log/slog"
	"os"
	"os/signal"
	"strings"
	"sync/atomic"
	"syscall"
	"time"

	mqtt "github.com/mochi-mqtt/server/v2"
	"github.com/mochi-mqtt/server/v2/listeners"
	"github.com/mochi-mqtt/server/v2/packets"
)

// hook is the behaviour that the flags ask for.
type hook struct {
	mqtt.HookBase
	srv       *mqtt.Server
	denySub   string
	denyPub   string
	dropEach  int64
	dupEach   int64
	maxPacket uint32
	noWild    bool
	n         atomic.Int64
}

func (h *hook) ID() string { return "link-test" }

func (h *hook) Provides(b byte) bool {
	return b == mqtt.OnACLCheck || b == mqtt.OnSelectSubscribers || b == mqtt.OnPublished || b == mqtt.OnSessionEstablished ||
		b == mqtt.OnConnectAuthenticate || b == mqtt.OnPacketEncode
}

// OnPacketEncode puts the Maximum Packet Size into the CONNACK: mochi-mqtt
// enforces the limit but does not advertise it.
func (h *hook) OnPacketEncode(_ *mqtt.Client, pk packets.Packet) packets.Packet {
	if pk.FixedHeader.Type == packets.Connack {
		if h.maxPacket > 0 {
			pk.Properties.MaximumPacketSize = h.maxPacket
		}
		if h.noWild {
			pk.Properties.WildcardSubAvailable, pk.Properties.WildcardSubAvailableFlag = 0, true
		}
	}
	return pk
}

// OnConnectAuthenticate lets every client in: the tests are on the loopback address.
// The allow-all hook of mochi is not used because any hook that allows wins in
// OnACLCheck, and this one has to refuse.
func (h *hook) OnConnectAuthenticate(*mqtt.Client, packets.Packet) bool { return true }

// OnSessionEstablished turns off the send quota that mochi-mqtt 2.7.9 keeps for
// the Receive Maximum of a client: it queues a PUBLISH above the quota and then
// writes it without an in-flight record, so each such PUBLISH loses one place of
// the quota for good, and after a burst the broker delivers nothing more. With
// the quota off the broker writes at once; the client's own Receive Maximum is
// still sent in CONNECT and still tested, by the binding and not by the broker.
func (h *hook) OnSessionEstablished(cl *mqtt.Client, _ packets.Packet) {
	cl.State.Inflight.ResetSendQuota(0)
}

// OnACLCheck refuses a subscription or a PUBLISH whose topic holds the denied text.
func (h *hook) OnACLCheck(_ *mqtt.Client, topic string, write bool) bool {
	deny := h.denySub
	if write {
		deny = h.denyPub
	}
	return deny == "" || !strings.Contains(topic, deny)
}

// OnSelectSubscribers makes every dropEach-th PUBLISH reach nobody: the broker
// takes it and acknowledges it, as a broker that discards a unit does.
func (h *hook) OnSelectSubscribers(subs *mqtt.Subscribers, pk packets.Packet) *mqtt.Subscribers {
	if h.dropEach > 0 && !strings.HasPrefix(pk.TopicName, "$") && h.n.Add(1)%h.dropEach == 0 {
		subs.Subscriptions = map[string]packets.Subscription{}
		subs.Shared = map[string]map[string]packets.Subscription{}
	}
	return subs
}

// OnPublished sends a second copy of every dupEach-th PUBLISH.
func (h *hook) OnPublished(cl *mqtt.Client, pk packets.Packet) {
	if h.dupEach > 0 && cl.ID != "inline" && !strings.HasPrefix(pk.TopicName, "$") && h.n.Add(1)%h.dupEach == 0 {
		_ = h.srv.Publish(pk.TopicName, pk.Payload, false, 1)
	}
}

func main() {
	addr := flag.String("addr", "127.0.0.1:0", "listen address")
	maxPacket := flag.Uint("max-packet", 0, "Maximum Packet Size of the CONNACK (0: none)")
	recvMax := flag.Uint("receive-max", 0, "Receive Maximum of the CONNACK (0: the default of mochi)")
	maxQoS := flag.Uint("max-qos", 2, "Maximum QoS of the CONNACK")
	noWild := flag.Bool("no-wildcard", false, "Wildcard Subscription Available 0")
	denySub := flag.String("deny-sub", "", "refuse a subscription whose filter holds this text (SUBACK 0x87)")
	denyPub := flag.String("deny-pub", "", "reject a PUBLISH whose topic holds this text (PUBACK 0x87)")
	drop := flag.Int64("drop-each", 0, "deliver to nobody every n-th PUBLISH (it is acknowledged)")
	dup := flag.Int64("dup-each", 0, "deliver a second copy of every n-th PUBLISH")
	flag.Parse()

	caps := mqtt.NewDefaultServerCapabilities()
	caps.MaximumPacketSize = uint32(*maxPacket)
	if *recvMax > 0 {
		caps.ReceiveMaximum = uint16(*recvMax)
	}
	caps.MaximumQos = byte(*maxQoS)
	if *noWild {
		caps.WildcardSubAvailable = 0
	}
	quiet := slog.New(slog.NewTextHandler(io.Discard, nil))
	srv := mqtt.New(&mqtt.Options{InlineClient: true, Capabilities: caps, Logger: quiet})
	_ = srv.AddHook(&hook{srv: srv, denySub: *denySub, denyPub: *denyPub, dropEach: *drop, dupEach: *dup, maxPacket: uint32(*maxPacket), noWild: *noWild}, nil)
	tcp := listeners.NewTCP(listeners.Config{ID: "tcp", Address: *addr})
	if err := srv.AddListener(tcp); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	go func() {
		if err := srv.Serve(); err != nil {
			fmt.Fprintln(os.Stderr, err)
			os.Exit(1)
		}
	}()
	fmt.Println("LISTENING", tcp.Address())
	if os.Getenv("BROKER_STATS") != "" {
		go func() {
			for range time.Tick(500 * time.Millisecond) {
				i := srv.Info
				fmt.Fprintf(os.Stderr, "broker: recv=%d sent=%d dropped=%d inflight=%d inflightDropped=%d\n", i.MessagesReceived, i.MessagesSent, i.MessagesDropped, i.Inflight, i.InflightDropped)
			}
		}()
	}
	sig := make(chan os.Signal, 1)
	signal.Notify(sig, syscall.SIGINT, syscall.SIGTERM)
	<-sig
	_ = srv.Close()
}
