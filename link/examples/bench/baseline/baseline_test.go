package baseline

import (
	"context"
	"testing"
	"time"

	"github.com/the-protobuf-project/runtime-go/link/examples/bench/runner"
)

func TestGRPCAndConnectEchoTheData(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	for name, open := range map[string]func(context.Context, int) (*runner.Session, error){"grpc": GRPC, "connect": Connect} {
		for _, n := range []int{0, 12, 1024} {
			s, err := open(ctx, n)
			if err != nil {
				t.Fatalf("%s n %d: %v", name, n, err)
			}
			for i := 0; i < 5; i++ {
				if _, err := s.Op(ctx); err != nil {
					t.Fatalf("%s n %d call %d: %v", name, n, i, err)
				}
			}
			if s.Snap().TxKnown || s.Snap().UnitsKnown {
				t.Errorf("%s: a baseline has no Link counts", name)
			}
			s.Close()
		}
	}
}

func TestDataIsThePatternOfTheLinkLayers(t *testing.T) {
	if d := Data(3); d[0] != 1 || d[1] != 2 || d[2] != 3 || len(Data(0)) != 0 {
		t.Errorf("data %v", d)
	}
}
