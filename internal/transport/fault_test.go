package transport

import (
	"context"
	"errors"
	"testing"
	"time"
)

func TestDemoFaultRules(t *testing.T) {
	f := new(Faults)
	ctx := context.Background()
	configure := func(rule FaultRule) {
		t.Helper()
		if err := f.Configure(rule); err != nil {
			t.Fatal(err)
		}
	}
	configure(FaultRule{Action: "partition", Peer: "b", TTL: 1})
	for _, inbound := range []bool{true, false} {
		if f.before(ctx, "b", inbound) == nil || f.before(ctx, "c", inbound) != nil {
			t.Fatal("partition must isolate only the selected peer in both directions")
		}
	}
	if f.Configure(FaultRule{Action: "shape", TTL: 121}) == nil || f.before(ctx, "b", true) == nil {
		t.Fatal("invalid replacement changed active partition")
	}
	time.Sleep(time.Second)
	if err := f.before(ctx, "b", true); err != nil {
		t.Fatal("expired partition", err)
	}
	configure(FaultRule{Action: "shape", Peer: "b", Drop: 100, TTL: 5})
	if f.before(ctx, "b", false) == nil || f.before(ctx, "b", true) != nil || f.before(ctx, "c", false) != nil {
		t.Fatal("expected directed loss")
	}
	configure(FaultRule{Action: "shape", Delay: 5000, Jitter: 100, TTL: 5})
	timed, cancel := context.WithTimeout(ctx, 10*time.Millisecond)
	defer cancel()
	if !errors.Is(f.before(timed, "b", false), context.DeadlineExceeded) {
		t.Fatal("delay ignored deadline")
	}
	configure(FaultRule{Action: "heal"})
	if err := f.before(timed, "b", false); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatal("heal ignored cancelled context")
	}
	if err := f.before(ctx, "b", false); err != nil {
		t.Fatal(err)
	}
}
