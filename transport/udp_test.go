package transport

import (
	"bytes"
	"context"
	"testing"
	"time"
)

type echo struct{ pkts chan []byte }

func (e *echo) HandlePacket(b []byte) { e.pkts <- b }
func (e *echo) HandleSync(req []byte) []byte {
	return append([]byte("re:"), req...)
}

func TestFrameRoundTripAndLimit(t *testing.T) {
	var buf bytes.Buffer
	if err := writeFrame(&buf, []byte("hello")); err != nil {
		t.Fatal(err)
	}
	got, err := readFrame(&buf)
	if err != nil || string(got) != "hello" {
		t.Fatalf("got %q %v", got, err)
	}
	bad := bytes.NewReader([]byte{0xff, 0xff, 0xff, 0xff})
	if _, err := readFrame(bad); err == nil {
		t.Fatal("oversized frame accepted")
	}
}

func TestDatagramAndSyncOverLoopback(t *testing.T) {
	a, err := Listen("127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	b, err := Listen("127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	ha, hb := &echo{make(chan []byte, 4)}, &echo{make(chan []byte, 4)}
	a.Start(ha)
	b.Start(hb)
	defer a.Close()
	defer b.Close()

	if err := a.Send(b.Addr(), []byte("ping")); err != nil {
		t.Fatal(err)
	}
	select {
	case got := <-hb.pkts:
		if string(got) != "ping" {
			t.Fatalf("got %q", got)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("datagram not delivered")
	}

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	resp, err := a.Sync(ctx, b.Addr(), []byte("state"))
	if err != nil || string(resp) != "re:state" {
		t.Fatalf("sync: %q %v", resp, err)
	}
}

func TestCloseIsIdempotentAndFreesPort(t *testing.T) {
	a, err := Listen("127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	a.Start(&echo{make(chan []byte, 1)})
	addr := a.Addr()
	if err := a.Close(); err != nil {
		t.Fatal(err)
	}
	if err := a.Close(); err != nil {
		t.Fatal(err)
	}
	b, err := Listen(addr)
	if err != nil {
		t.Fatalf("port was not released: %v", err)
	}
	_ = b.Close()
}
