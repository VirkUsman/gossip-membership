package swim

import (
	"fmt"
	"testing"
)

func TestEncodeDecodeRoundTrip(t *testing.T) {
	in := &Message{Type: MsgPingReq, Seq: 42, From: "a:1", To: "b:2", Target: "c:3",
		Updates: []Update{{ID: "c:3", State: StateSuspect, Incarnation: 7, From: "a:1"}}}
	b, err := Encode(in)
	if err != nil {
		t.Fatal(err)
	}
	out, err := Decode(b)
	if err != nil {
		t.Fatal(err)
	}
	if out.Type != in.Type || out.Seq != in.Seq || out.Target != in.Target || len(out.Updates) != 1 || out.Updates[0] != in.Updates[0] {
		t.Fatalf("round trip mismatch: %+v", out)
	}
}

func TestDecodeRejectsGarbage(t *testing.T) {
	for _, in := range []string{"", "{", `{"t":0}`, `{"t":9}`, "not json"} {
		if _, err := Decode([]byte(in)); err == nil {
			t.Errorf("Decode(%q) accepted garbage", in)
		}
	}
}

func TestEncodeBoundedRespectsLimit(t *testing.T) {
	var cands []Update
	for i := 0; i < 200; i++ {
		cands = append(cands, Update{ID: fmt.Sprintf("10.0.0.%d:7946", i), State: StateAlive, Incarnation: uint64(i)})
	}
	for _, max := range []int{200, 512, 1400} {
		m := &Message{Type: MsgPing, Seq: 1, From: "10.0.0.250:7946", To: "10.0.0.251:7946"}
		b, used, err := EncodeBounded(m, cands, max)
		if err != nil {
			t.Fatalf("max %d: %v", max, err)
		}
		if len(b) > max {
			t.Fatalf("max %d: packet is %d bytes", max, len(b))
		}
		if used == 0 || used == len(cands) {
			t.Fatalf("max %d: used %d of %d, expected a partial fit", max, used, len(cands))
		}
		got, err := Decode(b)
		if err != nil || len(got.Updates) != used {
			t.Fatalf("max %d: decode %v updates %d want %d", max, err, len(got.Updates), used)
		}
	}
}

func TestEncodeBoundedTooSmall(t *testing.T) {
	m := &Message{Type: MsgPing, From: "a", To: "b"}
	if _, _, err := EncodeBounded(m, nil, 5); err != ErrTooLarge {
		t.Fatalf("want ErrTooLarge, got %v", err)
	}
}
