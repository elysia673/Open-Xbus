package xbus

import (
	"bytes"
	"context"
	"testing"
	"testing/iotest"
)

func TestDispatch(t *testing.T) {
	m := Module{Name: "test"}
	var got Request
	h := func(ctx context.Context, req Request) Reply {
		if _, ok := ctx.Deadline(); !ok {
			t.Error("missing RPC timeout")
		}
		got = req
		return Reply{Code: -12, Body: []byte(`{"denied":true}`)}
	}
	if err := m.On("read.temp", h); err != nil {
		t.Fatal(err)
	}
	for _, bad := range []string{"read.temp", "state", "read.", "no_op"} {
		if m.On(bad, h) == nil {
			t.Fatalf("accepted %q", bad)
		}
	}
	f := frame{kind: request, id: 1<<60 + 1, method: 1}
	f.set(timeout, be.AppendUint64(nil, 350))
	f.set(body, []byte("{}"))
	f.set(operationID, []byte("job"))
	f.set(source, []byte("caller"))
	packet, err := f.encode(4)
	if err != nil {
		t.Fatal(err)
	}
	decoded, err := readFrame(iotest.OneByteReader(bytes.NewReader(packet)))
	if err != nil {
		t.Fatal(err)
	}
	r := response(decoded.id, m.dispatch(context.Background(), decoded, nil))
	if got.Op != "read.temp" || got.Source != "caller" || got.OperationID != "job" || got.TimeoutMS != 350 || got.Notify {
		t.Fatalf("%+v", got)
	}
	raw, err := r.encode(5)
	if err != nil {
		t.Fatal(err)
	}
	result, err := readFrame(bytes.NewReader(raw))
	if err != nil || result.id != f.id || int64(result.number(errorCode)) != -12 || raw[15] != 1 {
		t.Fatalf("bad error frame: %v", err)
	}
	f.method = 2
	if m.dispatch(context.Background(), f, nil).Code != NotSupported {
		t.Fatal("unknown method")
	}
}

func TestFrameBounds(t *testing.T) {
	b, _ := (&frame{kind: ping}).encode(1)
	for n := 0; n < len(b); n++ {
		if _, err := readFrame(bytes.NewReader(b[:n])); err == nil {
			t.Fatalf("truncation %d", n)
		}
	}
	for _, bad := range [][]byte{{1, 3, 0, 3, 1}, {1, 3, 0, 0, 1, 3, 0, 0}, {1, 8, 0, 1, 0}, {0, 0, 0, 0}} {
		if (&frame{}).decodeFields(bad, false) == nil {
			t.Fatalf("bad TLV %x", bad)
		}
	}
	large := response(1, Reply{Body: make([]byte, maxFrame)})
	if int64(large.number(errorCode)) != TooLarge {
		t.Fatal("oversize")
	}
	invalid := response(1, Reply{Body: []byte("{")})
	if int64(invalid.number(errorCode)) != Internal {
		t.Fatal("invalid JSON")
	}
}
