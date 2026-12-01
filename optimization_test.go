package sftp

import (
	"bytes"
	"context"
	"encoding"
	"encoding/binary"
	"io"
	"slices"
	"strings"
	"sync"
	"testing"
)

type (
	allocationPacket struct{ data [9]byte }

	allocationReplyWriter struct {
		client  *clientConn
		reply   bool
		pending []chan<- result
	}

	transferReplyWriter struct {
		client *clientConn
		data   [9]byte
	}

	packetCapture struct {
		bytes.Buffer
	}
)

func (p *allocationPacket) id() uint32                     { return 1 }
func (p *allocationPacket) MarshalBinary() ([]byte, error) { return p.data[:], nil }

func (w *allocationReplyWriter) Write(p []byte) (int, error) {
	ch, _ := w.client.getChannel(binary.BigEndian.Uint32(p[5:]))
	if w.reply {
		ch <- result{typ: sshFxpStatus}
		return len(p), nil
	}

	w.pending = append(w.pending, ch)
	return len(p), nil
}

func (w *allocationReplyWriter) Close() error { return nil }

func (w *transferReplyWriter) Write(p []byte) (int, error) {
	if len(p) < 9 {
		return len(p), nil
	}

	id := binary.BigEndian.Uint32(p[5:9])
	ch, ok := w.client.getChannel(id)
	if !ok {
		return len(p), nil
	}

	binary.BigEndian.PutUint32(w.data[:4], id)
	binary.BigEndian.PutUint32(w.data[4:8], sshFxOk)
	typ := sshFxpStatus
	if p[4] == sshFxpRead {
		typ = sshFxpData
		binary.BigEndian.PutUint32(w.data[4:8], 1)
		w.data[8] = 0x5a
	}

	ch <- result{typ: fxp(typ), data: w.data[:]}
	return len(p), nil
}

func (*transferReplyWriter) Close() error { return nil }

func (*packetCapture) Close() error { return nil }

func newAllocationClient() (*Client, *allocationReplyWriter) {
	c := &Client{inflight: make(map[uint32]chan<- result), closed: make(chan struct{}), resPool: newResChanPool(1)}
	w := &allocationReplyWriter{client: &c.clientConn, reply: true}
	c.WriteCloser = w
	return c, w
}

func BenchmarkClientRequestChannel(b *testing.B) {
	c, _ := newAllocationClient()
	p := &allocationPacket{data: [9]byte{0, 0, 0, 0, sshFxpStat, 0, 0, 0, 1}}
	b.ReportAllocs()
	for b.Loop() {
		if _, _, err := c.sendPacket(context.Background(), nil, p); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkOrderedPacketsSort(b *testing.B) {
	packets := make([]orderedResponse, 32)
	for i := range packets {
		packets[i] = orderedResponse{orderid: uint32(32 - i)}
	}

	b.ReportAllocs()
	for b.Loop() {
		slices.SortFunc(packets, compareResponseOrder)
		packets[0], packets[31] = packets[31], packets[0]
	}
}

func BenchmarkConnReceive(b *testing.B) {
	data := []byte{0, 0, 0, 5, sshFxpStatus, 0, 0, 0, 1}
	r := bytes.NewReader(data)
	c := &conn{Reader: r}
	b.ReportAllocs()
	for b.Loop() {
		r.Reset(data)
		if _, _, err := c.recvPacket(0); err != nil {
			b.Fatal(err)
		}
	}
}

func TestRequestChannelCancellationOwnership(t *testing.T) {
	c, w := newAllocationClient()
	w.reply = false
	p := &allocationPacket{data: [9]byte{0, 0, 0, 0, sshFxpStat, 0, 0, 0, 1}}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, _, err := c.sendPacket(ctx, nil, p); err != context.Canceled {
		t.Fatalf("got %v", err)
	}

	w.pending[0] <- result{err: io.ErrUnexpectedEOF}
	w.reply = true
	if _, _, err := c.sendPacket(context.Background(), nil, p); err != nil {
		t.Fatalf("late response leaked into next request: %v", err)
	}
}

func TestSynchronousRequestChannelReuse(t *testing.T) {
	c, _ := newAllocationClient()
	p := &allocationPacket{data: [9]byte{0, 0, 0, 0, sshFxpStat, 0, 0, 0, 1}}
	if allocs := testing.AllocsPerRun(1000, func() {
		if _, _, err := c.sendPacket(context.Background(), nil, p); err != nil {
			t.Fatal(err)
		}
	}); allocs != 0 {
		t.Fatalf("got %g allocations, want zero", allocs)
	}

	pooled := c.resPool.Get()
	c.resPool.Put(pooled)
	caller := make(chan result, 1)
	if _, _, err := c.sendPacket(context.Background(), caller, p); err != nil {
		t.Fatal(err)
	}

	if got := c.resPool.Get(); got != pooled {
		t.Fatal("caller-owned channel replaced pooled channel")
	}
}

func TestConnReceivePayloadOwnership(t *testing.T) {
	r := bytes.NewReader([]byte{0, 0, 0, 5, sshFxpStatus, 1, 2, 3, 4, 0, 0, 0, 5, sshFxpStatus, 5, 6, 7, 8})
	c := &conn{Reader: r}
	_, first, err := c.recvPacket(0)
	if err != nil {
		t.Fatal(err)
	}

	_, second, err := c.recvPacket(0)
	if err != nil {
		t.Fatal(err)
	}

	clear(second)
	if !bytes.Equal(first, []byte{1, 2, 3, 4}) {
		t.Fatalf("earlier packet changed: %x", first)
	}
}

func TestOrderedPacketsSortNoAllocations(t *testing.T) {
	packets := []orderedResponse{{orderid: ^uint32(0)}, {orderid: 1}, {orderid: 0}}
	if allocs := testing.AllocsPerRun(1000, func() {
		packets[0], packets[2] = packets[2], packets[0]
		slices.SortFunc(packets, compareResponseOrder)
	}); allocs != 0 {
		t.Fatalf("got %g allocations, want zero", allocs)
	}

	for i, id := range []uint32{0, 1, ^uint32(0)} {
		if packets[i].orderID() != id {
			t.Fatalf("position %d: got %d, want %d", i, packets[i].orderID(), id)
		}
	}
}

func TestConnTransferPacketWireCompatibility(t *testing.T) {
	wireString := func(s string) []byte {
		return append(binary.BigEndian.AppendUint32(nil, uint32(len(s))), s...)
	}

	var got packetCapture
	c := &conn{WriteCloser: &got}
	for _, handle := range []string{"", "file", strings.Repeat("x", 1024)} {
		for _, tc := range []struct {
			packet encoding.BinaryMarshaler
			body   []byte
			id     uint32
			typ    byte
		}{
			{
				packet: &sshFxpReadPacket{ID: 42, Handle: handle, Offset: 1 << 40, Len: 17},
				body:   binary.BigEndian.AppendUint32(binary.BigEndian.AppendUint64(wireString(handle), 1<<40), 17),
				id:     42, typ: sshFxpRead,
			},
			{
				packet: &sshFxpWritePacket{ID: 43, Handle: handle, Offset: 1 << 41, Length: 3, Data: []byte("abc")},
				body:   append(binary.BigEndian.AppendUint64(wireString(handle), 1<<41), wireString("abc")...),
				id:     43, typ: sshFxpWrite,
			},
			{
				packet: &sshFxpDataPacket{ID: 44, Length: 3, Data: []byte("def")},
				body:   wireString("def"),
				id:     44, typ: sshFxpData,
			},
			{
				packet: &sshFxpStatusPacket{ID: 45, StatusError: StatusError{Code: sshFxFailure, msg: handle, lang: "en"}},
				body:   append(append(binary.BigEndian.AppendUint32(nil, sshFxFailure), wireString(handle)...), wireString("en")...),
				id:     45, typ: sshFxpStatus,
			},
		} {
			want := binary.BigEndian.AppendUint32(nil, uint32(5+len(tc.body)))
			want = append(want, tc.typ)
			want = binary.BigEndian.AppendUint32(want, tc.id)
			want = append(want, tc.body...)

			got.Reset()
			if err := c.sendPacket(tc.packet); err != nil {
				t.Fatal(err)
			}

			if !bytes.Equal(got.Bytes(), want) {
				t.Fatalf("%T with %d-byte handle: got %x, want %x", tc.packet, len(handle), got.Bytes(), want)
			}
		}
	}
}

func TestConnTransferPacketSendNoAllocations(t *testing.T) {
	for _, packet := range []encoding.BinaryMarshaler{
		&sshFxpReadPacket{ID: 1, Handle: "file", Len: 1},
		&sshFxpWritePacket{ID: 1, Handle: "file", Length: 1, Data: []byte("w")},
		&sshFxpDataPacket{ID: 1, Length: 1, Data: []byte("r")},
		&sshFxpStatusPacket{ID: 1},
	} {
		var capture packetCapture
		c := &conn{WriteCloser: &capture}
		if allocs := testing.AllocsPerRun(1000, func() {
			capture.Reset()
			if err := c.sendPacket(packet); err != nil {
				t.Fatal(err)
			}
		}); allocs != 0 {
			t.Errorf("%T: got %g allocations, want zero", packet, allocs)
		}
	}
}

func TestPacketManagerQueueNoAllocations(t *testing.T) {
	s := &packetManager{
		working:   &sync.WaitGroup{},
		requests:  make(chan orderedRequest, 1),
		responses: make(chan orderedResponse, 1),
	}
	in := orderedRequest{requestPacket: &sshFxpReadPacket{ID: 1}, orderid: 1}
	out := orderedResponse{responsePacket: &sshFxpDataPacket{ID: 1}, orderid: 1}
	if allocs := testing.AllocsPerRun(1000, func() {
		s.incomingPacket(in)
		<-s.requests
		s.readyPacket(out)
		<-s.responses
	}); allocs != 0 {
		t.Fatalf("got %g allocations, want zero", allocs)
	}
}

func newTransferBenchmarkFile() *File {
	c, _ := newAllocationClient()
	c.WriteCloser = &transferReplyWriter{client: &c.clientConn}
	c.readPackets = make(packetPool[sshFxpReadPacket], 1)
	c.writePackets = make(packetPool[sshFxpWritePacket], 1)
	return &File{c: c, handle: "file"}
}

func TestClientTransferChunkNoAllocations(t *testing.T) {
	f := newTransferBenchmarkFile()
	buf := make([]byte, 1)
	if allocs := testing.AllocsPerRun(1000, func() {
		if n, err := f.readChunkAt(nil, buf, 0); n != 1 || err != nil || buf[0] != 0x5a {
			t.Fatalf("read: n=%d, err=%v, data=%x", n, err, buf)
		}

		if n, err := f.writeChunkAt(nil, buf, 0); n != 1 || err != nil {
			t.Fatalf("write: n=%d, err=%v", n, err)
		}
	}); allocs != 0 {
		t.Fatalf("got %g allocations, want zero", allocs)
	}
}

func BenchmarkClientTransferChunk(b *testing.B) {
	b.Run("Read", func(b *testing.B) {
		f := newTransferBenchmarkFile()
		buf := make([]byte, 1)
		b.ReportAllocs()
		for b.Loop() {
			if n, err := f.readChunkAt(nil, buf, 0); n != 1 || err != nil || buf[0] != 0x5a {
				b.Fatalf("got n=%d, err=%v, data=%x", n, err, buf)
			}
		}
	})
	b.Run("Write", func(b *testing.B) {
		f := newTransferBenchmarkFile()
		buf := []byte("w")
		b.ReportAllocs()
		for b.Loop() {
			if n, err := f.writeChunkAt(nil, buf, 0); n != 1 || err != nil {
				b.Fatalf("got n=%d, err=%v", n, err)
			}
		}
	})
}
