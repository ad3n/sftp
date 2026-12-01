package sftp

import (
	"context"
	"encoding"
	"fmt"
	"io"
	"sync"
)

type (
	conn struct {
		io.Reader
		io.WriteCloser

		closeErr error
		alloc    *allocator

		recvHeader [4]byte
		sendHeader [64]byte
		closeOnce  sync.Once
		sync.Mutex
	}

	clientConn struct {
		err error

		wait func() error

		resPool  resChanPool
		inflight map[uint32]chan<- result

		closed chan struct{}
		conn
		wg sync.WaitGroup

		sync.Mutex
	}

	result struct {
		err  error
		data []byte
		typ  fxp
	}

	idmarshaler interface {
		id() uint32
		encoding.BinaryMarshaler
	}

	serverConn struct {
		conn
	}
)

func (c *conn) recvPacket(orderID uint32) (fxp, []byte, error) {
	return recvPacketWithHeader(c, c.alloc, orderID, c.recvHeader[:])
}

func (c *conn) sendPacket(m encoding.BinaryMarshaler) error {
	c.Lock()
	defer c.Unlock()

	if p, ok := m.(packetAppender); ok {
		header, payload := p.appendPacket(c.sendHeader[:4])
		return writePacket(c, header, payload)
	}

	return sendPacket(c, m)
}

func (c *conn) Close() error {
	c.Lock()
	defer c.Unlock()

	c.closeOnce.Do(func() {
		c.closeErr = c.WriteCloser.Close()
	})
	return c.closeErr
}

func (c *clientConn) Wait() error {
	<-c.closed

	if c.wait == nil {
		return c.err
	}

	if err := c.wait(); err != nil {
		if err.Error() == "ssh: session not started" {
			return c.err
		}

		return err
	}

	return c.err
}

func (c *clientConn) Close() error {
	defer c.wg.Wait()

	return c.conn.Close()
}

func (c *clientConn) recv() error {
	defer c.conn.Close()

	for {
		typ, data, err := c.recvPacket(0)
		if err != nil {
			return err
		}

		sid, _, err := unmarshalUint32Safe(data)
		if err != nil {
			return err
		}

		ch, ok := c.getChannel(sid)
		if !ok {
			return fmt.Errorf("sid not found: %d", sid)
		}

		ch <- result{typ: typ, data: data}
	}
}

func (c *clientConn) putChannel(ch chan<- result, sid uint32) bool {
	c.Lock()
	defer c.Unlock()

	select {
	case <-c.closed:

		ch <- result{err: connectionLostError(c.err)}
		return false
	default:
	}

	c.inflight[sid] = ch
	return true
}

func (c *clientConn) getChannel(sid uint32) (chan<- result, bool) {
	c.Lock()
	defer c.Unlock()

	ch, ok := c.inflight[sid]
	delete(c.inflight, sid)

	return ch, ok
}

func (c *clientConn) sendPacket(ctx context.Context, ch chan result, p idmarshaler) (fxp, []byte, error) {
	pooled := cap(ch) < 1
	if pooled {
		ch = c.resPool.Get()
	}

	c.dispatchRequest(ch, p)

	select {
	case <-ctx.Done():
		return 0, nil, ctx.Err()
	case s := <-ch:
		if pooled {
			c.resPool.Put(ch)
		}

		return s.typ, s.data, s.err
	}
}

func (c *clientConn) dispatchRequest(ch chan<- result, p idmarshaler) {
	sid := p.id()

	if !c.putChannel(ch, sid) {
		return
	}

	if err := c.conn.sendPacket(p); err != nil {
		if ch, ok := c.getChannel(sid); ok {
			ch <- result{err: err}
		}
	}
}

func (c *clientConn) broadcastErr(err error) {
	c.Lock()
	defer c.Unlock()

	select {
	case <-c.closed:
		return
	default:
	}

	bcastRes := result{err: connectionLostError(err)}
	for sid, ch := range c.inflight {
		ch <- bcastRes

		c.inflight[sid] = make(chan<- result, 1)
	}

	c.err = err
	close(c.closed)
}

func connectionLostError(err error) error {
	if err == nil {
		return ErrSSHFxConnectionLost
	}

	return fmt.Errorf("%w: %w", ErrSSHFxConnectionLost, err)
}

func (s *serverConn) sendError(id uint32, err error) error {
	return s.sendPacket(statusFromError(id, err))
}
