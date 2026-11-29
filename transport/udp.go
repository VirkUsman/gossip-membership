// Package transport carries swim datagrams over UDP and full-state syncs over
// TCP, both on the same port number.
package transport

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"net"
	"net/netip"
	"sync"
	"time"
)

// maxFrame bounds a TCP sync frame, so a bad peer cannot make us allocate
// without limit.
const maxFrame = 8 << 20

// Handler receives what the transport reads. *swim.Node implements it.
type Handler interface {
	HandlePacket(data []byte)
	HandleSync(req []byte) []byte
}

// UDP is a swim.Transport over a UDP socket plus a TCP listener.
type UDP struct {
	addr string
	udp  *net.UDPConn
	tcp  net.Listener

	mu       sync.Mutex
	resolved map[string]netip.AddrPort
	closed   bool
	wg       sync.WaitGroup
}

// Listen binds UDP and TCP on bind ("host:port"). Port 0 picks a free port
// that is free for both protocols.
func Listen(bind string) (*UDP, error) {
	host, port, err := net.SplitHostPort(bind)
	if err != nil {
		return nil, fmt.Errorf("transport: bind %q: %w", bind, err)
	}
	attempts := 1
	if port == "0" {
		attempts = 25
	}
	var lastErr error
	for i := 0; i < attempts; i++ {
		tcp, err := net.Listen("tcp", net.JoinHostPort(host, port))
		if err != nil {
			lastErr = err
			continue
		}
		udpAddr, err := net.ResolveUDPAddr("udp", tcp.Addr().String())
		if err != nil {
			_ = tcp.Close()
			return nil, err
		}
		udp, err := net.ListenUDP("udp", udpAddr)
		if err != nil {
			_ = tcp.Close()
			lastErr = err
			continue
		}
		return &UDP{
			addr:     tcp.Addr().String(),
			udp:      udp,
			tcp:      tcp,
			resolved: map[string]netip.AddrPort{},
		}, nil
	}
	return nil, fmt.Errorf("transport: listen %s: %w", bind, lastErr)
}

// Addr is the address peers should use; it is the node's identity.
func (u *UDP) Addr() string { return u.addr }

// Start launches the read loops. It returns immediately.
func (u *UDP) Start(h Handler) {
	u.wg.Add(2)
	go u.readUDP(h)
	go u.acceptTCP(h)
}

func (u *UDP) readUDP(h Handler) {
	defer u.wg.Done()
	buf := make([]byte, 65536)
	for {
		n, _, err := u.udp.ReadFromUDPAddrPort(buf)
		if err != nil {
			if u.isClosed() {
				return
			}
			continue
		}
		h.HandlePacket(append([]byte(nil), buf[:n]...))
	}
}

func (u *UDP) acceptTCP(h Handler) {
	defer u.wg.Done()
	for {
		c, err := u.tcp.Accept()
		if err != nil {
			if u.isClosed() {
				return
			}
			continue
		}
		u.wg.Add(1)
		go func() {
			defer u.wg.Done()
			defer c.Close()
			_ = c.SetDeadline(time.Now().Add(10 * time.Second))
			req, err := readFrame(c)
			if err != nil {
				return
			}
			resp := h.HandleSync(req)
			if resp == nil {
				return
			}
			_ = writeFrame(c, resp)
		}()
	}
}

func (u *UDP) isClosed() bool {
	u.mu.Lock()
	defer u.mu.Unlock()
	return u.closed
}

func (u *UDP) resolve(to string) (netip.AddrPort, error) {
	u.mu.Lock()
	ap, ok := u.resolved[to]
	u.mu.Unlock()
	if ok {
		return ap, nil
	}
	ap, err := netip.ParseAddrPort(to)
	if err != nil {
		ua, rerr := net.ResolveUDPAddr("udp", to)
		if rerr != nil {
			return netip.AddrPort{}, rerr
		}
		ap = ua.AddrPort()
	}
	u.mu.Lock()
	u.resolved[to] = ap
	u.mu.Unlock()
	return ap, nil
}

// Send writes one datagram. It does not wait for anything.
func (u *UDP) Send(to string, pkt []byte) error {
	ap, err := u.resolve(to)
	if err != nil {
		return err
	}
	_, err = u.udp.WriteToUDPAddrPort(pkt, ap)
	return err
}

// Sync dials the peer's TCP port, sends req as one frame and returns the
// answering frame.
func (u *UDP) Sync(ctx context.Context, to string, req []byte) ([]byte, error) {
	var d net.Dialer
	c, err := d.DialContext(ctx, "tcp", to)
	if err != nil {
		return nil, err
	}
	defer c.Close()
	if dl, ok := ctx.Deadline(); ok {
		_ = c.SetDeadline(dl)
	} else {
		_ = c.SetDeadline(time.Now().Add(10 * time.Second))
	}
	if err := writeFrame(c, req); err != nil {
		return nil, err
	}
	return readFrame(c)
}

// Close stops both listeners and waits for the loops to end.
func (u *UDP) Close() error {
	u.mu.Lock()
	if u.closed {
		u.mu.Unlock()
		return nil
	}
	u.closed = true
	u.mu.Unlock()
	e1 := u.udp.Close()
	e2 := u.tcp.Close()
	u.wg.Wait()
	return errors.Join(e1, e2)
}

func writeFrame(w io.Writer, b []byte) error {
	var hdr [4]byte
	binary.BigEndian.PutUint32(hdr[:], uint32(len(b)))
	if _, err := w.Write(hdr[:]); err != nil {
		return err
	}
	_, err := w.Write(b)
	return err
}

func readFrame(r io.Reader) ([]byte, error) {
	var hdr [4]byte
	if _, err := io.ReadFull(r, hdr[:]); err != nil {
		return nil, err
	}
	n := binary.BigEndian.Uint32(hdr[:])
	if n > maxFrame {
		return nil, fmt.Errorf("transport: frame of %d bytes exceeds limit", n)
	}
	buf := make([]byte, n)
	if _, err := io.ReadFull(r, buf); err != nil {
		return nil, err
	}
	return buf, nil
}
