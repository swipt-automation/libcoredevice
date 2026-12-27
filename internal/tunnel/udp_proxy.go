package tunnel

import (
	"bufio"
	"context"
	"encoding/binary"
	"errors"
	"io"
	"math"
	"net"
	"net/netip"
	"time"

	E "github.com/sagernet/sing/common/exceptions"
	N "github.com/sagernet/sing/common/network"
)

const (
	sendHeaderSize    = 4
	receiveHeaderSize = 12
	udpWriteTimeout   = 5 * time.Second
)

func NewRemoteUDP(conn net.Conn, port uint16, peer netip.Addr, options N.ReadWaitOptions) *UDPConn {
	return &UDPConn{
		remote:  conn,
		peer:    peer.Unmap(),
		port:    port,
		options: options,
		queue:   newDatagramQueue(),
	}
}

func ReceiveUDP(c *UDPConn, finish func(io.Reader) error) (err error) {
	defer func() {
		if err != nil {
			c.queue.close(err)
		}
		c.Close()
	}()
	reader := bufio.NewReaderSize(c.remote, 64<<10)
	var header [receiveHeaderSize]byte
	for {
		if _, err = io.ReadFull(reader, header[:]); err != nil {
			return err
		}
		if finish != nil && header == [receiveHeaderSize]byte{} {
			return finish(reader)
		}
		size := int(binary.BigEndian.Uint16(header[:]))
		port := binary.BigEndian.Uint16(header[2:])
		arrived := time.Unix(0, int64(binary.BigEndian.Uint64(header[4:])))
		buffer := c.options.NewBufferSize(size)
		_, err = io.ReadFull(reader, buffer.Extend(size))
		if err != nil {
			buffer.Release()
			return err
		}
		c.options.PostReturn(buffer)
		c.queue.push(Datagram{Buffer: buffer, Source: netip.AddrPortFrom(c.peer, port), Arrived: arrived})
	}
}

func sameAddr(a, b netip.Addr) bool {
	a, b = a.Unmap(), b.Unmap()
	if a == b {
		return true
	}
	return (a.Zone() == "" || b.Zone() == "") && a.WithZone("") == b.WithZone("")
}

func (c *UDPConn) sendPacket(payload []byte, address netip.AddrPort) (int, error) {
	if !sameAddr(address.Addr(), c.peer) || address.Port() == 0 {
		return 0, E.New("invalid device UDP endpoint: ", address)
	}
	if len(payload) > math.MaxUint16-udpHeaderLength {
		return 0, E.New("UDP payload too large: ", len(payload))
	}
	frame := make([]byte, sendHeaderSize+len(payload))
	binary.BigEndian.PutUint16(frame, uint16(len(payload)))
	binary.BigEndian.PutUint16(frame[2:], address.Port())
	copy(frame[sendHeaderSize:], payload)
	c.sendAccess.Lock()
	defer c.sendAccess.Unlock()
	_ = c.remote.SetWriteDeadline(time.Now().Add(udpWriteTimeout))
	if _, err := c.remote.Write(frame); err != nil {
		_ = c.Close()
		return 0, err
	}
	return len(payload), nil
}

func StopUDP(c *UDPConn, deadline time.Time) error {
	c.sendAccess.Lock()
	defer c.sendAccess.Unlock()
	_ = c.remote.SetDeadline(deadline)
	_, err := c.remote.Write(make([]byte, sendHeaderSize))
	if err != nil {
		_ = c.Close()
	}
	return err
}

func FinishUDP(conn net.Conn) error {
	_ = conn.SetWriteDeadline(time.Now().Add(udpWriteTimeout))
	_, err := conn.Write(make([]byte, receiveHeaderSize))
	return err
}

func (c *UDPConn) Relay(ctx context.Context, conn net.Conn) error {
	return RelayUDP(ctx, conn, c, c.peer, func(payload []byte, port uint16) error {
		_, err := c.WriteTo(payload, netip.AddrPortFrom(c.peer, port))
		return err
	})
}

func RelayUDP(ctx context.Context, conn net.Conn, udp *UDPConn, peer netip.Addr, send func([]byte, uint16) error) error {
	stop := context.AfterFunc(ctx, func() { conn.Close() })
	defer stop()
	ctx, cancel := context.WithCancel(ctx)
	written := make(chan error, 1)
	go func() {
		err := udp.writePackets(ctx, conn, peer)
		if ctx.Err() == nil {
			conn.Close()
		}
		written <- err
	}()
	err := readPackets(conn, send)
	cancel()
	if err != nil {
		conn.Close()
	}
	writeErr := <-written
	if err != nil {
		return err
	}
	if !errors.Is(writeErr, context.Canceled) {
		return writeErr
	}
	return nil
}

func readPackets(conn net.Conn, send func([]byte, uint16) error) error {
	reader := bufio.NewReader(conn)
	var header [sendHeaderSize]byte
	payload := make([]byte, math.MaxUint16)
	for {
		if _, err := io.ReadFull(reader, header[:]); err != nil {
			return err
		}
		size := binary.BigEndian.Uint16(header[:])
		port := binary.BigEndian.Uint16(header[2:])
		if port == 0 && size == 0 {
			return nil
		}
		if port == 0 || size > math.MaxUint16-udpHeaderLength {
			return E.New("invalid UDP datagram")
		}
		if _, err := io.ReadFull(reader, payload[:size]); err != nil {
			return err
		}
		if err := send(payload[:size], port); err != nil {
			return err
		}
	}
}

func (c *UDPConn) writePackets(ctx context.Context, conn net.Conn, peer netip.Addr) error {
	packets := make([]Datagram, batchSize)
	var data []byte
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		n, err := c.ReadBatch(ctx, packets)
		if err != nil {
			return err
		}
		for _, packet := range packets[:n] {
			if sameAddr(packet.Source.Addr(), peer) {
				data = binary.BigEndian.AppendUint16(data, uint16(packet.Buffer.Len()))
				data = binary.BigEndian.AppendUint16(data, packet.Source.Port())
				data = binary.BigEndian.AppendUint64(data, uint64(packet.Arrived.UnixNano()))
				data = append(data, packet.Buffer.Bytes()...)
			}
			packet.Buffer.Release()
		}
		if len(data) == 0 {
			continue
		}
		_ = conn.SetWriteDeadline(time.Now().Add(udpWriteTimeout))
		if _, err := conn.Write(data); err != nil {
			return err
		}
		data = data[:0]
	}
}
