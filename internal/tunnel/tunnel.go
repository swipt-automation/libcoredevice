package tunnel

import (
	"bufio"
	"context"
	"encoding/binary"
	"encoding/json"
	"io"
	"net"
	"net/netip"
	"strconv"
	"sync"
	"time"

	tun "github.com/sagernet/sing-tun"
	"github.com/sagernet/sing/common/buf"
	E "github.com/sagernet/sing/common/exceptions"
	"github.com/sagernet/sing/common/logger"
	M "github.com/sagernet/sing/common/metadata"
)

// idevice sends CDTunnel JSON after this magic and a big-endian uint16
// length (idevice 3854a5d, idevice/src/tunnel.rs:14, 47-71).
const magic = "CDTunnel"

// idevice requests MTU 16000; go-ios requests 1280
// (idevice 3854a5d, idevice/src/tunnel.rs:16;
// go-ios ca2c56d, ios/tunnel/tunnel.go:266-270).
const DefaultMTU = 16000

// A vphone guest stops acknowledging a transfer over a tunnel of DefaultMTU
// (vphone-cli 2.15.2, iOS 27.0.1 24A446).
const GuestMTU = 1280

const ipv6HeaderLength = 40

type Parameters struct {
	ClientAddress netip.Addr
	MTU           int
	ServerAddress netip.Addr
	ServerRSDPort uint16
}

type handshakeResponse struct {
	ClientParameters struct {
		Address string `json:"address"`
		MTU     int    `json:"mtu"`
	} `json:"clientParameters"`
	ServerAddress string `json:"serverAddress"`
	ServerRSDPort uint16 `json:"serverRSDPort"`
}

func handshake(conn net.Conn, reader *bufio.Reader, mtu int) (*Parameters, error) {
	request, err := json.Marshal(map[string]any{"type": "clientHandshakeRequest", "mtu": mtu})
	if err != nil {
		return nil, err
	}
	frame := append([]byte(magic), 0, 0)
	binary.BigEndian.PutUint16(frame[len(magic):], uint16(len(request)))
	_, err = conn.Write(append(frame, request...))
	if err != nil {
		return nil, E.Cause(err, "send CDTunnel request")
	}
	header := make([]byte, len(magic)+2)
	_, err = io.ReadFull(reader, header)
	if err != nil {
		return nil, E.Cause(err, "read CDTunnel response")
	}
	if string(header[:len(magic)]) != magic {
		return nil, E.New("CDTunnel: bad magic ", strconv.Quote(string(header[:len(magic)])))
	}
	body := make([]byte, binary.BigEndian.Uint16(header[len(magic):]))
	_, err = io.ReadFull(reader, body)
	if err != nil {
		return nil, E.Cause(err, "read CDTunnel response")
	}
	return parseResponse(body)
}

func parseResponse(body []byte) (*Parameters, error) {
	var response handshakeResponse
	err := json.Unmarshal(body, &response)
	if err != nil {
		return nil, E.Cause(err, "parse CDTunnel response ", string(body))
	}
	clientAddress, err := netip.ParseAddr(response.ClientParameters.Address)
	if err != nil {
		return nil, E.Cause(err, "parse CDTunnel client address")
	}
	serverAddress, err := netip.ParseAddr(response.ServerAddress)
	if err != nil {
		return nil, E.Cause(err, "parse CDTunnel server address")
	}
	parameters := &Parameters{
		ClientAddress: clientAddress,
		MTU:           response.ClientParameters.MTU,
		ServerAddress: serverAddress,
		ServerRSDPort: response.ServerRSDPort,
	}
	if parameters.MTU <= ipv6HeaderLength || parameters.MTU > 65535 {
		parameters.MTU = 1280
	}
	return parameters, nil
}

const (
	batchSize = 64
	maxWrite  = 256 << 10
)

type Tunnel struct {
	direct        bool
	closer        io.Closer
	addrAccess    sync.Mutex
	localAddr     netip.AddrPort
	remoteAddr    netip.AddrPort
	conn          net.Conn
	reader        *bufio.Reader
	parameters    *Parameters
	clientAddress [16]byte
	logger        logger.ContextLogger
	device        *tun.MemoryTun
	stack         *tun.Go
	udpAccess     sync.RWMutex
	udpConns      map[uint16]*UDPConn
	// sing-tun calls the Outbound callback serially from one goroutine
	// (sing-tun v0.9.7-0.20261224151349-44768507daec, tun_memory.go:70-76;
	// tun_memory_queue.go:28-40, 138-153).
	writeBuffer []byte
	done        chan struct{}
	closeOnce   sync.Once
	err         error
}

func OpenDirect(address netip.Addr, rsdPort uint16, closer io.Closer, logger logger.ContextLogger) *Tunnel {
	return &Tunnel{
		direct:     true,
		closer:     closer,
		localAddr:  netip.AddrPortFrom(address, 0),
		remoteAddr: netip.AddrPortFrom(address, rsdPort),
		parameters: &Parameters{
			ClientAddress: address,
			ServerAddress: address,
			ServerRSDPort: rsdPort,
			MTU:           DefaultMTU,
		},
		logger:   logger,
		udpConns: make(map[uint16]*UDPConn),
		done:     make(chan struct{}),
	}
}

func Open(ctx context.Context, conn net.Conn, mtu int, logger logger.ContextLogger) (*Tunnel, error) {
	if err := ctx.Err(); err != nil {
		conn.Close()
		return nil, err
	}
	reader := bufio.NewReaderSize(conn, 128<<10)
	stopAfter := context.AfterFunc(ctx, func() { conn.Close() })
	parameters, err := handshake(conn, reader, mtu)
	if !stopAfter() || ctx.Err() != nil {
		err = ctx.Err()
	}
	if err != nil {
		conn.Close()
		return nil, err
	}
	logger.Debug("tunnel client ", parameters.ClientAddress, ", server ", parameters.ServerAddress,
		", RSD port ", parameters.ServerRSDPort, ", MTU ", parameters.MTU)
	return start(conn, reader, parameters, logger)
}

func start(conn net.Conn, reader *bufio.Reader, parameters *Parameters, logger logger.ContextLogger) (*Tunnel, error) {
	t := &Tunnel{
		conn:          conn,
		reader:        reader,
		parameters:    parameters,
		clientAddress: parameters.ClientAddress.As16(),
		logger:        logger,
		udpConns:      make(map[uint16]*UDPConn),
		done:          make(chan struct{}),
	}
	t.device = tun.NewMemoryTun(tun.MemoryTunOptions{
		MTU:       parameters.MTU,
		BatchSize: batchSize,
		Outbound:  t.writePackets,
	})
	var err error
	t.stack, err = tun.NewGo(tun.StackOptions{
		Context:    context.Background(),
		Tun:        t.device,
		TunOptions: tun.Options{MTU: uint32(parameters.MTU)},
		Logger:     logger,
	})
	if err == nil {
		err = t.stack.Start()
	}
	if err != nil {
		t.device.Close()
		conn.Close()
		return nil, E.Cause(err, "start network stack")
	}
	go t.readLoop()
	return t, nil
}

func (t *Tunnel) Parameters() *Parameters {
	return t.parameters
}

func (t *Tunnel) Direct() bool {
	return t.direct
}

func (t *Tunnel) LocalAddr() netip.AddrPort {
	if t.direct {
		t.addrAccess.Lock()
		defer t.addrAccess.Unlock()
		return t.localAddr
	}
	return addrPortFromNet(t.conn.LocalAddr())
}

func (t *Tunnel) RemoteAddr() netip.AddrPort {
	if t.direct {
		return t.remoteAddr
	}
	return addrPortFromNet(t.conn.RemoteAddr())
}

func addrPortFromNet(addr net.Addr) netip.AddrPort {
	switch addr := addr.(type) {
	case *net.TCPAddr:
		if addr != nil {
			return addr.AddrPort()
		}
	case *net.UDPAddr:
		if addr != nil {
			return addr.AddrPort()
		}
	}
	return M.AddrPortFromNet(addr)
}

// sing-tun waits for its outbound callback; a full data queue returns
// errGoTransmitBlocked (sing-tun v0.9.7-0.20261224151349-44768507daec,
// tun_memory_queue.go:138-153, 225-226).
func (t *Tunnel) writePackets(packets []*buf.Buffer) {
	defer buf.ReleaseMulti(packets)
	data := t.writeBuffer[:0]
	for _, packet := range packets {
		if len(data) > 0 && len(data)+packet.Len() > maxWrite {
			if !t.write(data) {
				return
			}
			data = data[:0]
		}
		data = append(data, packet.Bytes()...)
	}
	if len(data) > 0 {
		t.write(data)
	}
	if cap(data) <= 2*maxWrite {
		t.writeBuffer = data[:0]
	}
}

func (t *Tunnel) write(data []byte) bool {
	_, err := t.conn.Write(data)
	if err != nil {
		t.fail(E.Cause(err, "write to tunnel"))
		return false
	}
	return true
}

func (t *Tunnel) readLoop() {
	packets := make([]*buf.Buffer, 0, batchSize)
	for {
		packet, err := t.peekPacket()
		if err != nil {
			buf.ReleaseMulti(packets)
			t.fail(E.Cause(err, "read from tunnel"))
			return
		}
		if !t.deliverDirect(packet) {
			buffer := buf.NewSize(len(packet))
			buffer.Write(packet)
			packets = append(packets, buffer)
		}
		t.reader.Discard(len(packet))
		if len(packets) == 0 || len(packets) < batchSize && t.hasPacket() {
			continue
		}
		err = t.deliver(packets)
		if err != nil {
			t.fail(err)
			return
		}
		packets = packets[:0]
	}
}

func (t *Tunnel) peekPacket() ([]byte, error) {
	header, err := t.reader.Peek(ipv6HeaderLength)
	if err != nil {
		return nil, err
	}
	if header[0]>>4 != 6 {
		return nil, E.New("not an IPv6 packet (version ", header[0]>>4, ")")
	}
	return t.reader.Peek(packetLength(header))
}

func (t *Tunnel) hasPacket() bool {
	if t.reader.Buffered() < ipv6HeaderLength {
		return false
	}
	header, _ := t.reader.Peek(ipv6HeaderLength)
	return t.reader.Buffered() >= packetLength(header)
}

func packetLength(header []byte) int {
	return ipv6HeaderLength + int(binary.BigEndian.Uint16(header[4:]))
}

// sing-tun MemoryTun.WaitWriteBuffers returns nil when the stack detaches
// before the TUN closes (sing-tun v0.9.7-0.20261224151349-44768507daec,
// tun_memory.go:124-127, 150-153; stack_go_io_memory.go:251-263).
func (t *Tunnel) deliver(packets []*buf.Buffer) error {
	err := t.device.WaitWriteBuffers(packets)
	if err != nil {
		return err
	}
	select {
	case <-t.done:
		return net.ErrClosed
	default:
		return nil
	}
}

func (t *Tunnel) fail(err error) {
	t.closeOnce.Do(func() {
		t.logger.Debug("tunnel closed: ", err)
		t.err = err
		close(t.done)
		t.closeUDP(err)
		if t.conn != nil {
			t.conn.Close()
		}
		if t.stack != nil {
			t.stack.Close()
		}
		if t.device != nil {
			t.device.Close()
		}
		if t.closer != nil {
			_ = t.closer.Close()
		}
	})
}

func (t *Tunnel) DialTCP(ctx context.Context, port uint16) (net.Conn, error) {
	if t.direct {
		var dialer net.Dialer
		conn, err := dialer.DialContext(ctx, "tcp", netip.AddrPortFrom(t.parameters.ServerAddress, port).String())
		if err != nil {
			return nil, err
		}
		if port == t.parameters.ServerRSDPort {
			t.addrAccess.Lock()
			if t.localAddr.Port() == 0 {
				t.localAddr = addrPortFromNet(conn.LocalAddr())
			}
			t.addrAccess.Unlock()
		}
		return conn, nil
	}
	conn, err := t.stack.DialTCP(ctx, t.parameters.ClientAddress, netip.AddrPortFrom(t.parameters.ServerAddress, port))
	if err != nil {
		return nil, err
	}
	_ = conn.SetKeepAliveConfig(net.KeepAliveConfig{
		Enable:   true,
		Idle:     30 * time.Second,
		Interval: 5 * time.Second,
		Count:    3,
	})
	return conn, nil
}

func (t *Tunnel) Done() <-chan struct{} {
	return t.done
}

func (t *Tunnel) Err() error {
	select {
	case <-t.done:
		return t.err
	default:
		return nil
	}
}

func (t *Tunnel) Close() error {
	t.fail(net.ErrClosed)
	return nil
}
