package debugserver

import (
	"bufio"
	"bytes"
	"context"
	"fmt"
	"math/bits"
	"net"
	"strconv"
	"strings"
	"sync"
	"time"

	E "github.com/sagernet/sing/common/exceptions"
	"github.com/swipt-automation/libcoredevice"
	"github.com/swipt-automation/libcoredevice/apps"
)

// pymobiledevice3 reaches debugserver through this service without an RSD
// checkin (pymobiledevice3 11.50.3, pymobiledevice3/cli/developer/debugserver.py:31,
// pymobiledevice3/remote/remote_service_discovery.py:370-381).
const Service = "com.apple.internal.dt.remote.debugproxy"

const replyTimeout = 3 * time.Second

var ErrProcessExited = E.New("debugserver: process exited")

type client struct {
	conn   net.Conn
	reader *bufio.Reader

	stateMu sync.Mutex
	state   SessionState
}

func dial(ctx context.Context, device *coredevice.Device) (*client, error) {
	ctx, cancel := context.WithTimeout(ctx, replyTimeout)
	defer cancel()
	conn, err := device.DialService(ctx, Service)
	if err != nil {
		return nil, E.Cause(err, "debugserver: connect")
	}
	c := &client{conn: conn, reader: bufio.NewReader(conn)}
	stop := context.AfterFunc(ctx, func() { conn.Close() })
	err = c.commands(ctx, "QStartNoAckMode")
	if err == nil {
		_, err = conn.Write([]byte{'+'})
	}
	if err == nil {
		err = c.commands(ctx, "QSetDetachOnError:1")
	}
	if !stop() && err == nil {
		err = ctx.Err()
	}
	if err != nil {
		conn.Close()
		return nil, E.Errors(ctx.Err(), err)
	}
	_ = conn.SetDeadline(time.Time{})
	return c, nil
}

func frame(packet string) []byte {
	var checksum byte
	for i := 0; i < len(packet); i++ {
		checksum += packet[i]
	}
	return fmt.Appendf(nil, "$%s#%02x", packet, checksum)
}

func (c *client) receive() (string, error) {
	for {
		if _, err := c.reader.ReadBytes('$'); err != nil {
			return "", err
		}
		raw, err := c.reader.ReadBytes('#')
		if err != nil {
			return "", err
		}
		if _, err = c.reader.Discard(2); err != nil {
			return "", err
		}
		packet := decode(raw[:len(raw)-1])
		if strings.HasPrefix(packet, "O") && packet != "OK" {
			continue
		}
		if isExitReply(packet) {
			c.stateMu.Lock()
			c.state.Attached = false
			c.state.Exited = true
			c.stateMu.Unlock()
		}
		return packet, nil
	}
}

func decode(raw []byte) string {
	var out bytes.Buffer
	for i := 0; i < len(raw); i++ {
		switch {
		case raw[i] == '}' && i+1 < len(raw):
			i++
			out.WriteByte(raw[i] ^ 0x20)
		case raw[i] == '*' && i+1 < len(raw) && out.Len() > 0:
			i++
			out.Write(bytes.Repeat(out.Bytes()[out.Len()-1:], int(raw[i])-29))
		default:
			out.WriteByte(raw[i])
		}
	}
	return out.String()
}

func (c *client) exchange(ctx context.Context, packets ...string) ([]string, error) {
	if len(packets) == 0 {
		return nil, nil
	}
	if err := context.Cause(ctx); err != nil {
		return nil, err
	}
	var batch []byte
	for _, packet := range packets {
		batch = append(batch, frame(packet)...)
	}
	if ctx.Done() != nil {
		interrupted := make(chan struct{})
		stop := context.AfterFunc(ctx, func() {
			_ = c.conn.SetDeadline(time.Now())
			close(interrupted)
		})
		defer func() {
			if !stop() {
				<-interrupted
			}
			_ = c.conn.SetDeadline(time.Time{})
		}()
	} else {
		defer func() {
			_ = c.conn.SetDeadline(time.Time{})
		}()
	}
	_ = c.conn.SetDeadline(time.Now().Add(replyTimeout))
	if err := context.Cause(ctx); err != nil {
		return nil, err
	}
	written := make(chan error, 1)
	go func() {
		_, err := c.conn.Write(batch)
		written <- err
	}()
	replies := make([]string, 0, len(packets))
	for range packets {
		_ = c.conn.SetDeadline(time.Now().Add(replyTimeout))
		if err := context.Cause(ctx); err != nil {
			_ = c.conn.SetDeadline(time.Now())
			<-written
			return nil, err
		}
		reply, err := c.receive()
		if err != nil {
			_ = c.conn.SetDeadline(time.Now())
			writeErr := <-written
			if cause := context.Cause(ctx); cause != nil {
				return nil, cause
			}
			return nil, E.Cause(E.Errors(writeErr, err), "debugserver: ", packets[len(replies)])
		}
		replies = append(replies, reply)
	}
	if err := <-written; err != nil {
		if cause := context.Cause(ctx); cause != nil {
			return nil, cause
		}
		return nil, E.Cause(err, "debugserver: ", packets[0])
	}
	return replies, nil
}

func (c *client) commands(ctx context.Context, packets ...string) error {
	replies, err := c.exchange(ctx, packets...)
	if err != nil {
		return err
	}
	for i, reply := range replies {
		if reply != "OK" {
			return replyError(packets[i], reply)
		}
	}
	return nil
}

func replyError(packet, reply string) error {
	return E.New("debugserver: ", packet, ": ", reply)
}

// The reply to it is the next stop of the process.
func (c *client) resume(command string) error {
	_ = c.conn.SetWriteDeadline(time.Now().Add(replyTimeout))
	_, err := c.conn.Write(frame(command))
	_ = c.conn.SetDeadline(time.Time{})
	return err
}

type SessionState struct {
	Attached bool
	Resumed  bool
	Exited   bool
}

type Session struct {
	client  *client
	device  *coredevice.Device
	pid     uint64
	release func()
	ctx     context.Context
	cancel  context.CancelFunc

	ioMu    sync.Mutex
	running bool
	closed  bool
}

func Open(ctx context.Context, device *coredevice.Device, pid uint64) (*Session, error) {
	if err := context.Cause(ctx); err != nil {
		return nil, err
	}
	release, err := debuggers.For(device).beginAttach(pid)
	if err != nil {
		return nil, err
	}
	c, err := dial(ctx, device)
	if err != nil {
		release()
		return nil, err
	}
	sessionCtx, cancel := context.WithCancel(context.Background())
	return &Session{
		client:  c,
		device:  device,
		pid:     pid,
		release: release,
		ctx:     sessionCtx,
		cancel:  cancel,
	}, nil
}

func (s *Session) State() SessionState {
	s.client.stateMu.Lock()
	defer s.client.stateMu.Unlock()
	return s.client.state
}

func (s *Session) setAttached(attached bool) {
	s.client.stateMu.Lock()
	s.client.state.Attached = attached
	s.client.stateMu.Unlock()
}

func (s *Session) markResumed() {
	s.client.stateMu.Lock()
	s.client.state.Resumed = true
	s.client.stateMu.Unlock()
}

func (s *Session) SendCommand(ctx context.Context, command string, onResume func()) (string, error) {
	s.ioMu.Lock()
	defer s.ioMu.Unlock()
	if s.closed {
		return "", net.ErrClosed
	}
	if s.State().Exited {
		return "", ErrProcessExited
	}
	if s.running {
		return "", E.New("debugserver: target is running")
	}
	opCtx, opCancel := context.WithCancelCause(ctx)
	defer opCancel(nil)
	stopSession := context.AfterFunc(s.ctx, func() { opCancel(net.ErrClosed) })
	defer stopSession()

	if isResumeCommand(command) {
		return s.sendResume(opCtx, command, onResume)
	}
	replies, err := s.client.exchange(opCtx, command)
	if err != nil {
		return "", err
	}
	reply := replies[0]
	switch {
	case strings.HasPrefix(command, "vAttach;") && isStopReply(reply):
		s.setAttached(true)
	case (command == "D" || strings.HasPrefix(command, "D;")) && reply == "OK":
		s.setAttached(false)
		s.running = false
		running, err := s.signalDetach()
		if err != nil {
			return "", err
		}
		if running {
			s.markResumed()
		}
	}
	return reply, nil
}

func (s *Session) sendResume(ctx context.Context, command string, onResume func()) (string, error) {
	if err := context.Cause(ctx); err != nil {
		return "", err
	}
	writeInterrupted := make(chan struct{})
	stopWrite := context.AfterFunc(ctx, func() {
		_ = s.client.conn.SetWriteDeadline(time.Now())
		close(writeInterrupted)
	})
	_ = s.client.conn.SetWriteDeadline(time.Now().Add(replyTimeout))
	var writeErr error
	if cause := context.Cause(ctx); cause != nil {
		writeErr = cause
	} else {
		_, writeErr = s.client.conn.Write(frame(command))
	}
	if !stopWrite() {
		<-writeInterrupted
	}
	_ = s.client.conn.SetWriteDeadline(time.Time{})
	if writeErr != nil {
		if cause := context.Cause(ctx); cause != nil {
			return "", cause
		}
		return "", E.Cause(writeErr, "debugserver: ", command)
	}

	s.running = true
	s.markResumed()
	if onResume != nil {
		onResume()
	}

	if err := context.Cause(ctx); err != nil {
		return "", err
	}
	readInterrupted := make(chan struct{})
	stopRead := context.AfterFunc(ctx, func() {
		_ = s.client.conn.SetReadDeadline(time.Now())
		close(readInterrupted)
	})
	_ = s.client.conn.SetReadDeadline(time.Time{})
	var (
		reply string
		err   error
	)
	if cause := context.Cause(ctx); cause != nil {
		err = cause
	} else {
		reply, err = s.client.receive()
	}
	if !stopRead() {
		<-readInterrupted
	}
	_ = s.client.conn.SetReadDeadline(time.Time{})
	if err != nil {
		if cause := context.Cause(ctx); cause != nil {
			return "", cause
		}
		return "", E.Cause(err, "debugserver: ", command)
	}
	s.running = false
	return reply, nil
}

func (s *Session) PrepareMemoryRegion(ctx context.Context, start, length uint64) error {
	s.ioMu.Lock()
	defer s.ioMu.Unlock()
	if s.closed {
		return net.ErrClosed
	}
	if s.running {
		return E.New("debugserver: target is running")
	}
	if length == 0 {
		return nil
	}
	lastByte, carry := bits.Add64(start, length-1, 0)
	if carry != 0 {
		return E.New("debugserver: memory region overflows uint64: start=0x", strconv.FormatUint(start, 16), " length=0x", strconv.FormatUint(length, 16))
	}
	opCtx, opCancel := context.WithCancelCause(ctx)
	defer opCancel(nil)
	stopSession := context.AfterFunc(s.ctx, func() { opCancel(net.ErrClosed) })
	defer stopSession()

	var reads []string
	if err := s.client.prepareRange(opCtx, start&^(pageSize-1), lastByte&^(pageSize-1), &reads); err != nil {
		return err
	}
	return s.client.prepareBatch(opCtx, reads)
}

func (s *Session) Close() error {
	return s.close(true)
}

func (s *Session) CloseWithoutDetach() error {
	return s.close(false)
}

func (s *Session) close(detach bool) error {
	s.cancel()
	s.ioMu.Lock()
	defer s.ioMu.Unlock()
	if s.closed {
		return nil
	}
	s.closed = true
	defer s.release()
	if !detach || !s.State().Attached {
		s.setAttached(false)
		return s.client.conn.Close()
	}

	var err error
	if s.running {
		_ = s.client.conn.SetDeadline(time.Now().Add(replyTimeout))
		written := make(chan error, 1)
		go func() {
			_, writeErr := s.client.conn.Write([]byte{0x03})
			written <- writeErr
		}()
		reply, receiveErr := s.client.receive()
		if receiveErr != nil {
			_ = s.client.conn.SetDeadline(time.Now())
		} else if isExitReply(reply) {
			_ = s.client.conn.SetWriteDeadline(time.Now())
		}
		writeErr := <-written
		_ = s.client.conn.SetDeadline(time.Time{})
		switch {
		case receiveErr == nil && isExitReply(reply):
			s.running = false
			return s.client.conn.Close()
		case receiveErr == nil && writeErr == nil && isStopReply(reply):
			s.running = false
		case receiveErr == nil && writeErr == nil:
			s.running = false
			err = replyError("interrupt", reply)
		default:
			err = E.Cause(E.Errors(writeErr, receiveErr), "debugserver: interrupt")
		}
	}

	var detachErr error
	if !s.running {
		detachErr = s.client.commands(context.Background(), "D")
	}
	s.setAttached(false)
	_ = s.client.conn.Close()
	_, signalErr := s.signalDetach()
	return E.Errors(err, detachErr, signalErr)
}

func (s *Session) signalDetach() (bool, error) {
	ctx, cancel := context.WithTimeout(context.Background(), replyTimeout)
	defer cancel()
	return apps.Signal(ctx, s.device, s.pid, darwinSIGCONT)
}

func isResumeCommand(command string) bool {
	if len(command) == 0 {
		return false
	}
	switch command[0] {
	case 'c', 'C', 's', 'S':
		return true
	}
	return strings.HasPrefix(command, "vCont;")
}

func isStopReply(reply string) bool {
	return strings.HasPrefix(reply, "T") || strings.HasPrefix(reply, "S")
}

func isExitReply(reply string) bool {
	return strings.HasPrefix(reply, "W") || strings.HasPrefix(reply, "X")
}
