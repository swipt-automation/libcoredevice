package debugserver

import (
	"bufio"
	"bytes"
	"context"
	"fmt"
	"net"
	"strings"
	"time"

	E "github.com/sagernet/sing/common/exceptions"
	"github.com/swipt-automation/libcoredevice"
)

// pymobiledevice3 reaches debugserver through this service without an RSD
// checkin (pymobiledevice3 11.50.3, pymobiledevice3/cli/developer/debugserver.py:31,
// pymobiledevice3/remote/remote_service_discovery.py:370-381).
const Service = "com.apple.internal.dt.remote.debugproxy"

const replyTimeout = 3 * time.Second

type client struct {
	conn   net.Conn
	reader *bufio.Reader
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
	err = c.commands("QStartNoAckMode")
	if err == nil {
		_, err = conn.Write([]byte{'+'})
	}
	if err == nil {
		err = c.commands("QSetDetachOnError:1")
	}
	if !stop() && err == nil {
		err = ctx.Err()
	}
	if err != nil {
		conn.Close()
		return nil, E.Errors(ctx.Err(), err)
	}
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

func (c *client) exchange(packets ...string) ([]string, error) {
	var batch []byte
	for _, packet := range packets {
		batch = append(batch, frame(packet)...)
	}
	_ = c.conn.SetDeadline(time.Now().Add(replyTimeout))
	written := make(chan error, 1)
	go func() {
		_, err := c.conn.Write(batch)
		written <- err
	}()
	replies := make([]string, 0, len(packets))
	for range packets {
		_ = c.conn.SetDeadline(time.Now().Add(replyTimeout))
		reply, err := c.receive()
		if err != nil {
			return nil, E.Cause(E.Errors(<-written, err), "debugserver: ", packets[len(replies)])
		}
		replies = append(replies, reply)
	}
	return replies, <-written
}

func (c *client) commands(packets ...string) error {
	replies, err := c.exchange(packets...)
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
