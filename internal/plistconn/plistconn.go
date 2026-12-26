package plistconn

import (
	"bytes"
	"context"
	"encoding/binary"
	"fmt"
	"io"
	"net"

	E "github.com/sagernet/sing/common/exceptions"

	"howett.net/plist"
)

const maxLength = 64 << 20

type Conn struct {
	net.Conn
}

func New(conn net.Conn) *Conn {
	return &Conn{conn}
}

func (c *Conn) Request(ctx context.Context, message map[string]any, reply any) error {
	return c.use(ctx, func() error {
		err := c.send(message)
		if err != nil {
			return err
		}
		return c.receive(reply)
	})
}

func (c *Conn) Send(ctx context.Context, message map[string]any) error {
	return c.use(ctx, func() error { return c.send(message) })
}

func (c *Conn) Receive(ctx context.Context, message any) error {
	return c.use(ctx, func() error { return c.receive(message) })
}

func (c *Conn) use(ctx context.Context, exchange func() error) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	stop := context.AfterFunc(ctx, func() { c.Close() })
	err := exchange()
	if !stop() {
		c.Close()
		return ctx.Err()
	}
	return err
}

func (c *Conn) send(message map[string]any) error {
	data, err := plist.Marshal(message, plist.XMLFormat)
	if err != nil {
		return E.Cause(err, "encode ", fmt.Sprint(message))
	}
	frame := binary.BigEndian.AppendUint32(make([]byte, 0, 4+len(data)), uint32(len(data)))
	_, err = c.Write(append(frame, data...))
	return err
}

func (c *Conn) receive(message any) error {
	return Read(c, message)
}

func Read(reader io.Reader, message any) error {
	header := make([]byte, 4)
	_, err := io.ReadFull(reader, header)
	if err != nil {
		return err
	}
	length := binary.BigEndian.Uint32(header)
	if length > maxLength {
		return E.New("message of ", length, " bytes is too large, at most ", maxLength)
	}
	data := make([]byte, length)
	_, err = io.ReadFull(reader, data)
	if err != nil {
		return err
	}
	// CFPropertyList leaves the characters that XML 1.0 excludes in its strings,
	// such as the SerialString of a power adapter (iOS 27.4 24D5036l).
	if bytes.HasPrefix(data, []byte("<?xml")) {
		data = bytes.Map(xmlCharacter, data)
	}
	_, err = plist.Unmarshal(data, message)
	if err != nil {
		return E.Cause(err, "decode message")
	}
	return nil
}

func xmlCharacter(r rune) rune {
	if r < ' ' && r != '\t' && r != '\n' && r != '\r' || r == '\uFFFE' || r == '\uFFFF' {
		return -1
	}
	return r
}
