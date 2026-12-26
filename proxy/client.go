package proxy

import (
	"context"
	"encoding/json"
	"net"

	"github.com/libp2p/go-yamux/v5"
)

type Client struct {
	session *yamux.Session
}

func NewClient(conn net.Conn) (*Client, error) {
	session, err := yamux.Client(conn, config(), nil)
	if err != nil {
		conn.Close()
		return nil, err
	}
	return &Client{session: session}, nil
}

func (c *Client) Open(ctx context.Context, method string, input, reply any) (net.Conn, error) {
	data, err := json.Marshal(input)
	if err != nil {
		return nil, err
	}
	stream, err := c.session.OpenStream(ctx)
	if err != nil {
		return nil, err
	}
	stop := context.AfterFunc(ctx, func() { stream.Close() })
	err = Write(stream, request{Method: method, Body: data})
	var result response
	if err == nil {
		err = Read(stream, &result)
	}
	if !stop() {
		err = context.Cause(ctx)
	}
	if err == nil && result.Error != nil {
		err = result.Error
	}
	if err == nil && reply != nil {
		err = json.Unmarshal(result.Result, reply)
	}
	if err != nil {
		stream.Close()
		return nil, err
	}
	return stream, nil
}

func (c *Client) Call(ctx context.Context, method string, input, reply any) error {
	conn, err := c.Open(ctx, method, input, reply)
	if err != nil {
		return err
	}
	return conn.Close()
}

func (c *Client) Close() error          { return c.session.Close() }
func (c *Client) Done() <-chan struct{} { return c.session.CloseChan() }
