package hid

import (
	"context"
	"errors"
	"net"
	"sync"
	"time"

	E "github.com/sagernet/sing/common/exceptions"
	"github.com/swipt-automation/libcoredevice"
	"github.com/swipt-automation/libcoredevice/proxy"
)

type remoteInput struct {
	access sync.Mutex
	conn   net.Conn
	stop   func() bool
}

type inputRequest struct {
	Command string
	Display int     `json:",omitempty"`
	Touches []Touch `json:",omitempty"`
	Edge    Edge    `json:",omitempty"`
	Usage   uint8   `json:",omitempty"`
	Down    bool    `json:",omitempty"`
	Button  *Button `json:",omitempty"`
}

func (c *Client) Perform(ctx context.Context, action func() error) error {
	if c.device.Proxy() == nil {
		return action()
	}
	if err := c.sendInput(ctx, inputRequest{Command: "begin"}); err != nil {
		return err
	}
	if err := action(); err != nil {
		c.remote.access.Lock()
		c.remote.disconnect()
		c.remote.access.Unlock()
		return err
	}
	return c.sendInput(ctx, inputRequest{Command: "end"})
}

func (r *remoteInput) disconnect() {
	if r.conn != nil {
		r.stop()
		r.conn.Close()
		r.conn, r.stop = nil, nil
	}
}

func (c *Client) sendInput(ctx context.Context, req inputRequest) error {
	r := &c.remote
	r.access.Lock()
	defer r.access.Unlock()
	if req.Command == "close" {
		defer r.disconnect()
		if r.conn == nil || c.ctx.Err() != nil {
			return nil
		}
	}
	if req.Command == "releaseAll" && r.conn == nil {
		return nil
	}
	if err := context.Cause(ctx); err != nil {
		r.disconnect()
		return err
	}
	if r.conn == nil {
		conn, err := c.device.Proxy().Open(ctx, "hid", c.keyboardMode, nil)
		if err != nil {
			return err
		}
		r.conn = conn
		r.stop = context.AfterFunc(c.ctx, func() { conn.Close() })
	}
	conn := r.conn
	stop := context.AfterFunc(ctx, func() { conn.Close() })
	err := proxy.Write(conn, req)
	if err == nil {
		err = proxy.ReadError(conn)
	}
	if !stop() {
		err = context.Cause(ctx)
	}
	if err != nil && !errors.Is(err, proxy.ErrBusy) {
		r.disconnect()
	}
	return err
}

func RegisterProxy(server *proxy.Server, device *coredevice.Device) {
	server.Manage(indigoService, universalService)
	server.Handle("hid", "", func(ctx context.Context, call *proxy.Call) error {
		var mode KeyboardMode
		if err := call.Decode(&mode); err != nil {
			return err
		}
		if err := call.Accept(nil); err != nil {
			return err
		}
		ctx, cancel := context.WithCancel(ctx)
		defer cancel()
		events := make(chan inputRequest)
		go func() {
			defer cancel()
			for {
				var req inputRequest
				if err := proxy.Read(call.Conn, &req); err != nil {
					return
				}
				select {
				case events <- req:
				case <-ctx.Done():
					return
				}
			}
		}()
		input := New(server.Context(), device, device.Logger(), nil, mode)
		closeInput := func() error {
			if !input.held() {
				return input.Close()
			}
			return server.HID(context.WithoutCancel(ctx), call, func() (bool, error) { return false, input.Close() })
		}
		for {
			var req inputRequest
			select {
			case req = <-events:
			case <-ctx.Done():
				return closeInput()
			}
			req.report(call)
			if req.Command == "close" {
				return proxy.WriteError(call.Conn, closeInput())
			}
			err := server.HID(ctx, call, func() (bool, error) {
				var err error
				if req.Command == "begin" {
					err = input.perform(ctx, call, events)
				} else {
					err = input.apply(ctx, req)
				}
				return input.held(), err
			})
			if writeErr := proxy.WriteError(call.Conn, err); writeErr != nil {
				return E.Errors(writeErr, closeInput())
			}
			if err != nil && !errors.Is(err, proxy.ErrBusy) {
				return E.Errors(err, closeInput())
			}
		}
	})
}

func (req inputRequest) report(call *proxy.Call) {
	switch req.Command {
	case "key", "prepareKeyboard":
		call.Used(universalService)
	case "button", "setTouches", "liftTouches", "prepareTouches":
		call.Used(indigoService)
	}
}

func (c *Client) perform(ctx context.Context, call *proxy.Call, events <-chan inputRequest) error {
	for {
		if err := proxy.WriteError(call.Conn, nil); err != nil {
			return err
		}
		select {
		case req := <-events:
			req.report(call)
			if req.Command == "end" {
				return nil
			}
			if err := c.apply(ctx, req); err != nil {
				return err
			}
		case <-ctx.Done():
			return context.Cause(ctx)
		case <-time.After(5 * time.Second):
			return E.New("hid: incomplete action")
		}
	}
}

func (c *Client) held() bool {
	return len(c.touches) != 0 || c.pressed != [keyboardBitmapSize]byte{} || len(c.buttons) != 0
}

func (c *Client) apply(ctx context.Context, req inputRequest) error {
	switch req.Command {
	case "prepareTouches":
		return c.PrepareTouches(ctx)
	case "prepareKeyboard":
		return c.PrepareKeyboard(ctx)
	case "setTouches":
		if len(req.Touches) == 0 {
			return E.New("hid: missing touch")
		}
		c.display = func() int { return req.Display }
		return c.SetTouches(ctx, req.Touches, req.Edge)
	case "liftTouches":
		return c.LiftTouches(ctx, req.Touches)
	case "key":
		if int(req.Usage) >= 8*keyboardBitmapSize {
			return E.New("hid: invalid key usage")
		}
		return c.changeKey(ctx, req.Usage, req.Down)
	case "button":
		if req.Button == nil {
			return E.New("hid: missing button")
		}
		return c.PressButton(ctx, *req.Button)
	case "releaseAll":
		return c.ReleaseAll(ctx)
	default:
		return E.New("hid: unknown command ", req.Command)
	}
}
