package lockdown

import (
	"context"
	"fmt"
	"time"

	E "github.com/sagernet/sing/common/exceptions"
	"github.com/swipt-automation/libcoredevice/internal/plistconn"
)

// Wireless services are closed unless the pairing's heartbeat answers Marco
// with Polo (iOS 18.6.2 22G100). The device sends the first Marco at once, and
// each Marco carried an Interval of 10 (iOS 27.3 24C5037i); idevice waits one
// interval for each (idevice 8970209,
// idevice/src/services/heartbeat.rs:62-95).
const heartbeatGrace = 5 * time.Second

type Heartbeat struct {
	conn     *plistconn.Conn
	interval time.Duration
	done     chan struct{}
	err      error
}

func (c *Client) StartHeartbeat(ctx context.Context) (*Heartbeat, error) {
	conn, err := c.DialService(ctx, "com.apple.mobile.heartbeat")
	if err != nil {
		return nil, err
	}
	heartbeat := &Heartbeat{conn: plistconn.New(conn), interval: 10 * time.Second, done: make(chan struct{})}
	err = heartbeat.answer(ctx)
	if err != nil {
		conn.Close()
		return nil, err
	}
	c.logger.Debug("lockdown heartbeat started, interval ", heartbeat.interval)
	go func() {
		defer conn.Close()
		for heartbeat.err == nil {
			heartbeat.err = heartbeat.answer(context.Background())
		}
		close(heartbeat.done)
	}()
	return heartbeat, nil
}

func (h *Heartbeat) answer(ctx context.Context) error {
	for {
		err := h.conn.SetReadDeadline(time.Now().Add(h.interval + heartbeatGrace))
		if err != nil {
			return E.Cause(err, "read lockdown heartbeat")
		}
		var message map[string]any
		err = h.conn.Receive(ctx, &message)
		if err != nil {
			return E.Cause(err, "read lockdown heartbeat")
		}
		switch message["Command"] {
		case "Marco":
			if interval, ok := message["Interval"].(uint64); ok && interval > 0 {
				h.interval = time.Duration(interval) * time.Second
			}
			err = h.conn.Send(ctx, map[string]any{"Command": "Polo"})
			if err != nil {
				return E.Cause(err, "answer lockdown heartbeat")
			}
			return nil
		case "SleepyTime":
			continue
		default:
			return E.New("lockdown heartbeat: unexpected message ", fmt.Sprint(message))
		}
	}
}

func (h *Heartbeat) Wait() error {
	<-h.done
	return h.err
}

func (h *Heartbeat) Close() error {
	return h.conn.Close()
}
