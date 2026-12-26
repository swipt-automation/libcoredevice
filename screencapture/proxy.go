package screencapture

import (
	"context"
	"errors"
	"io"
	"sync"
	"time"

	E "github.com/sagernet/sing/common/exceptions"
	"github.com/swipt-automation/libcoredevice"
	"github.com/swipt-automation/libcoredevice/proxy"

	"github.com/google/uuid"
)

func RegisterProxy(server *proxy.Server, device *coredevice.Device) {
	server.Handle("screenshot", serviceName, func(ctx context.Context, call *proxy.Call) error {
		var display string
		if err := call.Decode(&display); err != nil {
			return err
		}
		picture, err := capture(ctx, device, display)
		if err != nil {
			return err
		}
		if err = call.Accept(len(picture)); err != nil {
			return err
		}
		_, err = call.Conn.Write(picture)
		return err
	})
}

var queues = coredevice.ServiceState[*captures]{New: func() *captures { return new(captures) }}

type batch struct {
	display string
	waiters int
	done    chan struct{}
	picture []byte
	err     error
}

type captures struct {
	access  sync.Mutex
	running bool
	pending []*batch
}

func capture(ctx context.Context, device *coredevice.Device, display string) ([]byte, error) {
	if err := context.Cause(ctx); err != nil {
		return nil, err
	}
	if client := device.Proxy(); client != nil {
		var size int
		conn, err := client.Open(ctx, "screenshot", display, &size)
		if err != nil {
			return nil, err
		}
		defer conn.Close()
		stop := context.AfterFunc(ctx, func() { conn.Close() })
		defer stop()
		data := make([]byte, size)
		if _, err = io.ReadFull(conn, data); err != nil {
			return nil, E.Errors(context.Cause(ctx), err)
		}
		return data, nil
	}
	queue := queues.For(device)
	queue.access.Lock()
	var current *batch
	for _, queued := range queue.pending {
		if queued.display == display {
			current = queued
			break
		}
	}
	if current == nil {
		current = &batch{display: display, done: make(chan struct{})}
		queue.pending = append(queue.pending, current)
		if !queue.running {
			queue.running = true
			go queue.run(device)
		}
	}
	current.waiters++
	queue.access.Unlock()
	select {
	case <-ctx.Done():
		queue.access.Lock()
		current.waiters--
		queue.access.Unlock()
		return nil, context.Cause(ctx)
	case <-current.done:
		return current.picture, current.err
	}
}

const (
	captureAttempts = 5
	captureRetry    = 200 * time.Millisecond
	captureBusyCode = 25003
)

// dtscreencaptured rejects overlapping captures with CoreDeviceError 25003,
// even for different displays (iOS 27.4 24D5036l; DDI 27B52 dtscreencaptured
// 0x10000ee80, 0x10000f048).
func (q *captures) run(device *coredevice.Device) {
	for {
		q.access.Lock()
		if q.pending[0].waiters == 0 {
			dropped := q.pending[0]
			q.pending = q.pending[1:]
			more := len(q.pending) > 0
			q.running = more
			q.access.Unlock()
			close(dropped.done)
			if !more {
				return
			}
			continue
		}
		q.access.Unlock()
		ctx, cancel := context.WithTimeout(context.Background(), 25*time.Second)
		conn, err := device.DialXPC(ctx, serviceName)
		q.access.Lock()
		current := q.pending[0]
		wanted := current.waiters > 0
		q.pending = q.pending[1:]
		q.access.Unlock()
		if err == nil {
			if wanted {
				input := map[string]any{"requestedFormat": "png"}
				if current.display != "" {
					input["displayUniqueID"] = current.display
				}
				for attempt := 1; ; attempt++ {
					var output map[string]any
					output, err = coredevice.InvokeFeature(ctx, conn, uuid.NewString(), feature, "", input)
					conn.Close()
					if err == nil {
						current.picture, _ = output["image"].([]byte)
						if len(current.picture) == 0 {
							err = E.New("screencapture: no image in reply")
						}
						break
					}
					failure, rejected := errors.AsType[*coredevice.FeatureError](err)
					if !rejected || failure.Code != captureBusyCode || attempt == captureAttempts {
						break
					}
					q.access.Lock()
					wanted = current.waiters > 0
					q.access.Unlock()
					if !wanted {
						break
					}
					select {
					case <-time.After(captureRetry):
					case <-device.Done():
					case <-ctx.Done():
					}
					if stopErr := E.Errors(ctx.Err(), device.Err()); stopErr != nil {
						err = stopErr
						break
					}
					conn, err = device.DialXPC(ctx, serviceName)
					if err != nil {
						break
					}
				}
			} else {
				conn.Close()
			}
		}
		cancel()
		current.err = err
		close(current.done)
		q.access.Lock()
		more := len(q.pending) > 0
		q.running = more
		q.access.Unlock()
		if !more {
			return
		}
	}
}
