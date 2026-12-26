package accessibility

import (
	"context"
	"errors"
	"net"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/sagernet/sing/common"
	E "github.com/sagernet/sing/common/exceptions"
	"github.com/swipt-automation/libcoredevice"
	"github.com/swipt-automation/libcoredevice/apps"
	"github.com/swipt-automation/libcoredevice/instruments"
	"github.com/swipt-automation/libcoredevice/proxy"
)

type axService struct {
	server      *proxy.Server
	device      *coredevice.Device
	work        context.Context
	gate        chan struct{}
	active      *upstream
	nextID      uint64
	generation  uint64
	daemon      uint64
	restarts    []time.Time
	frontmost   uint64
	silentSince time.Time
}

type upstream struct {
	client    *Client
	access    sync.Mutex
	listeners map[uint64]*listener
}

type listener struct {
	ctx      context.Context
	clientID uint64
	pushes   chan []byte
}

func RegisterProxy(server *proxy.Server, device *coredevice.Device) {
	work, stop := context.WithCancel(server.Context())
	s := &axService{server: server, device: device, work: work, gate: make(chan struct{}, 1), generation: 1}
	server.Handle(subscribeMethod, remoteService, s.subscribe)
	server.Handle(batchMethod, remoteService, s.batch)
	server.OnClose(func() error {
		stop()
		s.gate <- struct{}{}
		defer func() { <-s.gate }()
		return s.close(false)
	})
}

func (s *axService) acquire(ctx context.Context) error {
	select {
	case <-ctx.Done():
		return context.Cause(ctx)
	case s.gate <- struct{}{}:
	}
	if s.work.Err() != nil || ctx.Err() != nil {
		<-s.gate
		if ctx.Err() != nil {
			return context.Cause(ctx)
		}
		return net.ErrClosed
	}
	return nil
}

func (s *axService) subscribe(ctx context.Context, call *proxy.Call) error {
	peer := &listener{ctx: ctx, clientID: call.ClientID, pushes: make(chan []byte, 8)}
	current, sub, err := s.join(peer)
	if err != nil {
		return err
	}
	defer s.leave(current, sub.ID)
	stop := context.AfterFunc(current.client.ctx, func() { call.Conn.Close() })
	defer stop()
	if err := call.Accept(sub); err != nil {
		return err
	}
	for {
		select {
		case <-ctx.Done():
			return context.Cause(ctx)
		case <-current.client.Done():
			return current.client.Err()
		case push := <-peer.pushes:
			if err := proxy.Write(call.Conn, push); err != nil {
				return err
			}
		}
	}
}

func (s *axService) join(peer *listener) (*upstream, subscription, error) {
	if err := s.acquire(peer.ctx); err != nil {
		return nil, subscription{}, err
	}
	defer func() { <-s.gate }()
	if s.active != nil && s.active.client.Err() != nil {
		if err := s.close(true); err != nil {
			return nil, subscription{}, err
		}
	}
	s.nextID++
	if s.active == nil {
		current := &upstream{listeners: map[uint64]*listener{s.nextID: peer}}
		if err := s.open(current); err != nil {
			return nil, subscription{}, err
		}
	} else {
		s.active.access.Lock()
		s.active.listeners[s.nextID] = peer
		s.active.access.Unlock()
	}
	return s.active, subscription{ID: s.nextID, Generation: s.generation}, nil
}

func (s *axService) leave(current *upstream, id uint64) {
	s.gate <- struct{}{}
	defer func() { <-s.gate }()
	current.access.Lock()
	delete(current.listeners, id)
	last := len(current.listeners) == 0
	current.access.Unlock()
	if last && s.active == current && s.work.Err() == nil {
		if err := s.close(current.client.Err() != nil); err != nil {
			s.device.Logger().Warn(E.Cause(err, "close accessibility"))
		}
	}
}

func (u *upstream) push(data []byte) {
	u.access.Lock()
	defer u.access.Unlock()
	for _, peer := range u.listeners {
		select {
		case peer.pushes <- data:
		default:
		}
	}
}

func (s *axService) batch(ctx context.Context, call *proxy.Call) error {
	var batch batchRequest
	if err := call.Decode(&batch); err != nil {
		return err
	}
	requests := make([]remoteRequest, len(batch.Requests))
	var input bool
	for i, data := range batch.Requests {
		request, err := decodeRequest(data)
		if err != nil {
			return err
		}
		requests[i] = request
		input = input || request.kind == requestAction || request.kind == requestSet
	}
	var reply batchReply
	responses, err := s.run(ctx, call, batch.ID, requests, input)
	if stall, ok := errors.AsType[*StallError](err); ok {
		reply.Stall = stall
	} else if err != nil {
		return err
	} else {
		reply.Responses = common.Map(responses, func(r remoteResponse) []byte { return r.archive })
	}
	return call.Accept(reply)
}

func (s *axService) run(ctx context.Context, call *proxy.Call, id uint64, requests []remoteRequest, input bool) ([]remoteResponse, error) {
	if err := s.acquire(ctx); err != nil {
		return nil, err
	}
	defer func() { <-s.gate }()
	current := s.active
	if current == nil {
		return nil, net.ErrClosed
	}
	peer := current.listeners[id]
	if peer == nil || peer.clientID != call.ClientID || peer.ctx.Err() != nil {
		return nil, net.ErrClosed
	}
	if !input {
		return s.exchange(current.client, requests)
	}
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	stop := context.AfterFunc(s.work, cancel)
	defer stop()
	var responses []remoteResponse
	err := s.server.Input(ctx, call, func() error {
		if peer.ctx.Err() != nil {
			return net.ErrClosed
		}
		var err error
		responses, err = s.exchange(current.client, requests)
		return err
	})
	return responses, err
}

func (s *axService) open(current *upstream) error {
	now := time.Now()
	s.restarts = common.Filter(s.restarts, func(t time.Time) bool { return now.Sub(t) < 2*time.Minute })
	if len(s.restarts) >= 3 {
		return E.New("accessibility: the service was restarted three times within two minutes")
	}
	client, err := dialRemote(s.work, s.server.Context(), s.device, nil, nil, current.push)
	if err != nil {
		if errors.Is(err, ErrStalled) {
			return E.Errors(err, s.restart())
		}
		return err
	}
	current.client = client
	s.active = current
	pid, err := s.daemonPID(s.work)
	if err != nil {
		s.device.Logger().Debug(E.Cause(err, "accessibility: identify axauditd"))
	}
	if s.daemon != 0 && pid != s.daemon {
		s.generation++
	}
	s.daemon = pid
	return nil
}

func (s *axService) daemonPID(ctx context.Context) (uint64, error) {
	ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	processes, err := apps.Processes(ctx, s.device)
	if err != nil {
		return 0, err
	}
	return common.Find(processes, func(p apps.Process) bool {
		return strings.HasSuffix(p.Executable, "/AccessibilityAudit.framework/Support/axauditd")
	}).PID, nil
}

func (s *axService) close(restart bool) error {
	if s.active == nil {
		return nil
	}
	client := s.active.client
	s.active = nil
	err := client.Close()
	if err != nil {
		s.device.Logger().Warn(E.Cause(err, "accessibility: disable remote AX"))
	}
	if restart {
		return s.restart()
	}
	if err != nil {
		return E.Errors(err, s.restart())
	}
	return nil
}

func (s *axService) restart() error {
	s.generation++
	s.frontmost = 0
	s.silentSince = time.Time{}
	if s.device.Closed() {
		return s.device.Err()
	}
	pid, err := s.daemonPID(s.server.Context())
	if err != nil {
		return err
	}
	if pid == 0 || s.daemon != 0 && pid != s.daemon {
		s.daemon = pid
		return nil
	}
	ctx, cancel := context.WithTimeout(s.server.Context(), 10*time.Second)
	defer cancel()
	_, err = apps.Signal(ctx, s.device, pid, syscall.SIGKILL)
	if err != nil {
		return E.Cause(err, "accessibility: restart axauditd")
	}
	s.daemon = 0
	s.restarts = append(s.restarts, time.Now())
	return nil
}

func (s *axService) exchange(client *Client, requests []remoteRequest) ([]remoteResponse, error) {
	t := client.transport.(*remoteTransport)
	t.access.Lock()
	if len(t.pending) != 0 {
		first := t.pending[0]
		t.access.Unlock()
		return nil, s.stalled(&StallError{PID: first.request.pid(), Reason: first.describe() + " is still pending"})
	}
	t.access.Unlock()
	client.mu.Lock()
	responses, err := client.exchange(s.work, requests)
	client.mu.Unlock()
	if stall, ok := errors.AsType[*StallError](err); ok {
		return nil, s.stalled(stall)
	}
	if err != nil {
		return nil, err
	}
	for i, request := range requests {
		response := responses[i]
		if request.kind == requestFrontmost {
			if app, ok := parseTranslation(response.value); ok && s.frontmost != app.pid {
				s.frontmost = app.pid
				s.silentSince = time.Time{}
			}
		}
		if request.kind != requestAttribute || request.attribute != attributeUserTestingSnapshot ||
			request.object == nil || !request.object.application || request.pid() != s.frontmost {
			continue
		}
		if response.value != nil {
			s.silentSince = time.Time{}
		} else if response.code == 0 || response.code == errorNoElement {
			if s.silentSince.IsZero() {
				s.silentSince = time.Now()
			} else if time.Since(s.silentSince) >= 10*time.Second {
				return nil, E.Errors(ErrStalled, s.close(true))
			}
		}
	}
	return responses, nil
}

// While the app blocking axauditd stayed in front, a fresh daemon blocked
// reading the same tree again (iOS 27.2 24B115).
func (s *axService) stalled(stall *StallError) error {
	pid := stall.PID
	if pid == 0 {
		pid = s.frontmost
	}
	if pid != 0 {
		ctx, cancel := context.WithTimeout(s.work, handshakeWait)
		defer cancel()
		info, err := instruments.DialDeviceInfo(ctx, ctx, s.device)
		if err != nil {
			return stall
		}
		defer info.Close()
		shown, err := info.Foreground(ctx, pid)
		if err != nil || shown {
			return stall
		}
	}
	if s.work.Err() != nil {
		return stall
	}
	t := s.active.client.transport.(*remoteTransport)
	t.access.Lock()
	pending := len(t.pending) > 0
	t.access.Unlock()
	if pending {
		if err := s.close(true); err != nil {
			s.device.Logger().Warn(E.Cause(err, "restart stalled axauditd"))
		}
	}
	return stall
}
