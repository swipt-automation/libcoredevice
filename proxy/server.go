package proxy

import (
	"bufio"
	"context"
	"encoding/json"
	"net"
	"strings"
	"sync"
	"sync/atomic"

	E "github.com/sagernet/sing/common/exceptions"

	"github.com/libp2p/go-yamux/v5"
)

type Handler func(context.Context, *Call) error

type method struct {
	service string
	handle  Handler
}

type Server struct {
	access   sync.Mutex
	sessions sync.WaitGroup
	serving  context.Context
	shutdown context.CancelFunc
	managed  map[string]bool
	ctx      context.Context
	cancel   context.CancelFunc
	handlers map[string]method
	onClose  []func() error
	clientID atomic.Uint64
	input    inputState
}

func NewServer() *Server {
	ctx, cancel := context.WithCancel(context.Background())
	serving, shutdown := context.WithCancel(ctx)
	return &Server{
		ctx: ctx, cancel: cancel, serving: serving, shutdown: shutdown,
		handlers: make(map[string]method), managed: make(map[string]bool),
	}
}

func (s *Server) Context() context.Context   { return s.ctx }
func (s *Server) OnClose(close func() error) { s.onClose = append(s.onClose, close) }

func (s *Server) Close() error {
	s.access.Lock()
	s.shutdown()
	s.access.Unlock()
	var err error
	for _, close := range s.onClose {
		err = E.Errors(err, close())
	}
	s.sessions.Wait()
	s.cancel()
	return err
}

func (s *Server) Manage(names ...string) {
	for _, name := range names {
		s.managed[strings.TrimSuffix(name, ".shim.remote")] = true
	}
}

func (s *Server) CanOpen(name string) bool {
	return name != "" && !s.managed[strings.TrimSuffix(name, ".shim.remote")]
}

func (s *Server) Handle(operation, service string, handler Handler) {
	if _, ok := s.handlers[operation]; ok {
		panic("duplicate proxy method " + operation)
	}
	if service != "" {
		s.Manage(service)
	}
	s.handlers[operation] = method{service, handler}
}

type Call struct {
	ClientID uint64
	Used     func(string)
	Conn     net.Conn
	body     json.RawMessage
	accepted bool
}

func (c *Call) Decode(out any) error { return json.Unmarshal(c.body, out) }

func (c *Call) Accept(reply any) error {
	data, err := json.Marshal(reply)
	if err != nil {
		return err
	}
	c.accepted = true
	return Write(c.Conn, response{Result: data})
}

func (s *Server) Serve(ctx context.Context, conn net.Conn, used func(string)) error {
	s.access.Lock()
	if s.serving.Err() != nil {
		s.access.Unlock()
		return net.ErrClosed
	}
	s.sessions.Add(1)
	s.access.Unlock()
	defer s.sessions.Done()
	var seen sync.Map
	report := func(name string) {
		if used == nil {
			return
		}
		if _, loaded := seen.LoadOrStore(name, struct{}{}); !loaded {
			used(name)
		}
	}
	session, err := yamux.Server(conn, config(), nil)
	if err != nil {
		return err
	}
	id := s.clientID.Add(1)
	var active sync.WaitGroup
	defer active.Wait()
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	stop := context.AfterFunc(s.serving, cancel)
	defer stop()
	closeSession := context.AfterFunc(ctx, func() { session.Close() })
	defer closeSession()
	defer session.Close()
	for {
		stream, err := session.AcceptStream()
		if err != nil {
			if ctx.Err() != nil {
				return context.Cause(ctx)
			}
			return err
		}
		active.Go(func() { s.serve(ctx, id, stream, report) })
	}
}

func (s *Server) serve(ctx context.Context, id uint64, stream *yamux.Stream, used func(string)) {
	defer stream.Close()
	var req request
	if err := Read(stream, &req); err != nil {
		return
	}
	handler, ok := s.handlers[req.Method]
	if !ok {
		_ = Write(stream, response{Error: encodeError(E.New("unknown proxy method: ", req.Method))})
		return
	}
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	conn := &watchedConn{Stream: stream, reader: bufio.NewReader(stream), ready: make(chan struct{}), cancel: cancel}
	go conn.watch()
	call := &Call{ClientID: id, Conn: conn, body: req.Body, Used: used}
	if handler.service != "" {
		used(handler.service)
	}
	err := handler.handle(ctx, call)
	if !call.accepted {
		_ = Write(stream, response{Error: encodeError(err)})
	}
}

type watchedConn struct {
	*yamux.Stream
	reader *bufio.Reader
	ready  chan struct{}
	cancel context.CancelFunc
}

func (c *watchedConn) watch() {
	if _, err := c.reader.Peek(1); err != nil {
		c.cancel()
	}
	close(c.ready)
}

func (c *watchedConn) Read(data []byte) (int, error) {
	<-c.ready
	n, err := c.reader.Read(data)
	if err != nil {
		c.cancel()
	}
	return n, err
}
