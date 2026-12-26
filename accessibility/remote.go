package accessibility

import (
	"context"
	"errors"
	"slices"
	"sync"
	"time"

	E "github.com/sagernet/sing/common/exceptions"
	F "github.com/sagernet/sing/common/format"
	"github.com/swipt-automation/libcoredevice"
	"github.com/swipt-automation/libcoredevice/internal/dtx"
)

const remoteService = "com.apple.accessibility.axAuditDaemon.remoteAXService"

// axauditd accepts connections on its main queue (24B5110a axauditd
// 0x10000cc78..0x10000cc90), which also serves the requests of every
// connection and its own reads of the tree (24B5110a AccessibilityAudit
// 0x253f9c670..0x253f9c67c; 24B5110a AccessibilityPlatformTranslation
// 0x253fe12b8..0x253fe12c4).
const handshakeWait = 7 * time.Second

type remoteTransport struct {
	client  *Client
	pushed  func(Push)
	forward func([]byte)
	conn    *dtx.Conn
	owner   context.Context
	enabled bool
	access  sync.Mutex
	pending []*pendingRead
	drained chan struct{}
}

func DialRemote(ctx, owner context.Context, device *coredevice.Device, display func() int, pushed func(Push)) (*Client, error) {
	if proxy := device.Proxy(); proxy != nil {
		return dialProxy(ctx, proxy, display, pushed)
	}
	return dialRemote(ctx, owner, device, display, pushed, nil)
}

func dialRemote(ctx, owner context.Context, device *coredevice.Device, display func() int, pushed func(Push), forward func([]byte)) (_ *Client, err error) {
	// axauditd starts DTX on a remoteAXService connection without reading an
	// RSDCheckin (24B5110a axauditd 0x10000d214..0x10000d310).
	conn, err := device.DialService(ctx, remoteService)
	if err != nil {
		return nil, E.Cause(err, "accessibility: connect remoteAXService")
	}
	dtxConn, err := dtx.NewConn(owner, conn, func(event dtx.Event) (any, bool) {
		// Accessibility Inspector answers 7 (Xcode 27.1 27A9275
		// AccessibilityAuditDeviceManager -[XDMDevice hostApiVersion] 0x2954).
		if event.Selector == "hostAPIVersion" {
			return int64(7), true
		}
		if event.Selector == "_notifyOfPublishedCapabilities:" {
			return nil, true
		}
		return nil, false
	})
	if err != nil {
		return nil, E.Cause(err, "accessibility: initialize DTX")
	}
	t := &remoteTransport{conn: dtxConn, owner: owner, pushed: pushed, forward: forward}
	c := newClient(ctx, t, display)
	t.client = c
	c.mu.Lock()
	go t.readLoop()
	defer func() {
		c.mu.Unlock()
		if err != nil {
			err = E.Append(err, c.Close(), func(err error) error {
				return E.Cause(err, "accessibility: stop remote AX")
			})
		}
	}()
	handshake, cancelHandshake := context.WithTimeout(c.ctx, handshakeWait)
	_, err = dtxConn.Invoke(handshake, 0, "deviceAPIVersion")
	cancelHandshake()
	if errors.Is(err, context.DeadlineExceeded) && c.ctx.Err() == nil {
		return nil, &StallError{Reason: "no answer to deviceAPIVersion within " + handshakeWait.String()}
	}
	if cause := context.Cause(c.ctx); cause != nil {
		return nil, cause
	}
	if err != nil {
		return nil, E.Cause(err, "accessibility: invoke deviceAPIVersion")
	}
	// AXAuditDevicesAppRemoteServer drops processDataFromHost: data until
	// clientNeedsAccessibility: true, which also starts pushing the cached tree
	// (24A446 AccessibilityAudit 0x24fe0b45c, 0x24fe0b5e4..0x24fe0b61c).
	if err = dtxConn.Notify(owner, 0, "clientNeedsAccessibility:", true); err != nil {
		return nil, E.Cause(err, "accessibility: notify clientNeedsAccessibility:")
	}
	t.enabled = true
	if err = context.Cause(c.ctx); err != nil {
		return nil, err
	}
	return c, nil
}

const closeWait = 200 * time.Millisecond

// clientNeedsAccessibility: false clears the server's cache manager and
// cancels the connection (24B5110a AccessibilityAudit
// 0x253f9c578..0x253f9c5a8, 0x253f9be80..0x253f9be90), while a lost
// socket only clears the connection (24B5110a AccessibilityAudit
// 0x253f9bc3c..0x253f9bce4) and leaves the server, its cache manager and
// the manager's _transportChannel retaining each other (24B5110a
// AccessibilityPlatformTranslation 0x253fe4994..0x253fe49a8).
func (t *remoteTransport) Close() error {
	var err error
	if t.enabled {
		ctx, cancel := context.WithTimeout(t.owner, closeWait)
		if err = t.conn.Notify(ctx, 0, "clientNeedsAccessibility:", false); err != nil {
			err = E.Cause(err, "accessibility: notify clientNeedsAccessibility: false")
		} else {
			select {
			case <-t.conn.Done():
			case <-ctx.Done():
				err = E.New("accessibility: the device kept the connection open after clientNeedsAccessibility: false")
			}
		}
		cancel()
	}
	t.conn.Close()
	return err
}

// AXP responses carry the request type but no identifier (24A446
// AccessibilityPlatformTranslation -[AXPTranslatorResponse encodeWithCoder:]
// 0x24fe59764), and axauditd serves requests one after another on its main
// queue (24B5110a AccessibilityAudit 0x253f9c670..0x253f9c67c).
func (t *remoteTransport) exchange(ctx context.Context, requests []remoteRequest) ([]remoteResponse, error) {
	wait := exchangeWait(requests)
	if err := t.drain(ctx, wait); err != nil {
		return nil, err
	}
	send := ctx
	if t.forward != nil {
		var cancel context.CancelFunc
		send, cancel = context.WithTimeout(t.owner, wait)
		defer cancel()
	}
	reads := make([]*pendingRead, 0, len(requests))
	for _, request := range requests {
		if err := context.Cause(ctx); err != nil {
			return nil, err
		}
		data, err := request.marshal()
		if err != nil {
			return nil, err
		}
		read := &pendingRead{request: request, sent: time.Now(), response: make(chan remoteResponse, 1)}
		reads = append(reads, read)
		t.access.Lock()
		t.pending = append(t.pending, read)
		t.access.Unlock()
		if err = t.conn.Notify(send, 0, "processDataFromHost:", data); err != nil {
			if ctx.Err() != nil {
				err = context.Cause(ctx)
			}
			t.client.cancel(err)
			return nil, err
		}
	}
	stalled := time.NewTimer(wait)
	defer stalled.Stop()
	responses := make([]remoteResponse, len(reads))
	for index, read := range reads {
		select {
		case responses[index] = <-read.response:
		case <-ctx.Done():
			return nil, context.Cause(ctx)
		case <-stalled.C:
			t.access.Lock()
			queued := len(t.pending)
			t.access.Unlock()
			return nil, &StallError{PID: read.request.pid(), Reason: F.ToString("no answer to ", len(reads)-index, " of ", len(reads), " requests within ", wait,
				"; the first unanswered is ", read.describe(), "; ", queued, " requests of this connection are unanswered")}
		}
	}
	return responses, nil
}

func (t *remoteTransport) drain(ctx context.Context, wait time.Duration) error {
	t.access.Lock()
	if len(t.pending) == 0 {
		t.access.Unlock()
		return nil
	}
	head := t.pending[0]
	queued := len(t.pending)
	if t.drained == nil {
		t.drained = make(chan struct{})
	}
	drained := t.drained
	t.access.Unlock()
	timer := time.NewTimer(wait)
	defer timer.Stop()
	select {
	case <-drained:
		return nil
	case <-ctx.Done():
		return context.Cause(ctx)
	case <-timer.C:
		return &StallError{PID: head.request.pid(), Reason: F.ToString("the ", queued, " requests an earlier read left unanswered got no answer within ", wait,
			" more; the first of them is ", head.describe())}
	}
}

func exchangeWait(requests []remoteRequest) time.Duration {
	wait := 3*time.Second + time.Duration(len(requests))*6*time.Millisecond
	if slices.ContainsFunc(requests, remoteRequest.heavy) {
		wait += 4 * time.Second
	}
	return wait
}

type pendingRead struct {
	request  remoteRequest
	sent     time.Time
	response chan remoteResponse
}

func (r *pendingRead) describe() string {
	return r.request.describe() + ", sent " + time.Since(r.sent).Round(time.Millisecond).String() + " ago"
}

func (t *remoteTransport) readLoop() {
	for {
		event, err := t.conn.Receive(context.Background())
		if err == nil {
			err = t.receive(event)
		}
		if err != nil {
			t.client.cancel(err)
			return
		}
	}
}

func (t *remoteTransport) receive(event dtx.Event) error {
	if event.Selector != "processDataFromRemoteDevice:" {
		return nil
	}
	for _, argument := range event.Arguments {
		data, ok := argument.([]byte)
		if !ok {
			return E.New("accessibility: remote AX response is not archived data")
		}
		message, err := decodeResponse(data)
		if err != nil {
			return err
		}
		if message.notification != 0 || message.kind == requestTree {
			if t.forward != nil {
				t.forward(data)
			} else {
				t.client.push(message, t.pushed)
			}
			continue
		}
		t.access.Lock()
		if len(t.pending) == 0 {
			t.access.Unlock()
			return E.New("accessibility: a response of request type ", message.kind, " came with no request pending")
		}
		head := t.pending[0]
		if head.request.kind != message.kind || message.kind == requestAttribute && head.request.attribute != message.attribute {
			t.access.Unlock()
			return E.New("accessibility: a response of request type ", message.kind, " and attribute ", message.attribute,
				" came for request type ", head.request.kind, " and attribute ", head.request.attribute)
		}
		t.pending = t.pending[1:]
		if len(t.pending) == 0 && t.drained != nil {
			close(t.drained)
			t.drained = nil
		}
		t.access.Unlock()
		if t.forward != nil {
			message.archive = data
		}
		head.response <- message.remoteResponse
	}
	return nil
}

type incoming struct {
	remoteResponse
	fields                        map[string]any
	kind, attribute, notification uint64
}

func decodeResponse(data []byte) (incoming, error) {
	decoded, err := dtx.UnmarshalArchive(data)
	if err != nil {
		return incoming{}, err
	}
	response, ok := decoded.(map[string]any)
	if !ok || response["$class"] != "AXPTranslatorResponse" {
		return incoming{}, E.New("accessibility: invalid remote AX response")
	}
	kind, kindOK := unsigned(response["associatedRequestType"])
	attribute, attrOK := unsigned(response["attribute"])
	code, codeOK := unsigned(response["error"])
	notification, notificationOK := unsigned(response["notification"])
	if !kindOK || !attrOK || !codeOK || !notificationOK {
		return incoming{}, E.New("accessibility: invalid remote AX response metadata")
	}
	return incoming{
		remoteResponse: remoteResponse{value: response["resultData"], code: code},
		fields:         response, kind: kind, attribute: attribute, notification: notification,
	}, nil
}

func (c *Client) push(message incoming, pushed func(Push)) {
	if message.notification != 0 {
		if pushed != nil {
			pushed(pushedNotification(message.notification, message.fields))
		}
	} else {
		c.receiveScreenViewingNotifications(message.value)
		if pushed != nil {
			pushed(pushedTree(message.value))
		}
	}
}
