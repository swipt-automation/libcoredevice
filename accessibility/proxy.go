package accessibility

import (
	"context"
	"net"

	E "github.com/sagernet/sing/common/exceptions"
	"github.com/swipt-automation/libcoredevice/internal/dtx"
	"github.com/swipt-automation/libcoredevice/proxy"
)

const (
	subscribeMethod = "accessibility"
	batchMethod     = "accessibility.batch"
)

func init() {
	proxy.RegisterError("accessibility.stalled", ErrStalled)
}

type subscription struct {
	ID         uint64
	Generation uint64
}

type batchRequest struct {
	ID       uint64
	Requests [][]byte
}

type batchReply struct {
	Responses [][]byte
	Stall     *StallError
}

type proxyTransport struct {
	subscription
	proxy  *proxy.Client
	stream net.Conn
}

func dialProxy(ctx context.Context, peer *proxy.Client, display func() int, pushed func(Push)) (*Client, error) {
	t := &proxyTransport{proxy: peer}
	stream, err := peer.Open(ctx, subscribeMethod, nil, &t.subscription)
	if err != nil {
		return nil, E.Cause(err, "accessibility: subscribe")
	}
	t.stream = stream
	c := newClient(ctx, t, display)
	go func() {
		err := t.receive(c, pushed)
		c.mu.Lock()
		c.cancel(err)
		c.mu.Unlock()
	}()
	return c, nil
}

func (t *proxyTransport) receive(c *Client, pushed func(Push)) error {
	for {
		var data []byte
		if err := proxy.Read(t.stream, &data); err != nil {
			return E.Cause(err, "accessibility: receive push")
		}
		message, err := decodeResponse(data)
		if err != nil {
			return err
		}
		c.push(message, pushed)
	}
}

func (c *Client) Generation() uint64 {
	if t, ok := c.transport.(*proxyTransport); ok {
		return t.Generation
	}
	return 0
}

func (t *proxyTransport) Close() error {
	return t.stream.Close()
}

func (t *proxyTransport) exchange(ctx context.Context, requests []remoteRequest) ([]remoteResponse, error) {
	batch := batchRequest{ID: t.ID, Requests: make([][]byte, len(requests))}
	for i, request := range requests {
		data, err := request.marshal()
		if err != nil {
			return nil, err
		}
		batch.Requests[i] = data
	}
	var reply batchReply
	if err := t.proxy.Call(ctx, batchMethod, batch, &reply); err != nil {
		return nil, E.Cause(err, "accessibility: exchange")
	}
	if reply.Stall != nil {
		return nil, reply.Stall
	}
	if len(reply.Responses) != len(requests) {
		return nil, E.New("accessibility: received ", len(reply.Responses), " replies to ", len(requests), " requests")
	}
	responses := make([]remoteResponse, len(requests))
	for i, data := range reply.Responses {
		message, err := decodeResponse(data)
		if err != nil {
			return nil, err
		}
		responses[i] = message.remoteResponse
	}
	return responses, nil
}

func decodeRequest(data []byte) (remoteRequest, error) {
	value, err := dtx.UnmarshalArchive(data)
	if err != nil {
		return remoteRequest{}, err
	}
	fields, ok := value.(map[string]any)
	if !ok || fields["$class"] != "AXPTranslatorRequest" {
		return remoteRequest{}, E.New("accessibility: invalid request")
	}
	kind, _ := unsigned(fields["requestType"])
	switch kind {
	case requestApplication, requestAttribute, requestFrontmost, requestAttributes, requestHitTest, requestAction, requestSet, requestSupportedActions:
	default:
		return remoteRequest{}, E.New("accessibility: unsupported request type ", kind)
	}
	request := remoteRequest{kind: kind, params: fields["parameters"], archive: data}
	request.attribute, _ = unsigned(fields["attributeType"])
	if obj, ok := parseTranslation(fields["translation"]); ok {
		request.object = &obj
	}
	return request, nil
}
