package accessibility

import (
	"context"
	"time"

	F "github.com/sagernet/sing/common/format"
	"github.com/swipt-automation/libcoredevice/internal/dtx"
)

const (
	localWait      = 2500 * time.Millisecond
	localHeavyWait = 6 * time.Second
)

// AXRuntime folds Mach send and receive timeouts into -25216, which AXPTranslator
// reports as error 10 where it keeps the AX error (24A446 AXRuntime
// 0x18f82e160..0x18f82e1a4; 24A446 AccessibilityPlatformTranslation
// 0x24fe47d48, 0x24fe47dc8).
const errorTimedOut = 10

// Before the app is ready to be probed, UIAccessibility returns -25218
// from the attribute callbacks (20H392 0x19dadfb1c, 0x19dae28f8). AXPTranslator
// maps it to 18 (20H392 AccessibilityPlatformTranslation 0x1fbc13bc0).
const errorAppNotReady = 18

// AXPTranslator is a process-wide singleton. On iOS 17.3.1 a press on a
// stopped Calculator waited past 23 s with a 6 s AX messaging timeout, then
// pressed the button when Calculator resumed. AXElement.press can perform
// several synchronous AX operations (21H16 AXRuntime 0x1b9defcd8..0x1b9defd3c).
var localTranslator = make(chan struct{}, 1)

type Translator interface {
	Process(request []byte, wait time.Duration) ([]byte, error)
	Close() error
}

type localTransport struct {
	Translator
}

func OpenLocal(ctx context.Context, translator Translator, display func() int) *Client {
	return newClient(ctx, &localTransport{translator}, display)
}

func (t *localTransport) exchange(ctx context.Context, requests []remoteRequest) ([]remoteResponse, error) {
	responses := make([]remoteResponse, len(requests))
	for i, request := range requests {
		wait := localWait
		if request.heavy() {
			wait = localHeavyWait
		}
		response, err := t.await(ctx, request, wait)
		if err != nil {
			return nil, err
		}
		if response.code == errorTimedOut {
			detail := F.ToString("no answer within ", wait, " to ", request.describe())
			if request.kind == requestAction || request.kind == requestSet {
				detail += "; the action may have been performed"
			}
			return nil, &StallError{PID: request.pid(), Reason: detail}
		}
		responses[i] = response
	}
	return responses, nil
}

func (t *localTransport) await(ctx context.Context, request remoteRequest, wait time.Duration) (remoteResponse, error) {
	limit, cancel := context.WithTimeout(ctx, wait)
	defer cancel()
	deadline, _ := limit.Deadline()
	select {
	case localTranslator <- struct{}{}:
	case <-limit.Done():
		if err := context.Cause(ctx); err != nil {
			return remoteResponse{}, err
		}
		return remoteResponse{}, &StallError{PID: request.pid(), Reason: F.ToString("the previous accessibility request is still running; ", request.describe(), " was not sent")}
	}

	type reply struct {
		response remoteResponse
		err      error
	}
	done := make(chan reply, 1)
	go func() {
		defer func() { <-localTranslator }()
		for limit.Err() == nil {
			response, err := t.process(request, time.Until(deadline))
			if err != nil || response.code != errorAppNotReady || request.kind != requestAttribute && request.kind != requestAttributes {
				done <- reply{response, err}
				return
			}
			select {
			case <-limit.Done():
				return
			case <-time.After(50 * time.Millisecond):
			}
		}
	}()
	select {
	case result := <-done:
		return result.response, result.err
	case <-limit.Done():
		if err := context.Cause(ctx); err != nil {
			return remoteResponse{}, err
		}
		return remoteResponse{code: errorTimedOut}, nil
	}
}

func (t *localTransport) process(request remoteRequest, wait time.Duration) (remoteResponse, error) {
	// For request type 2, objectWithAXAttribute: drops the AX error, so a messaging
	// timeout answers error 0. Type 5 maps attribute 6 to 3003 for the batch read and
	// converts its AX error, -25216 to 10 (21H16 AccessibilityPlatformTranslation
	// 0x214cae658..0x214cae6bc, 0x214cad114..0x214cad148, 0x214cba218).
	bundleID := request.kind == requestAttribute && request.attribute == attributeBundleIdentifier
	if bundleID {
		request = remoteRequest{kind: requestAttributes, object: request.object, params: map[string]any{
			"attributes": []any{int64(attributeBundleIdentifier)},
		}}
	}
	data, err := request.marshal()
	if err != nil {
		return remoteResponse{}, err
	}
	reply, err := t.Process(data, wait)
	if err != nil {
		return remoteResponse{}, err
	}
	decoded, err := dtx.UnmarshalArchive(reply)
	if err != nil {
		return remoteResponse{}, err
	}
	response := decoded.(map[string]any)
	code, _ := unsigned(response["error"])
	value := response["resultData"]
	if bundleID {
		values, _ := value.(map[any]any)
		value = values[uint64(attributeBundleIdentifier)]
	}
	return remoteResponse{value: value, code: code}, nil
}
