package misagent

import (
	"context"
	"encoding/asn1"
	"fmt"
	"net"
	"time"

	E "github.com/sagernet/sing/common/exceptions"
	"github.com/swipt-automation/libcoredevice/internal/plistconn"

	"howett.net/plist"
)

const Service = "com.apple.misagent"

type Profile struct {
	Name           string
	UUID           string
	TeamIdentifier []string
	CreationDate   time.Time
	ExpirationDate time.Time
}

// CopyAll answers Status 0 and, in Payload, each installed profile as bytes
// that hold its property list (pymobiledevice3 9537c0a,
// pymobiledevice3/services/misagent.py:14-16, 76-87).
func Profiles(ctx context.Context, conn net.Conn) ([]Profile, error) {
	var reply map[string]any
	err := plistconn.New(conn).Request(ctx, map[string]any{"MessageType": "CopyAll", "ProfileType": "Provisioning"}, &reply)
	if err != nil {
		return nil, E.Cause(err, "misagent: list profiles")
	}
	if status := reply["Status"]; status != uint64(0) && status != int64(0) {
		return nil, E.New("misagent: list profiles: status ", fmt.Sprint(status))
	}
	payload, _ := reply["Payload"].([]any)
	profiles := make([]Profile, 0, len(payload))
	for _, item := range payload {
		signed, _ := item.([]byte)
		content, err := signedContent(signed)
		if err != nil {
			return nil, E.Cause(err, "misagent: read a profile")
		}
		var profile Profile
		if _, err = plist.Unmarshal(content, &profile); err != nil {
			return nil, E.Cause(err, "misagent: read a profile")
		}
		profiles = append(profiles, profile)
	}
	return profiles, nil
}

func signedContent(signed []byte) ([]byte, error) {
	var info struct {
		Type    asn1.ObjectIdentifier
		Content asn1.RawValue `asn1:"explicit,tag:0"`
	}
	if _, err := asn1.Unmarshal(signed, &info); err != nil {
		return nil, err
	}
	var data struct {
		Version          int
		DigestAlgorithms asn1.RawValue
		Encapsulated     struct {
			Type    asn1.ObjectIdentifier
			Content []byte `asn1:"explicit,tag:0"`
		}
		Certificates asn1.RawValue `asn1:"optional,tag:0"`
		CRLs         asn1.RawValue `asn1:"optional,tag:1"`
		SignerInfos  asn1.RawValue
	}
	if _, err := asn1.Unmarshal(info.Content.Bytes, &data); err != nil {
		return nil, err
	}
	if len(data.Encapsulated.Content) == 0 {
		return nil, E.New("no signed content")
	}
	return data.Encapsulated.Content, nil
}
