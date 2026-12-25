package lockdown

import (
	"crypto/tls"

	E "github.com/sagernet/sing/common/exceptions"

	"howett.net/plist"
)

var ErrNotPairRecord = E.New("lockdown: not a pair record")

type PairRecord struct {
	HostID      string
	SystemBUID  string
	UDID        string
	Certificate tls.Certificate
}

// jitterbugpair writes the usbmuxd pair record with the device's UDID added
// (Jitterbug b0449f1, JitterbugPair/main.c:162-184; libimobiledevice c6f89de,
// common/userpref.c:322-341).
type pairRecordFile struct {
	HostID          string `plist:"HostID"`
	SystemBUID      string `plist:"SystemBUID"`
	UDID            string `plist:"UDID"`
	HostCertificate []byte `plist:"HostCertificate"`
	HostPrivateKey  []byte `plist:"HostPrivateKey"`
}

func ParsePairRecord(data []byte) (*PairRecord, error) {
	var file pairRecordFile
	_, err := plist.Unmarshal(data, &file)
	if err != nil || file.HostID == "" || len(file.HostCertificate) == 0 {
		return nil, ErrNotPairRecord
	}
	certificate, err := tls.X509KeyPair(file.HostCertificate, file.HostPrivateKey)
	if err != nil {
		return nil, E.Cause(err, "load pair record certificate")
	}
	return &PairRecord{
		HostID:      file.HostID,
		SystemBUID:  file.SystemBUID,
		UDID:        file.UDID,
		Certificate: certificate,
	}, nil
}
