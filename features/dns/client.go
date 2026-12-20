package dns

import (
	"context"
	stderrors "errors"
	"reflect"

	"github.com/xtls/xray-core/common/errors"
	"github.com/xtls/xray-core/common/net"
	"github.com/xtls/xray-core/common/serial"
	"github.com/xtls/xray-core/features"
)

// IPOption is an object for IP query options.
type IPOption struct {
	IPv4Enable bool
	IPv6Enable bool
	FakeEnable bool
}

// Client is a Xray feature for querying DNS information.
//
// xray:api:stable
type Client interface {
	features.Feature

	// LookupIP returns IP address for the given domain. IPs may contain IPv4 and/or IPv6 addresses.
	LookupIP(domain string, option IPOption) ([]net.IP, uint32, error)
}

// ContextClient optionally supports canceling an in-flight DNS lookup.
type ContextClient interface {
	Client
	LookupIPContext(ctx context.Context, domain string, option IPOption) ([]net.IP, uint32, error)
}

// ClientType returns the type of Client interface. Can be used for implementing common.HasType.
//
// xray:api:beta
func ClientType() interface{} {
	return (*Client)(nil)
}

// ErrEmptyResponse indicates that DNS query succeeded but no answer was returned.
var ErrEmptyResponse = errors.New("empty response")

const DefaultTTL = 300

type RCodeError uint16

func (e RCodeError) Error() string {
	return serial.Concat("rcode: ", uint16(e))
}

func (RCodeError) IP() net.IP {
	panic("Calling IP() on a RCodeError.")
}

func (RCodeError) Domain() string {
	panic("Calling Domain() on a RCodeError.")
}

func (RCodeError) Family() net.AddressFamily {
	panic("Calling Family() on a RCodeError.")
}

func (e RCodeError) String() string {
	return e.Error()
}

var _ net.Address = (*RCodeError)(nil)

// RCodeFromError returns the DNS response code at the end of a single error
// chain, or zero if there is no code.
func RCodeFromError(err error) uint16 {
	for ; err != nil; err = stderrors.Unwrap(err) {
		if code, ok := err.(RCodeError); ok {
			return uint16(code)
		}
		// A wrapper can hold a typed nil whose Unwrap would dereference it.
		if v := reflect.ValueOf(err); v.Kind() == reflect.Pointer && v.IsNil() {
			return 0
		}
	}
	return 0
}
