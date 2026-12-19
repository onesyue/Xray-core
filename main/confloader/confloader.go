package confloader

import (
	"context"
	"io"
	"os"
	"reflect"

	"github.com/xtls/xray-core/common/errors"
)

type (
	configFileLoader func(string) (io.Reader, error)
)

var EffectiveConfigFileLoader configFileLoader

// LoadConfig reads from a path/url/stdin
// actual work is in external module
func LoadConfig(file string) (io.Reader, error) {
	if EffectiveConfigFileLoader == nil {
		errors.LogInfo(context.Background(), "external config module not loaded, reading from stdin")
		return os.Stdin, CheckReader(os.Stdin)
	}
	r, err := EffectiveConfigFileLoader(file)
	if err != nil {
		return nil, err
	}
	if err := CheckReader(r); err != nil {
		return nil, err
	}
	return r, nil
}

// CheckReader also catches typed nils returned through an io.Reader interface.
func CheckReader(r io.Reader) error {
	v := reflect.ValueOf(r)
	switch v.Kind() {
	case reflect.Invalid:
		return errors.New("nil config reader")
	case reflect.Pointer, reflect.Chan, reflect.Func, reflect.Map, reflect.Slice:
		if v.IsNil() {
			return errors.New("nil config reader")
		}
	}
	return nil
}
