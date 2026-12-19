package platform // import "github.com/xtls/xray-core/common/platform"

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"strings"
)

const (
	ConfigLocation  = "xray.location.config"
	ConfdirLocation = "xray.location.confdir"
	AssetLocation   = "xray.location.asset"
	CertLocation    = "xray.location.cert"

	UseReadV         = "xray.buf.readv"
	UseFreedomSplice = "xray.buf.splice"
	UseVmessPadding  = "xray.vmess.padding"
	UseCone          = "xray.cone.disabled"
	UseStrictJSON    = "xray.json.strict"

	BufferSize           = "xray.ray.buffer.size"
	BrowserDialerAddress = "xray.browser.dialer"
	XUDPLog              = "xray.xudp.show"
	XUDPBaseKey          = "xray.xudp.basekey"

	TunFdKey = "xray.tun.fd"
)

type EnvFlag struct {
	Name    string
	AltName string
}

func NewEnvFlag(name string) EnvFlag {
	return EnvFlag{
		Name:    name,
		AltName: NormalizeEnvName(name),
	}
}

// EnvLookupSource reports which name matched without exposing names or values.
type EnvLookupSource string

const (
	EnvInvalid   EnvLookupSource = "invalid"
	EnvMissing   EnvLookupSource = "missing"
	EnvPrimary   EnvLookupSource = "primary"
	EnvAlternate EnvLookupSource = "alternate"
)

func validEnvName(name string) bool {
	return strings.TrimSpace(name) != "" && !strings.ContainsAny(name, "=\x00\r\n")
}

func (f EnvFlag) lookup() (string, EnvLookupSource) {
	source := EnvMissing
	if !validEnvName(f.Name) {
		source = EnvInvalid
	} else if v, found := os.LookupEnv(f.Name); found {
		return v, EnvPrimary
	}
	if f.AltName != "" && f.AltName != f.Name {
		if !validEnvName(f.AltName) {
			source = EnvInvalid
		} else if v, found := os.LookupEnv(f.AltName); found {
			return v, EnvAlternate
		}
	}
	return "", source
}

// LookupSource follows GetValue's precedence, including explicitly empty
// values. It never invokes a default function or a reload handler.
func (f EnvFlag) LookupSource() EnvLookupSource {
	_, source := f.lookup()
	return source
}

func (f EnvFlag) GetValue(defaultValue func() string) string {
	v, source := f.lookup()
	if source == EnvPrimary || source == EnvAlternate || defaultValue == nil {
		return v
	}
	return defaultValue()
}

func (f EnvFlag) GetValueAsInt(defaultValue int) int {
	s, _ := f.lookup()
	v, err := strconv.ParseInt(s, 10, 32)
	if err != nil {
		return defaultValue
	}
	return int(v)
}

func NormalizeEnvName(name string) string {
	if !validEnvName(name) {
		return ""
	}
	return strings.ReplaceAll(strings.ToUpper(strings.TrimSpace(name)), ".", "_")
}

func getExecutableDir() string {
	exec, err := os.Executable()
	if err != nil {
		return ""
	}
	return filepath.Dir(exec)
}

func GetConfigurationPath() string {
	configPath := NewEnvFlag(ConfigLocation).GetValue(getExecutableDir)
	return filepath.Join(configPath, "config.json")
}

// GetConfDirPath reads "xray.location.confdir"
func GetConfDirPath() string {
	configPath := NewEnvFlag(ConfdirLocation).GetValue(func() string { return "" })
	return configPath
}

// ResolveLuaFile finds a local .lua script and returns its resolved absolute path.
// Relative paths: XRAY_LOCATION_CONFDIR > XRAY_LOCATION_CONFIG > working dir > executable dir.
func ResolveLuaFile(path string) (string, error) {
	if path == "" {
		return "", errors.New("Lua file path is empty")
	}
	paths := []string{path}
	if !filepath.IsAbs(path) {
		paths = nil
		for _, dir := range []string{
			GetConfDirPath(),
			NewEnvFlag(ConfigLocation).GetValue(func() string { return "" }),
			".",
			getExecutableDir(),
		} {
			if dir != "" {
				paths = append(paths, filepath.Join(dir, path))
			}
		}
	}
	path, err := resolveFile(paths)
	if err != nil {
		return "", err
	}
	return resolveLuaTarget(path)
}

func resolveLuaTarget(path string) (string, error) {
	path, err := filepath.EvalSymlinks(path)
	if err != nil {
		return "", fmt.Errorf("failed to resolve Lua file symlinks: %w", err)
	}
	if filepath.Ext(path) != ".lua" {
		return "", errors.New("Lua file extension must be .lua")
	}
	return path, nil
}

func resolveFile(paths []string) (string, error) {
	var tried []string
	for _, path := range paths {
		path, err := filepath.Abs(path)
		if err != nil {
			return "", fmt.Errorf("failed to resolve file path: %w", err)
		}
		tried = append(tried, path)
		info, err := os.Stat(path)
		if errors.Is(err, os.ErrNotExist) {
			continue
		}
		if err != nil {
			return "", fmt.Errorf("failed to inspect file %q: %w", path, err)
		}
		if !info.Mode().IsRegular() {
			return "", fmt.Errorf("file is not a regular file: %s", path)
		}
		return path, nil
	}
	return "", fmt.Errorf("file not found; tried %q: %w", tried, os.ErrNotExist)
}
