package platform_test

import (
	"errors"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"

	"github.com/xtls/xray-core/common"
	. "github.com/xtls/xray-core/common/platform"
)

func TestNormalizeEnvName(t *testing.T) {
	cases := []struct {
		input  string
		output string
	}{
		{
			input:  "a",
			output: "A",
		},
		{
			input:  "a.a",
			output: "A_A",
		},
		{
			input:  "A.A.B",
			output: "A_A_B",
		},
	}
	for _, test := range cases {
		if v := NormalizeEnvName(test.input); v != test.output {
			t.Error("unexpected output: ", v, " want ", test.output)
		}
	}
}

func TestEnvFlag(t *testing.T) {
	v := EnvFlag{
		Name: "xxxxx.y",
	}.GetValueAsInt(10)
	if v != 10 {
		t.Error("env value: ", v)
	}
}

func TestGetAssetLocation(t *testing.T) {
	exec, err := os.Executable()
	common.Must(err)

	loc := GetAssetLocation("t")
	if filepath.Dir(loc) != filepath.Dir(exec) {
		t.Error("asset dir: ", loc, " not in ", exec)
	}

	os.Setenv("xray.location.asset", "/xray")
	if runtime.GOOS == "windows" {
		if v := GetAssetLocation("t"); v != "\\xray\\t" {
			t.Error("asset loc: ", v)
		}
	} else {
		if v := GetAssetLocation("t"); v != "/xray/t" {
			t.Error("asset loc: ", v)
		}
	}
}

func TestResolveLuaFile(t *testing.T) {
	workingDir := t.TempDir()
	t.Chdir(workingDir)
	executable, err := os.Executable()
	common.Must(err)
	file, err := os.CreateTemp(filepath.Dir(executable), "lua-*.lua")
	common.Must(err)
	common.Must(file.Close())
	defer os.Remove(file.Name())

	name := filepath.Base(file.Name())
	paths := []string{
		filepath.Join(t.TempDir(), name),
		filepath.Join(t.TempDir(), name),
		filepath.Join(workingDir, name),
		file.Name(),
	}
	t.Setenv(ConfdirLocation, filepath.Dir(paths[0]))
	t.Setenv(ConfigLocation, filepath.Dir(paths[1]))
	for _, path := range paths[:3] {
		common.Must(os.WriteFile(path, nil, 0o600))
	}
	for i, path := range paths {
		paths[i], err = filepath.EvalSymlinks(path)
		common.Must(err)
	}
	if got, err := ResolveLuaFile(paths[2]); err != nil || got != paths[2] {
		t.Fatalf("absolute path = %q, %v; want %q", got, err, paths[2])
	}
	for i, want := range paths {
		if i == 2 {
			t.Setenv(ConfdirLocation, "")
			t.Setenv(ConfigLocation, "")
		}
		if got, err := ResolveLuaFile(name); err != nil || got != want {
			t.Fatalf("resolved path = %q, %v; want %q", got, err, want)
		}
		common.Must(os.Remove(want))
	}
	if _, err := ResolveLuaFile(name); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("missing file error = %v", err)
	}

	t.Setenv(ConfdirLocation, filepath.Dir(paths[0]))
	t.Setenv(ConfigLocation, filepath.Dir(paths[1]))
	common.Must(os.Mkdir(paths[0], 0o700))
	common.Must(os.WriteFile(paths[1], nil, 0o600))
	for _, path := range []string{"", name, filepath.Join(t.TempDir(), name)} {
		if _, err := ResolveLuaFile(path); err == nil {
			t.Fatalf("accepted invalid path %q", path)
		}
	}
}

func TestResolveLuaFileSymlink(t *testing.T) {
	for _, tc := range []struct {
		link, target string
		valid        bool
	}{
		{"alias.lua", "data.dat", false},
		{"alias.dat", "script.lua", true},
	} {
		t.Run(tc.link, func(t *testing.T) {
			dir, err := filepath.EvalSymlinks(t.TempDir())
			common.Must(err)
			target := filepath.Join(dir, tc.target)
			common.Must(os.WriteFile(target, nil, 0o600))
			link := filepath.Join(dir, tc.link)
			if err := os.Symlink(tc.target, link); err != nil {
				if runtime.GOOS == "windows" {
					t.Skipf("cannot create symlinks: %v", err)
				}
				t.Fatal(err)
			}
			got, err := ResolveLuaFile(link)
			if tc.valid {
				if err != nil || got != target {
					t.Fatalf("ResolveLuaFile(%q) = %q, %v; want %q", link, got, err, target)
				}
			} else if err == nil || got != "" || !strings.Contains(err.Error(), "Lua file extension must be .lua") {
				t.Fatalf("ResolveLuaFile(%q) = %q, %v; want .lua extension error", link, got, err)
			}
		})
	}
}

func TestEnvLookupSource(t *testing.T) {
	flag := NewEnvFlag("xray.test.lookup.source")
	if got := flag.LookupSource(); got != EnvMissing {
		t.Fatalf("unset source = %q", got)
	}
	if flag.GetValue(nil) != "" {
		t.Fatal("unexpected value for an unset flag")
	}

	t.Setenv(flag.AltName, "alternate-secret")
	if flag.LookupSource() != EnvAlternate || flag.GetValue(nil) != "alternate-secret" {
		t.Fatal("alternate lookup failed")
	}
	t.Setenv(flag.Name, "primary-secret")
	if flag.LookupSource() != EnvPrimary || flag.GetValue(nil) != "primary-secret" {
		t.Fatal("primary lookup failed")
	}
	t.Setenv(flag.Name, "")
	if flag.LookupSource() != EnvPrimary || flag.GetValue(func() string { return "default" }) != "" {
		t.Fatal("explicitly empty value must take precedence")
	}
}

func TestMalformedEnvNames(t *testing.T) {
	const alt = "XRAY_TEST_VALID_ALT"
	t.Setenv(alt, "alternate")
	for _, name := range []string{"", " \t ", "bad=secret", "bad\x00key", alt + "\r\n"} {
		flag := NewEnvFlag(name)
		if flag.AltName != "" || flag.LookupSource() != EnvInvalid {
			t.Fatal("malformed name accepted or exposed by diagnostics")
		}
		if flag.GetValue(func() string { return "fallback" }) != "fallback" || flag.GetValueAsInt(42) != 42 {
			t.Fatal("malformed name bypassed defaults")
		}
		flag.AltName = alt
		if flag.LookupSource() != EnvAlternate || flag.GetValue(nil) != "alternate" {
			t.Fatal("valid explicit alternate was ignored")
		}
	}
	flag := EnvFlag{Name: "xray.test.missing", AltName: "bad=secret"}
	if flag.LookupSource() != EnvInvalid {
		t.Fatal("invalid alternate accepted")
	}
}

func TestEnvIntBoundaries(t *testing.T) {
	flag := NewEnvFlag("xray.test.int.boundary")
	for _, tc := range []struct {
		value string
		want  int
	}{
		{"-2147483648", -2147483648}, {"2147483647", 2147483647},
		{"-2147483649", 42}, {"2147483648", 42}, {"", 42}, {"1.2", 42},
	} {
		t.Setenv(flag.Name, tc.value)
		if got := flag.GetValueAsInt(42); got != tc.want {
			t.Errorf("GetValueAsInt(%q) = %d, want %d", tc.value, got, tc.want)
		}
	}
}
