package reality_test

import (
	"context"
	"crypto/ecdh"
	"crypto/rand"
	gotls "crypto/tls"
	"net"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	goreality "github.com/xtls/reality"
	xnet "github.com/xtls/xray-core/common/net"
	"github.com/xtls/xray-core/proxy"
	"github.com/xtls/xray-core/transport/internet/reality"
)

func TestRegisterDialContextInjectionFallbackAndSpliceRawTCPConn(t *testing.T) {
	t.Cleanup(func() {
		reality.RegisterDialContext(nil)
	})
	reality.RegisterDialContext(nil)

	tcpLn, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer tcpLn.Close()
	go serveAndDiscard(tcpLn)

	cfg := &reality.Config{
		Type: "tcp",
		Dest: tcpLn.Addr().String(),
	}
	// Construct a REALITY config BEFORE registering a custom hook to verify dynamic dispatch.
	preBuilt := cfg.GetREALITYConfig()

	// 1. Default nil hook falls back to stdlib net.Dialer and returns a raw *net.TCPConn.
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	defaultConn, err := preBuilt.DialContext(ctx, "tcp", tcpLn.Addr().String())
	if err != nil {
		t.Fatalf("default DialContext failed: %v", err)
	}
	if _, ok := defaultConn.(*net.TCPConn); !ok {
		defaultConn.Close()
		t.Fatalf("default DialContext returned %T, want *net.TCPConn", defaultConn)
	}
	defaultConn.Close()

	// 2. Registering a custom DialContext hook intercepts both pre-built and newly-built configs.
	var customCalls atomic.Int64
	var gotNetwork, gotAddr string
	reality.RegisterDialContext(func(ctx context.Context, network, addr string) (net.Conn, error) {
		customCalls.Add(1)
		gotNetwork = network
		gotAddr = addr
		var d net.Dialer
		// Map logical camouflage hostname to loopback listener without touching DNS.
		if addr == "camouflage.example.invalid:443" {
			addr = tcpLn.Addr().String()
		}
		return d.DialContext(ctx, network, addr)
	})

	for _, rc := range []*struct {
		name string
		dial func(context.Context, string, string) (net.Conn, error)
	}{
		{"pre_built_config", preBuilt.DialContext},
		{"newly_built_config", cfg.GetREALITYConfig().DialContext},
	} {
		c, err := rc.dial(ctx, "tcp", "camouflage.example.invalid:443")
		if err != nil {
			t.Fatalf("%s: custom DialContext failed: %v", rc.name, err)
		}
		if _, ok := c.(*net.TCPConn); !ok {
			c.Close()
			t.Fatalf("%s: custom DialContext returned %T, want *net.TCPConn", rc.name, c)
		}
		c.Close()
	}
	if got := customCalls.Load(); got != 2 {
		t.Fatalf("customCalls = %d, want 2", got)
	}
	if gotNetwork != "tcp" || gotAddr != "camouflage.example.invalid:443" {
		t.Fatalf("got (%q, %q), want (\"tcp\", \"camouflage.example.invalid:443\")", gotNetwork, gotAddr)
	}

	// 3. End-to-end REALITY Server handshake uses custom DialContext for decoy origin AND preserves raw *net.TCPConn unwrap.
	const sni = "www.example.com"
	destLn, err := gotls.Listen("tcp", "127.0.0.1:0", &gotls.Config{
		Certificates: []gotls.Certificate{selfSignedCert(t, sni)},
		MinVersion:   gotls.VersionTLS13,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer destLn.Close()
	go serveAndDiscard(destLn)

	var handshakeDials atomic.Int64
	reality.RegisterDialContext(func(ctx context.Context, network, addr string) (net.Conn, error) {
		handshakeDials.Add(1)
		var d net.Dialer
		return d.DialContext(ctx, network, destLn.Addr().String())
	})

	priv := make([]byte, 32)
	if _, err := rand.Read(priv); err != nil {
		t.Fatal(err)
	}
	key, err := ecdh.X25519().NewPrivateKey(priv)
	if err != nil {
		t.Fatal(err)
	}
	const fakeDest = "uncached-dns-should-not-run.invalid:443"
	for _, alpn := range []string{" 0", " 1", " 2"} {
		goreality.GlobalPostHandshakeRecordsLens.Store(fakeDest+" "+sni+alpn, []int{})
	}
	shortID := []byte{8, 7, 6, 5, 4, 3, 2, 1}
	serverCfg := &reality.Config{
		// Deliberately unresolvable hostname: succeeds ONLY if our custom DialContext hook is used!
		Dest:        fakeDest,
		Type:        "tcp",
		ServerNames: []string{sni},
		PrivateKey:  priv,
		ShortIds:    [][]byte{shortID},
	}

	srvLn, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer srvLn.Close()

	unwrappedTCPCh := make(chan bool, 1)
	go func() {
		c, err := srvLn.Accept()
		if err != nil {
			return
		}
		defer c.Close()
		rc, err := reality.Server(c, serverCfg.GetREALITYConfig())
		if err != nil {
			unwrappedTCPCh <- false
			return
		}
		rawConn, _, _ := proxy.UnwrapRawConn(rc)
		_, isTCP := rawConn.(*net.TCPConn)
		unwrappedTCPCh <- isTCP
		_ = rc.SetDeadline(time.Now().Add(3 * time.Second))
		_, _ = rc.Read(make([]byte, 16))
	}()

	rawClient, err := net.Dial("tcp", srvLn.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	defer rawClient.Close()

	dest := xnet.TCPDestination(xnet.ParseAddress("127.0.0.1"), xnet.Port(srvLn.Addr().(*net.TCPAddr).Port))
	uConn, err := reality.UClient(rawClient, &reality.Config{
		ServerName:  sni,
		Fingerprint: "chrome",
		PublicKey:   key.PublicKey().Bytes(),
		ShortId:     shortID,
	}, ctx, dest)
	if err != nil {
		t.Fatalf("REALITY UClient handshake failed: %v", err)
	}
	uConn.Close()

	if handshakeDials.Load() == 0 {
		t.Fatal("expected REALITY Server handshake to dial decoy via registered DialContext hook")
	}
	if !<-unwrappedTCPCh {
		t.Fatal("authenticated REALITY connection did not unwrap back to raw *net.TCPConn for Linux splice(2)")
	}

	// 4. Resetting RegisterDialContext(nil) restores stdlib net.Dialer fallback.
	reality.RegisterDialContext(nil)
	beforeResetCount := handshakeDials.Load()
	fallbackConn, err := preBuilt.DialContext(ctx, "tcp", tcpLn.Addr().String())
	if err != nil {
		t.Fatalf("nil-reset fallback DialContext failed: %v", err)
	}
	fallbackConn.Close()
	if handshakeDials.Load() != beforeResetCount {
		t.Fatal("unregistered DialContext hook was still invoked after RegisterDialContext(nil)")
	}
}

func TestRegisterDialContextConcurrentRace(t *testing.T) {
	t.Cleanup(func() {
		reality.RegisterDialContext(nil)
	})
	reality.RegisterDialContext(nil)

	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()
	go func() {
		for {
			c, err := ln.Accept()
			if err != nil {
				return
			}
			_ = c.Close()
		}
	}()

	addr := ln.Addr().String()
	cfg := &reality.Config{Type: "tcp", Dest: addr}
	shared := cfg.GetREALITYConfig()

	var hookACalls, hookBCalls atomic.Int64
	hookA := func(ctx context.Context, network, target string) (net.Conn, error) {
		hookACalls.Add(1)
		c1, c2 := net.Pipe()
		_ = c2.Close()
		return c1, nil
	}
	hookB := func(ctx context.Context, network, target string) (net.Conn, error) {
		hookBCalls.Add(1)
		c1, c2 := net.Pipe()
		_ = c2.Close()
		return c1, nil
	}

	var wg sync.WaitGroup
	// Writers toggling hooks + nil reset concurrently.
	for w := 0; w < 4; w++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			for i := 0; i < 200; i++ {
				switch (id + i) % 3 {
				case 0:
					reality.RegisterDialContext(hookA)
				case 1:
					reality.RegisterDialContext(hookB)
				case 2:
					reality.RegisterDialContext(nil)
				}
			}
		}(w)
	}

	// Readers calling both shared and freshly built GetREALITYConfig().DialContext concurrently.
	for r := 0; r < 8; r++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			for i := 0; i < 50; i++ {
				rc := shared
				if i%2 == 1 {
					rc = cfg.GetREALITYConfig()
				}
				c, err := rc.DialContext(ctx, "tcp", addr)
				if err != nil {
					t.Errorf("concurrent DialContext failed: %v", err)
					return
				}
				_ = c.Close()
			}
		}(r)
	}
	wg.Wait()
	reality.RegisterDialContext(nil)
}

func BenchmarkGetREALITYConfigDialContextHook(b *testing.B) {
	b.Cleanup(func() {
		reality.RegisterDialContext(nil)
	})
	c1, c2 := net.Pipe()
	defer c1.Close()
	defer c2.Close()

	reality.RegisterDialContext(func(ctx context.Context, network, addr string) (net.Conn, error) {
		return c1, nil
	})
	cfg := &reality.Config{
		Type:        "tcp",
		Dest:        "www.example.com:443",
		ServerNames: []string{"www.example.com"},
	}
	rc := cfg.GetREALITYConfig()
	ctx := context.Background()

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		_, err := rc.DialContext(ctx, "tcp", "www.example.com:443")
		if err != nil {
			b.Fatal(err)
		}
	}
}

func TestDetectPostHandshakeRecordsLensUsesRegisteredDialContextAndBoundsWait(t *testing.T) {
	t.Cleanup(func() {
		reality.RegisterDialContext(nil)
	})

	var probeCalls atomic.Int32
	var sawDeadline atomic.Bool
	reality.RegisterDialContext(func(ctx context.Context, network, addr string) (net.Conn, error) {
		probeCalls.Add(1)
		if dl, ok := ctx.Deadline(); ok && time.Until(dl) <= 5*time.Second+time.Second {
			sawDeadline.Store(true)
		}
		return nil, context.DeadlineExceeded
	})

	const (
		fakeDest = "probe-hook-test.invalid:443"
		fakeSNI  = "probe-hook-sni.example.com"
	)
	for _, alpn := range []string{" 0", " 1", " 2"} {
		goreality.GlobalPostHandshakeRecordsLens.Delete(fakeDest + " " + fakeSNI + alpn)
	}

	rc := (&reality.Config{
		Type:        "tcp",
		Dest:        fakeDest,
		ServerNames: []string{fakeSNI},
	}).GetREALITYConfig()

	goreality.DetectPostHandshakeRecordsLens(rc)

	// Wait briefly for the 6 probe goroutines (3 ALPNs x 2 probes) to finish via the fast-failing hook.
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		allReady := true
		for _, alpn := range []string{" 0", " 1", " 2"} {
			v, ok := goreality.GlobalPostHandshakeRecordsLens.Load(fakeDest + " " + fakeSNI + alpn)
			if !ok {
				allReady = false
				break
			}
			if _, isSlice := v.([]int); !isSlice {
				allReady = false
				break
			}
		}
		if allReady && probeCalls.Load() == 6 {
			break
		}
		time.Sleep(5 * time.Millisecond)
	}

	if got := probeCalls.Load(); got != 6 {
		t.Fatalf("DetectPostHandshakeRecordsLens DialContext calls = %d, want 6", got)
	}
	if !sawDeadline.Load() {
		t.Fatal("DetectPostHandshakeRecordsLens probe context had no bounded deadline")
	}
	for _, alpn := range []string{" 0", " 1", " 2"} {
		v, ok := goreality.GlobalPostHandshakeRecordsLens.Load(fakeDest + " " + fakeSNI + alpn)
		if !ok {
			t.Fatalf("missing GlobalPostHandshakeRecordsLens entry for %s", alpn)
		}
		if _, isSlice := v.([]int); !isSlice {
			t.Fatalf("GlobalPostHandshakeRecordsLens[%s] stayed %T instead of []int", alpn, v)
		}
	}
}

func TestServerDirectWithoutPreseedReturnsPromptly(t *testing.T) {
	t.Cleanup(func() {
		reality.RegisterDialContext(nil)
	})
	reality.RegisterDialContext(nil)

	const sni = "direct-no-preseed.example.com"
	destLn, err := gotls.Listen("tcp", "127.0.0.1:0", &gotls.Config{
		Certificates: []gotls.Certificate{selfSignedCert(t, sni)},
		MinVersion:   gotls.VersionTLS13,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer destLn.Close()
	go serveAndDiscard(destLn)

	for _, alpn := range []string{" 0", " 1", " 2"} {
		goreality.GlobalPostHandshakeRecordsLens.Delete(destLn.Addr().String() + " " + sni + alpn)
	}

	priv := make([]byte, 32)
	if _, err := rand.Read(priv); err != nil {
		t.Fatal(err)
	}
	key, err := ecdh.X25519().NewPrivateKey(priv)
	if err != nil {
		t.Fatal(err)
	}
	shortID := []byte{9, 8, 7, 6, 5, 4, 3, 2}
	serverCfg := (&reality.Config{
		Dest:        destLn.Addr().String(),
		Type:        "tcp",
		ServerNames: []string{sni},
		PrivateKey:  priv,
		ShortIds:    [][]byte{shortID},
	}).GetREALITYConfig()

	srvLn, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer srvLn.Close()

	serverReturned := make(chan error, 1)
	go func() {
		c, acceptErr := srvLn.Accept()
		if acceptErr != nil {
			serverReturned <- acceptErr
			return
		}
		defer c.Close()
		rc, srvErr := reality.Server(c, serverCfg)
		if rc != nil {
			_ = rc.Close()
		}
		serverReturned <- srvErr
	}()

	rawClient, err := net.Dial("tcp", srvLn.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	defer rawClient.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 8*time.Second)
	defer cancel()
	dest := xnet.TCPDestination(xnet.ParseAddress("127.0.0.1"), xnet.Port(srvLn.Addr().(*net.TCPAddr).Port))
	uConn, err := reality.UClient(rawClient, &reality.Config{
		ServerName:  sni,
		Fingerprint: "chrome",
		PublicKey:   key.PublicKey().Bytes(),
		ShortId:     shortID,
	}, ctx, dest)
	if err != nil {
		t.Fatalf("REALITY UClient handshake failed: %v", err)
	}
	_ = uConn.Close()

	// goreality.Server polls GlobalPostHandshakeRecordsLens on a 5s ticker when
	// detection launches concurrently with the first connection; without
	// ensurePostHandshakeRecordsDetected it never terminated at all.
	select {
	case srvErr := <-serverReturned:
		if srvErr != nil {
			t.Fatalf("reality.Server returned error: %v", srvErr)
		}
	case <-time.After(7 * time.Second):
		t.Fatal("reality.Server hung waiting on uninitialized GlobalPostHandshakeRecordsLens")
	}
}
