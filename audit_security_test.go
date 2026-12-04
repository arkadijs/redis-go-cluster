package redis

import (
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"math/big"
	"net"
	"strings"
	"testing"
	"time"
)

// testPKI returns a server TLS config with a self-signed certificate for 127.0.0.1/localhost and a pool that
// trusts it.
func testPKI(t *testing.T) (*tls.Config, *x509.CertPool) {
	t.Helper()

	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}

	tmpl := &x509.Certificate{
		SerialNumber:          big.NewInt(1),
		Subject:               pkix.Name{CommonName: "valkey.test"},
		NotBefore:             time.Now().Add(-time.Hour),
		NotAfter:              time.Now().Add(time.Hour),
		KeyUsage:              x509.KeyUsageDigitalSignature | x509.KeyUsageCertSign,
		ExtKeyUsage:           []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
		BasicConstraintsValid: true,
		IsCA:                  true,
		DNSNames:              []string{"localhost", "valkey.test"},
		IPAddresses:           []net.IP{net.ParseIP("127.0.0.1")},
	}

	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, &key.PublicKey, key)
	if err != nil {
		t.Fatal(err)
	}

	cert, err := x509.ParseCertificate(der)
	if err != nil {
		t.Fatal(err)
	}

	pool := x509.NewCertPool()
	pool.AddCert(cert)

	return &tls.Config{Certificates: []tls.Certificate{{Certificate: [][]byte{der}, PrivateKey: key}}, MinVersion: tls.VersionTLS12}, pool
}

func TestAuthIsRequiredAndSentOncePerConnection(t *testing.T) {
	fc := newFakeCluster(t, 2)
	fc.setPassword("", "s3cret")

	opts := testOptions(fc.addrs()...)

	if _, err := NewCluster(opts); err == nil || !strings.Contains(err.Error(), "NOAUTH") {
		t.Fatalf("without a password the cluster must be rejected with the server's reason, got %v", err)
	}

	opts.Password = "wrong"
	if _, err := NewCluster(opts); err == nil || !strings.Contains(err.Error(), "WRONGPASS") {
		t.Fatalf("a wrong password must be reported as such, got %v", err)
	}

	opts.Password = "s3cret"
	cluster := mustCluster(t, opts)

	for i := 0; i < 2; i++ {
		for j := 0; j < 5; j++ {
			if got, err := String(cluster.Do("SET", fc.keyOn(i), "v")); err != nil || got != "OK" {
				t.Fatalf("%q %v", got, err)
			}
		}
	}

	for i, s := range fc.shards {
		// AUTH happens when a connection is opened, not per command
		if n := s.count("AUTH"); n > s.acceptedConns() {
			t.Errorf("shard %d: %d AUTH for %d connections", i, n, s.acceptedConns())
		}
	}
}

func TestAuthWithUsername(t *testing.T) {
	fc := newFakeCluster(t, 1)
	fc.setPassword("app", "s3cret")

	opts := testOptions(fc.addrs()...)
	opts.Password = "s3cret" // default user: rejected

	if _, err := NewCluster(opts); err == nil {
		t.Fatal("the default user must not be accepted")
	}

	opts.Username = "app"
	cluster := mustCluster(t, opts)

	if got, err := String(cluster.Do("SET", "k", "v")); err != nil || got != "OK" {
		t.Fatalf("%q %v", got, err)
	}
}

// A credential that stops working (rotated password) must surface as an auth error, not as a connection timeout
// that makes the client chase other nodes.
func TestAuthFailureAfterRotationIsReportedAsAuth(t *testing.T) {
	fc := newFakeCluster(t, 1)
	fc.setPassword("", "old")

	opts := testOptions(fc.addrs()...)
	opts.Password = "old"
	cluster := mustCluster(t, opts)

	if _, err := cluster.Do("SET", "k", "v"); err != nil {
		t.Fatal(err)
	}

	fc.setPassword("", "new")
	fc.shards[0].dropConns()
	time.Sleep(50 * time.Millisecond)

	_, err := cluster.Do("SET", "k", "v")
	if err == nil || !strings.Contains(err.Error(), "AUTH failed") || !strings.Contains(err.Error(), "WRONGPASS") {
		t.Fatalf("expected an AUTH failure, got %v", err)
	}
}

func TestTLS(t *testing.T) {
	serverCfg, pool := testPKI(t)

	t.Run("verified", func(t *testing.T) {
		fc := newFakeCluster(t, 2)
		fc.tlsConfig = serverCfg
		restart(fc)

		opts := testOptions(fc.addrs()...)
		opts.TLSConfig = &tls.Config{RootCAs: pool, MinVersion: tls.VersionTLS12}
		cluster := mustCluster(t, opts)

		for i := 0; i < 2; i++ {
			if got, err := String(cluster.Do("SET", fc.keyOn(i), "v")); err != nil || got != "OK" {
				t.Fatalf("%q %v", got, err)
			}
		}

		// pooled TLS connections: the idle check must work through the TLS layer
		fc.shards[0].dropConns()
		time.Sleep(50 * time.Millisecond)

		if got, err := String(cluster.Do("SET", fc.keyOn(0), "v2")); err != nil || got != "OK" {
			t.Fatalf("after the server dropped TLS connections: %q %v", got, err)
		}
	})

	t.Run("untrusted certificate is rejected", func(t *testing.T) {
		fc := newFakeCluster(t, 1)
		fc.tlsConfig = serverCfg
		restart(fc)

		opts := testOptions(fc.addrs()...)
		opts.TLSConfig = &tls.Config{MinVersion: tls.VersionTLS12} // system roots only

		if _, err := NewCluster(opts); err == nil {
			t.Fatal("a certificate not signed by a trusted CA must be rejected")
		}
	})

	t.Run("server name override", func(t *testing.T) {
		fc := newFakeCluster(t, 1)
		fc.tlsConfig = serverCfg
		restart(fc)

		opts := testOptions(fc.addrs()...)
		opts.TLSConfig = &tls.Config{RootCAs: pool, ServerName: "valkey.test", MinVersion: tls.VersionTLS12}
		mustCluster(t, opts)

		opts.TLSConfig = &tls.Config{RootCAs: pool, ServerName: "other.example", MinVersion: tls.VersionTLS12}
		if _, err := NewCluster(opts); err == nil {
			t.Fatal("a server name that is not in the certificate must be rejected")
		}
	})

	t.Run("plain client against a TLS server fails fast", func(t *testing.T) {
		fc := newFakeCluster(t, 1)
		fc.tlsConfig = serverCfg
		restart(fc)

		start := time.Now()

		if _, err := NewCluster(testOptions(fc.addrs()...)); err == nil {
			t.Fatal("expected an error")
		}

		if time.Since(start) > 3*time.Second {
			t.Fatalf("took %v", time.Since(start))
		}
	})

	t.Run("TLS with AUTH", func(t *testing.T) {
		fc := newFakeCluster(t, 1)
		fc.tlsConfig = serverCfg
		fc.setPassword("", "pw")
		restart(fc)

		opts := testOptions(fc.addrs()...)
		opts.TLSConfig = &tls.Config{RootCAs: pool, MinVersion: tls.VersionTLS12}
		opts.Password = "pw"

		cluster := mustCluster(t, opts)
		if got, err := String(cluster.Do("SET", "k", "v")); err != nil || got != "OK" {
			t.Fatalf("%q %v", got, err)
		}
	})
}

// restart makes the shards pick up fc.tlsConfig (they start before a test can set it).
func restart(fc *fakeCluster) {
	for _, s := range fc.shards {
		s.stop()
		s.start()
	}
}
