// Package natstest runs an in-process NATS server from the shipped
// deploy/nats/nats.conf, so tests exercise the TLS, authentication and
// permissions a deployment gets.
package natstest

import (
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"math/big"
	"net"
	"os"
	"path/filepath"
	"runtime"
	"testing"
	"time"

	"github.com/nats-io/nats-server/v2/server"
	"github.com/nats-io/nkeys"

	"github.com/loadforge/loadforge/internal/natsconn"
)

// Server is a running server and the client files that go with it.
type Server struct {
	URL    string
	CAFile string
	seeds  map[string]string // "controller", "w1", "w2" → seed file
}

// Client is the connection config of "controller", "w1" or "w2".
func (s *Server) Client(who string) natsconn.Config {
	return natsconn.Config{URL: s.URL, CAFile: s.CAFile, NKeyFile: s.seeds[who]}
}

// StartSecure starts the server; it stops when the test ends. It sets
// environment variables, so the test cannot be parallel.
func StartSecure(t *testing.T) *Server {
	t.Helper()
	dir := t.TempDir()
	s := &Server{seeds: map[string]string{}}

	var cert, key string
	s.CAFile, cert, key = writeCerts(t, dir)
	t.Setenv("LF_NATS_TLS_CERT", cert)
	t.Setenv("LF_NATS_TLS_KEY", key)
	for who, env := range map[string]string{
		"controller": "LF_NATS_CONTROLLER_NKEY", "w1": "LF_NATS_W1_NKEY", "w2": "LF_NATS_W2_NKEY",
	} {
		kp, err := nkeys.CreateUser()
		must(t, err)
		seed, err := kp.Seed()
		must(t, err)
		pub, err := kp.PublicKey()
		must(t, err)
		s.seeds[who] = filepath.Join(dir, who+".nk")
		must(t, os.WriteFile(s.seeds[who], seed, 0o600))
		t.Setenv(env, pub)
	}

	_, self, _, ok := runtime.Caller(0)
	if !ok {
		t.Fatal("natstest: cannot locate the source tree")
	}
	opts, err := server.ProcessConfigFile(filepath.Join(filepath.Dir(self), "..", "..", "deploy", "nats", "nats.conf"))
	must(t, err)
	// Only where it listens and logs differs from the shipped file.
	opts.Host, opts.Port, opts.HTTPPort = "127.0.0.1", -1, 0
	opts.NoLog, opts.NoSigs = true, true
	ns, err := server.NewServer(opts)
	must(t, err)
	go ns.Start()
	t.Cleanup(ns.Shutdown)
	if !ns.ReadyForConnections(5 * time.Second) {
		t.Fatal("natstest: server did not start")
	}
	s.URL = "nats://" + ns.Addr().String()
	return s
}

// writeCerts writes a CA and a certificate for 127.0.0.1 signed by it.
func writeCerts(t *testing.T, dir string) (ca, cert, key string) {
	t.Helper()
	caKey, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	must(t, err)
	srvKey, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	must(t, err)
	caTmpl := &x509.Certificate{
		SerialNumber: big.NewInt(1), Subject: pkix.Name{CommonName: "natstest CA"},
		NotBefore: time.Now().Add(-time.Hour), NotAfter: time.Now().Add(time.Hour),
		IsCA: true, BasicConstraintsValid: true, KeyUsage: x509.KeyUsageCertSign,
	}
	srvTmpl := &x509.Certificate{
		SerialNumber: big.NewInt(2), Subject: pkix.Name{CommonName: "natstest server"},
		NotBefore: caTmpl.NotBefore, NotAfter: caTmpl.NotAfter,
		IPAddresses: []net.IP{net.IPv4(127, 0, 0, 1)}, KeyUsage: x509.KeyUsageDigitalSignature,
		ExtKeyUsage: []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
	}
	caDER, err := x509.CreateCertificate(rand.Reader, caTmpl, caTmpl, &caKey.PublicKey, caKey)
	must(t, err)
	srvDER, err := x509.CreateCertificate(rand.Reader, srvTmpl, caTmpl, &srvKey.PublicKey, caKey)
	must(t, err)
	keyDER, err := x509.MarshalPKCS8PrivateKey(srvKey)
	must(t, err)
	write := func(name, typ string, der []byte) string {
		p := filepath.Join(dir, name)
		must(t, os.WriteFile(p, pem.EncodeToMemory(&pem.Block{Type: typ, Bytes: der}), 0o600))
		return p
	}
	return write("ca.crt", "CERTIFICATE", caDER), write("server.crt", "CERTIFICATE", srvDER), write("server.key", "PRIVATE KEY", keyDER)
}

func must(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatalf("natstest: %v", err)
	}
}
