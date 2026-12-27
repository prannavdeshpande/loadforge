package natsconn_test

import (
	"flag"
	"strings"
	"testing"
	"time"

	"github.com/nats-io/nats-server/v2/server"
	"github.com/nats-io/nats.go"

	"github.com/loadforge/loadforge/internal/natsconn"
	"github.com/loadforge/loadforge/internal/natstest"
	"github.com/loadforge/loadforge/internal/transport"
)

func dial(t *testing.T, c natsconn.Config, name string) *nats.Conn {
	t.Helper()
	nc, err := natsconn.Connect(c, name)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(nc.Close)
	return nc
}

func TestConnectRefusesUntrustedOrUnauthenticated(t *testing.T) {
	s := natstest.StartSecure(t)
	other := natstest.StartSecure(t) // another CA and other keys

	nc := dial(t, s.Client("controller"), "good")
	if _, err := nc.TLSConnectionState(); err != nil {
		t.Errorf("not encrypted: %v", err)
	}
	for name, tc := range map[string]struct {
		c    natsconn.Config
		want string
	}{
		"no key":        {natsconn.Config{URL: s.URL, CAFile: s.CAFile}, "Authorization Violation"},
		"unknown key":   {natsconn.Config{URL: s.URL, CAFile: s.CAFile, NKeyFile: other.Client("w1").NKeyFile}, "Authorization Violation"},
		"wrong CA":      {natsconn.Config{URL: s.URL, CAFile: other.CAFile, NKeyFile: s.Client("w1").NKeyFile}, "certificate"},
		"missing CA":    {natsconn.Config{URL: s.URL, CAFile: "/nonexistent"}, "/nonexistent"},
		"missing seed":  {natsconn.Config{URL: s.URL, CAFile: s.CAFile, NKeyFile: "/nonexistent"}, "/nonexistent"},
		"seed is a PEM": {natsconn.Config{URL: s.URL, CAFile: s.CAFile, NKeyFile: s.CAFile}, "seed"},
	} {
		nc, err := natsconn.Connect(tc.c, name)
		if err == nil {
			nc.Close()
			t.Errorf("%s: connected", name)
		} else if !strings.Contains(err.Error(), tc.want) {
			t.Errorf("%s: error %q does not mention %q", name, err, tc.want)
		}
	}
}

// Asking for TLS must never fall back to plaintext.
func TestConnectNeverDowngrades(t *testing.T) {
	ca := natstest.StartSecure(t).CAFile
	ns, err := server.NewServer(&server.Options{Host: "127.0.0.1", Port: -1, NoLog: true, NoSigs: true})
	if err != nil {
		t.Fatal(err)
	}
	go ns.Start()
	t.Cleanup(ns.Shutdown)
	if !ns.ReadyForConnections(5 * time.Second) {
		t.Fatal("server did not start")
	}
	addr := ns.Addr().String()
	dial(t, natsconn.Config{URL: "nats://" + addr}, "plain") // local development still works
	for name, c := range map[string]natsconn.Config{
		"CA set":  {URL: "nats://" + addr, CAFile: ca},
		"tls URL": {URL: "tls://" + addr},
	} {
		if nc, err := natsconn.Connect(c, name); err == nil {
			nc.Close()
			t.Errorf("%s: connected to a server without TLS", name)
		}
	}
}

// The shipped permissions: who may do what, beyond what a run needs (which
// controlplane's TestRunOverSecuredNATS covers).
func TestShippedPermissions(t *testing.T) {
	s := natstest.StartSecure(t)
	const inbox = "_INBOX.someone.else"
	for _, tc := range []struct {
		who, op, subject string
		allowed          bool
	}{
		{"w1", "sub", transport.CmdSubjectAll, true},
		{"w1", "sub", transport.RunHeartbeatSubject("r"), true},
		{"w1", "sub", transport.ClockSubject("w1"), true},
		{"w1", "pub", transport.WorkerHeartbeatSubject("w1"), true},
		{"w2", "sub", transport.ClockSubject("w2"), true},
		{"w2", "pub", transport.WorkerHeartbeatSubject("w2"), true},
		{"w1", "pub", transport.CmdSubject("r"), false},
		{"w1", "pub", transport.RunHeartbeatSubject("r"), false},
		{"w1", "pub", transport.WorkerHeartbeatSubject("w2"), false},
		{"w1", "pub", inbox, false},
		{"w1", "sub", transport.ClockSubject("w2"), false},
		{"w1", "sub", "_INBOX.>", false},
		{"w1", "sub", ">", false},

		{"controller", "pub", transport.CmdSubject("r"), true},
		{"controller", "pub", transport.RunHeartbeatSubject("r"), true},
		{"controller", "pub", transport.ClockSubject("w1"), true},
		{"controller", "sub", "lf.worker.*.hb", true},
		{"controller", "sub", inbox, true},
		{"controller", "pub", transport.WorkerHeartbeatSubject("w1"), false},
		{"controller", "sub", ">", false},
	} {
		nc := dial(t, s.Client(tc.who), tc.who)
		var err error
		if tc.op == "sub" {
			_, err = nc.SubscribeSync(tc.subject)
		} else {
			err = nc.Publish(tc.subject, nil)
		}
		if err != nil {
			t.Fatal(err)
		}
		if err := natsconn.CheckPermissions(nc); (err == nil) != tc.allowed {
			t.Errorf("%s %s %s: allowed=%v, want %v (%v)", tc.who, tc.op, tc.subject, err == nil, tc.allowed, err)
		}
		nc.Close()
	}
}

// A re-sent command reuses its reply subject and a worker replays the
// cached ack each time (design.md §6.2), so more than NATS's default of one
// response has to get through.
func TestShippedPermissionsAllowReplayedAcks(t *testing.T) {
	s := natstest.StartSecure(t)
	ctl, w := dial(t, s.Client("controller"), "controller"), dial(t, s.Client("w1"), "w1")
	const n = 5
	cmds, err := w.SubscribeSync(transport.CmdSubjectAll)
	if err != nil {
		t.Fatal(err)
	}
	if err := natsconn.CheckPermissions(w); err != nil {
		t.Fatal(err)
	}
	inbox := ctl.NewRespInbox()
	acks, err := ctl.SubscribeSync(inbox)
	if err != nil {
		t.Fatal(err)
	}
	for range n {
		if err := ctl.PublishRequest(transport.CmdSubject("r"), inbox, []byte("STOP")); err != nil {
			t.Fatal(err)
		}
	}
	// Take every send before answering any, as a worker busy draining does.
	var got []*nats.Msg
	for i := range n {
		m, err := cmds.NextMsg(5 * time.Second)
		if err != nil {
			t.Fatalf("command %d: %v", i, err)
		}
		got = append(got, m)
	}
	for _, m := range got {
		if err := m.Respond([]byte("ack")); err != nil {
			t.Fatal(err)
		}
	}
	for i := range n {
		if _, err := acks.NextMsg(5 * time.Second); err != nil {
			t.Fatalf("ack %d of %d: %v (worker: %v)", i+1, n, err, w.LastError())
		}
	}
}

func TestRegisterFlags(t *testing.T) {
	t.Setenv("LF_NATS_URL", "")
	t.Setenv("LF_NATS_CA", "env-ca")
	t.Setenv("LF_NATS_NKEY", "env-nk")
	fs := flag.NewFlagSet("x", flag.ContinueOnError)
	c := natsconn.RegisterFlags(fs)
	if err := fs.Parse([]string{"-nats-ca", "flag-ca"}); err != nil {
		t.Fatal(err)
	}
	if want := (natsconn.Config{URL: nats.DefaultURL, CAFile: "flag-ca", NKeyFile: "env-nk"}); *c != want {
		t.Errorf("got %+v, want %+v", *c, want)
	}
}
