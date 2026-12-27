// Package natsconn opens the control-plane NATS connection the controller
// and the workers share, with optional TLS and NKey authentication
// (design.md §6.4).
package natsconn

import (
	"errors"
	"flag"
	"fmt"
	"log"
	"net"
	"os"
	"time"

	"github.com/nats-io/nats.go"
)

// Config says how to reach and authenticate to NATS.
type Config struct {
	URL string // one URL, or several separated by commas
	// CAFile is a PEM file of the CAs that may sign the server's
	// certificate. Setting it requires TLS: a server that does not offer it
	// is refused. A tls:// URL requires TLS too, checked against the
	// system's CAs when CAFile is empty.
	CAFile string
	// NKeyFile holds this process's NKey user seed. The seed only signs the
	// server's challenge; it never leaves the process.
	NKeyFile string
}

// RegisterFlags adds -nats, -nats-ca and -nats-nkey to fs, defaulting to
// LF_NATS_URL, LF_NATS_CA and LF_NATS_NKEY. Read the result after fs.Parse.
func RegisterFlags(fs *flag.FlagSet) *Config {
	url := os.Getenv("LF_NATS_URL")
	if url == "" {
		url = nats.DefaultURL
	}
	c := &Config{}
	fs.StringVar(&c.URL, "nats", url, "NATS server URL")
	fs.StringVar(&c.CAFile, "nats-ca", os.Getenv("LF_NATS_CA"), "PEM file of the CAs that sign the NATS server's certificate; setting it requires TLS")
	fs.StringVar(&c.NKeyFile, "nats-nkey", os.Getenv("LF_NATS_NKEY"), "file with this process's NATS NKey user seed")
	return c
}

// Connect connects as name and keeps reconnecting for as long as the
// connection is open. While it is down no controller heartbeat reaches the
// workers, so their dead-man's switches stop any run.
func Connect(c Config, name string) (*nats.Conn, error) {
	opts := []nats.Option{
		nats.Name(name),
		nats.MaxReconnects(-1),
		nats.ReconnectWait(time.Second),
		// Without this the client closes for good after the same
		// authentication error twice, leaving a live process that can never
		// be reached again, for example after a bad server config is fixed.
		nats.IgnoreAuthErrorAbort(),
		nats.DisconnectErrHandler(func(_ *nats.Conn, err error) { log.Printf("%s: NATS disconnected: %v", name, err) }),
		nats.ReconnectHandler(func(*nats.Conn) { log.Printf("%s: NATS reconnected", name) }),
		nats.ErrorHandler(func(_ *nats.Conn, _ *nats.Subscription, err error) { log.Printf("%s: NATS: %v", name, err) }),
	}
	if c.CAFile != "" {
		opts = append(opts, nats.RootCAs(c.CAFile))
	}
	if c.NKeyFile != "" {
		o, err := nats.NkeyOptionFromSeed(c.NKeyFile)
		if err != nil {
			return nil, fmt.Errorf("natsconn: NKey seed file %s: %w", c.NKeyFile, err)
		}
		opts = append(opts, o)
	}
	nc, err := nats.Connect(c.URL, opts...)
	if err != nil {
		return nil, fmt.Errorf("natsconn: connect: %w", err)
	}
	if exposed(nc) {
		log.Printf("%s: WARNING: the NATS connection to %s is not encrypted: PREPARE carries request headers, credentials included, in plaintext; use -nats-ca or a tls:// URL",
			name, nc.ConnectedUrlRedacted())
	}
	return nc, nil
}

// exposed reports whether nc crosses a network without TLS.
func exposed(nc *nats.Conn) bool {
	if _, err := nc.TLSConnectionState(); err == nil {
		return false
	}
	host, _, err := net.SplitHostPort(nc.ConnectedAddr())
	if err != nil {
		return true
	}
	ip := net.ParseIP(host)
	return ip == nil || !ip.IsLoopback()
}

// CheckPermissions waits until the server has processed everything sent so
// far and returns an error if it refused any of it. NATS reports a refused
// subscription only asynchronously, so without this a worker started with
// another worker's key would look ready while hearing nothing. Call it once
// the process has made its subscriptions.
func CheckPermissions(nc *nats.Conn) error {
	if err := nc.FlushTimeout(5 * time.Second); err != nil {
		return fmt.Errorf("natsconn: flush: %w", err)
	}
	if err := nc.LastError(); errors.Is(err, nats.ErrPermissionViolation) {
		return fmt.Errorf("natsconn: this process's NATS user lacks a permission it needs (is the NKey the right one for this ID?): %w", err)
	}
	return nil
}
