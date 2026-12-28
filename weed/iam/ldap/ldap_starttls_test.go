package ldap

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"io"
	"math/big"
	"net"
	"os"
	"path/filepath"
	"runtime"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

// testDirectory is an LDAP server whose searches find one user, alice, with any password.
type testDirectory struct {
	port             string
	tlsConfig        *tls.Config
	startTLSBytes    atomic.Int64 // sent by clients once their StartTLS was accepted
	unencryptedBinds atomic.Int64
}

// newTestDirectory listens for ldap://, with StartTLS, or for ldaps://.
func newTestDirectory(t *testing.T, scheme string, certificate tls.Certificate) *testDirectory {
	t.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	t.Cleanup(func() { listener.Close() })
	d := &testDirectory{tlsConfig: &tls.Config{Certificates: []tls.Certificate{certificate}}}
	_, d.port, err = net.SplitHostPort(listener.Addr().String())
	require.NoError(t, err)
	if scheme == "ldaps" {
		listener = tls.NewListener(listener, d.tlsConfig)
	}
	go func() {
		for {
			conn, err := listener.Accept()
			if err != nil {
				return
			}
			go d.serve(conn)
		}
	}()
	return d
}

func (d *testDirectory) serve(conn net.Conn) {
	defer conn.Close()
	for {
		id, operation, err := readLDAPRequest(conn)
		if err != nil {
			return
		}
		success := ber(0x0a, 0x00) + ber(0x04) + ber(0x04) // code, matched DN, message
		answer := func(operation byte, content string) {
			_, _ = io.WriteString(conn, ber(0x30, []byte(ber(0x02, id)+ber(operation, []byte(content)...))...))
		}
		switch operation {
		case 0x77: // extended request: StartTLS is the only one a client sends here
			answer(0x78, success)
			conn = tls.Server(countingConn{conn, &d.startTLSBytes}, d.tlsConfig)
		case 0x60: // bind
			if _, encrypted := conn.(*tls.Conn); !encrypted {
				d.unencryptedBinds.Add(1)
			}
			answer(0x61, success)
		case 0x63: // search
			answer(0x64, ber(0x04, []byte("cn=alice,dc=example")...)+ber(0x30))
			answer(0x65, success)
		default:
			return
		}
	}
}

// readLDAPRequest returns the message id and the operation of a request, both of one byte.
func readLDAPRequest(r io.Reader) (id, operation byte, err error) {
	header := make([]byte, 2) // SEQUENCE, length
	if _, err = io.ReadFull(r, header); err != nil {
		return 0, 0, err
	}
	length := int(header[1])
	if length > 0x80 { // the length is in the bytes that follow
		long := make([]byte, length-0x80)
		if _, err = io.ReadFull(r, long); err != nil {
			return 0, 0, err
		}
		length = int(new(big.Int).SetBytes(long).Int64())
	}
	message := make([]byte, length) // INTEGER, 1, id, operation, ...
	if _, err = io.ReadFull(r, message); err != nil {
		return 0, 0, err
	}
	return message[2], message[3], nil
}

// ber encodes an element of less than 128 bytes.
func ber(tag byte, content ...byte) string {
	return string(append([]byte{tag, byte(len(content))}, content...))
}

type countingConn struct {
	net.Conn
	read *atomic.Int64
}

func (c countingConn) Read(b []byte) (int, error) {
	n, err := c.Conn.Read(b)
	c.read.Add(int64(n))
	return n, err
}

func newLocalhostCertificate() (tls.Certificate, error) {
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		return tls.Certificate{}, err
	}
	template := &x509.Certificate{
		SerialNumber: big.NewInt(1), Subject: pkix.Name{CommonName: "localhost"}, DNSNames: []string{"localhost"},
		NotBefore: time.Now().Add(-time.Hour), NotAfter: time.Now().Add(time.Hour),
		IsCA: true, BasicConstraintsValid: true, KeyUsage: x509.KeyUsageDigitalSignature | x509.KeyUsageCertSign,
		ExtKeyUsage: []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
	}
	der, err := x509.CreateCertificate(rand.Reader, template, template, &key.PublicKey, key)
	return tls.Certificate{Certificate: [][]byte{der}, PrivateKey: key}, err
}

// trustedCertificate is one for the whole process, which loads its trusted roots once.
var trustedCertificate = sync.OnceValues(newLocalhostCertificate)

// A login over StartTLS works like one over ldaps://: the certificate of the server has to
// be trusted and for the host in the URL, unless the checks are turned off.
func TestLoginOverTLS(t *testing.T) {
	if runtime.GOOS != "linux" {
		t.Skip("the test trusts its certificate through SSL_CERT_FILE")
	}
	trusted, err := trustedCertificate()
	require.NoError(t, err)
	unknown, err := newLocalhostCertificate()
	require.NoError(t, err)
	roots := filepath.Join(t.TempDir(), "roots.pem")
	require.NoError(t, os.WriteFile(roots, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: trusted.Certificate[0]}), 0600))
	t.Setenv("SSL_CERT_FILE", roots)

	for _, scheme := range []string{"ldap", "ldaps"} {
		for name, tc := range map[string]struct {
			host        string
			certificate tls.Certificate
			insecure    bool
			refused     string
		}{
			"trusted, for this host":    {host: "localhost", certificate: trusted},
			"trusted, for another host": {host: "127.0.0.1", certificate: trusted, refused: "certificate for 127.0.0.1"},
			"not trusted":               {host: "localhost", certificate: unknown, refused: "unknown authority"},
			"nothing is checked":        {host: "127.0.0.1", certificate: unknown, insecure: true},
		} {
			t.Run(scheme+"/"+name, func(t *testing.T) {
				directory := newTestDirectory(t, scheme, tc.certificate)
				provider := NewLDAPProvider("test")
				require.NoError(t, provider.Initialize(map[string]interface{}{
					"server": scheme + "://" + net.JoinHostPort(tc.host, directory.port), "baseDN": "dc=example",
					"useTLS": scheme == "ldap", "insecureSkipVerify": tc.insecure,
				}))
				t.Cleanup(func() { provider.Close() })

				identity, err := provider.Authenticate(context.Background(), "alice:secret")
				require.Zero(t, directory.unencryptedBinds.Load(), "the password was sent in the clear")
				if scheme == "ldap" {
					require.NotZero(t, directory.startTLSBytes.Load(), "the server accepted StartTLS, but the client sent no TLS byte: %v", err)
				}
				if tc.refused != "" {
					require.ErrorContains(t, err, tc.refused)
					return
				}
				require.NoError(t, err)
				require.Equal(t, "cn=alice,dc=example", identity.Attributes["dn"])
			})
		}
	}
}
