package ldap

import (
	"bufio"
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
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

// answerLDAP reads one short LDAP request and reports success with the given response tag.
func answerLDAP(conn net.Conn, r io.Reader, responseTag byte) error {
	header := make([]byte, 2) // SEQUENCE, length
	if _, err := io.ReadFull(r, header); err != nil {
		return err
	}
	request := make([]byte, header[1]) // INTEGER, 1, message id, ...
	if _, err := io.ReadFull(r, request); err != nil {
		return err
	}
	// resultCode success, empty matchedDN, empty diagnosticMessage
	_, err := conn.Write([]byte{0x30, 0x0c, 0x02, 0x01, request[2], responseTag, 0x07, 0x0a, 0x01, 0x00, 0x04, 0x00, 0x04, 0x00})
	return err
}

// localhostCertificate is one for the whole process, which loads its trusted roots once.
var localhostCertificate = sync.OnceValues(func() (tls.Certificate, error) {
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
})

// startTLSServer accepts StartTLS and then binds, with a trusted certificate for localhost.
func startTLSServer(t *testing.T) (port string) {
	t.Helper()
	certificate, err := localhostCertificate()
	require.NoError(t, err)
	trusted := filepath.Join(t.TempDir(), "roots.pem")
	require.NoError(t, os.WriteFile(trusted, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: certificate.Certificate[0]}), 0600))
	t.Setenv("SSL_CERT_FILE", trusted)

	listener, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	t.Cleanup(func() { listener.Close() })
	go func() {
		for {
			conn, err := listener.Accept()
			if err != nil {
				return
			}
			go func() {
				defer conn.Close()
				if answerLDAP(conn, conn, 0x78) != nil { // ExtendedResponse
					return
				}
				secure := tls.Server(conn, &tls.Config{Certificates: []tls.Certificate{certificate}})
				for r := bufio.NewReader(secure); answerLDAP(secure, r, 0x61) == nil; { // BindResponse
				}
			}()
		}
	}()
	_, port, err = net.SplitHostPort(listener.Addr().String())
	require.NoError(t, err)
	return port
}

func TestStartTLSVerifiesTheServerName(t *testing.T) {
	if runtime.GOOS != "linux" {
		t.Skip("the test trusts its certificate through SSL_CERT_FILE")
	}
	port := startTLSServer(t)

	for name, tc := range map[string]struct {
		host     string
		insecure bool
		refused  string
	}{
		"the certificate is for this name":     {host: "localhost"},
		"the certificate is for another name":  {host: "127.0.0.1", refused: "certificate for 127.0.0.1"},
		"another name, but nothing is checked": {host: "127.0.0.1", insecure: true},
	} {
		t.Run(name, func(t *testing.T) {
			provider := NewLDAPProvider("test")
			require.NoError(t, provider.Initialize(map[string]interface{}{
				"server": "ldap://" + net.JoinHostPort(tc.host, port), "baseDN": "dc=example", "useTLS": true, "insecureSkipVerify": tc.insecure,
			}))
			t.Cleanup(func() { provider.Close() })

			conn, err := provider.createConnection()
			if tc.refused != "" {
				require.ErrorContains(t, err, tc.refused)
				return
			}
			require.NoError(t, err)
			defer conn.Close()
			_, encrypted := conn.TLSConnectionState()
			require.True(t, encrypted)
			require.NoError(t, conn.Bind("cn=reader", "secret"))
		})
	}
}

func TestServerName(t *testing.T) {
	for server, want := range map[string]string{
		"ldap://ldap.example.com":            "ldap.example.com",
		"ldap://ldap.example.com:1389":       "ldap.example.com",
		"ldap://ldap.example.com/dc=example": "ldap.example.com",
		"ldap://[2001:db8::1]:389":           "2001:db8::1",
		"ldap://192.0.2.1":                   "192.0.2.1",
	} {
		if got := serverName(server); got != want {
			t.Errorf("serverName(%q) = %q, want %q", server, got, want)
		}
	}
}
