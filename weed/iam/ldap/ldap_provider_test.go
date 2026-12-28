package ldap

import "testing"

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
