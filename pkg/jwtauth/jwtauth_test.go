package jwtauth

import (
	"strings"
	"testing"
	"time"

	"github.com/dgrijalva/jwt-go"
	"github.com/pkg/errors"
)

var secret = []byte(strings.Repeat("s", 32))

func TestIssueAndParse(t *testing.T) {
	m, err := New(secret, "template", time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	token, exp, err := m.Issue("user-1", "admin")
	if err != nil || exp.IsZero() {
		t.Fatal(err)
	}
	c, err := m.Parse(token)
	if err != nil {
		t.Fatal(err)
	}
	if c.Subject != "user-1" || len(c.Roles) != 1 || c.Roles[0] != "admin" {
		t.Fatalf("claims = %+v", c)
	}
}

func TestRejects(t *testing.T) {
	m, _ := New(secret, "template", time.Minute)
	other, _ := New([]byte(strings.Repeat("x", 32)), "template", time.Minute)
	otherIssuer, _ := New(secret, "someone-else", time.Minute)
	expired, _ := New(secret, "template", time.Minute)
	expired.now = func() time.Time { return time.Now().Add(-time.Hour) }

	forged, _, _ := other.Issue("u")
	wrongIss, _, _ := otherIssuer.Issue("u")
	old, _, _ := expired.Issue("u")
	none, _ := jwt.NewWithClaims(jwt.SigningMethodNone, Claims{StandardClaims: jwt.StandardClaims{Subject: "u", Issuer: "template"}}).
		SignedString(jwt.UnsafeAllowNoneSignatureType)

	for name, tok := range map[string]string{"forged": forged, "issuer": wrongIss, "expired": old, "none": none, "garbage": "a.b.c"} {
		if _, err := m.Parse(tok); !errors.Is(err, ErrInvalidToken) {
			t.Errorf("%s: want ErrInvalidToken, got %v", name, err)
		}
	}
}

func TestShortSecret(t *testing.T) {
	if _, err := New([]byte("short"), "template", time.Minute); err == nil {
		t.Fatal("want error")
	}
}
