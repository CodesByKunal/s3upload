package webhook

import (
	"strings"
	"testing"
)

func TestVerifySignature(t *testing.T) {
	const secret = "s3cr3t"
	const order = "NC-ORD-20261127-0042"
	good := Sign(secret, order)

	cases := []struct {
		name    string
		secrets []string
		order   string
		header  string
		want    bool
	}{
		{"valid lowercase hex", []string{secret}, order, good, true},
		{"valid uppercase hex", []string{secret}, order, strings.ToUpper(good), true},
		{"sha256= prefix and whitespace", []string{secret}, order, "  sha256=" + good + " ", true},
		{"rotated: old secret still accepted", []string{"new-secret", secret}, order, good, true},
		{"wrong secret", []string{"other"}, order, good, false},
		{"signature for another order", []string{secret}, "NC-ORD-20261127-0043", good, false},
		{"missing header", []string{secret}, order, "", false},
		{"not hex", []string{secret}, order, strings.Repeat("zz", 32), false},
		{"truncated", []string{secret}, order, good[:63], false},
		{"too long", []string{secret}, order, good + "00", false},
		{"one bit flipped", []string{secret}, order, flipLast(good), false},
		{"empty secret never matches", []string{""}, order, Sign("", order), false},
		{"no secrets configured", nil, order, good, false},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			if got := VerifySignature(c.secrets, c.order, c.header); got != c.want {
				t.Fatalf("VerifySignature = %v, want %v", got, c.want)
			}
		})
	}
}

// The value in the PDF example is not reproducible without the secret, but
// the algorithm must match a known HMAC-SHA256 vector (RFC 4231 test case 2).
func TestSignKnownVector(t *testing.T) {
	got := Sign("Jefe", "what do ya want for nothing?")
	want := "5bdcc146bf60754e6a042426089575c75a003f089d2739839dec58b964ec3843"
	if got != want {
		t.Fatalf("Sign = %s, want %s", got, want)
	}
}

func flipLast(s string) string {
	b := []byte(s)
	if b[len(b)-1] == '0' {
		b[len(b)-1] = '1'
	} else {
		b[len(b)-1] = '0'
	}
	return string(b)
}
