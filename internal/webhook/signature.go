package webhook

import (
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"strings"
)

// Sign returns hex(HMAC-SHA256(secret, pharmacyOrderID)) — what the partner
// puts in the x-order-signature header.
func Sign(secret, pharmacyOrderID string) string {
	m := hmac.New(sha256.New, []byte(secret))
	m.Write([]byte(pharmacyOrderID))
	return hex.EncodeToString(m.Sum(nil))
}

// ValidSignature checks the header against the expected HMAC.
// hmac.Equal compares in constant time, so response timing doesn't leak how
// much of a forged signature was right. Upper- or lowercase hex both work.
func ValidSignature(secret, pharmacyOrderID, header string) bool {
	got, err := hex.DecodeString(strings.TrimSpace(header))
	if err != nil || len(got) != sha256.Size || secret == "" {
		return false
	}
	m := hmac.New(sha256.New, []byte(secret))
	m.Write([]byte(pharmacyOrderID))
	return hmac.Equal(got, m.Sum(nil))
}
