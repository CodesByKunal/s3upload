package webhook

import (
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"strings"
)

// Sign returns the lowercase hex HMAC-SHA256 of pharmacyOrderID, which is what
// the partner sends in x-order-signature.
func Sign(secret, pharmacyOrderID string) string {
	m := hmac.New(sha256.New, []byte(secret))
	m.Write([]byte(pharmacyOrderID))
	return hex.EncodeToString(m.Sum(nil))
}

// VerifySignature reports whether header is a valid signature of
// pharmacyOrderID under any of the given secrets.
//
//   - Hex is decoded first, so upper- and lowercase hex both work and the
//     comparison is on raw bytes.
//   - An optional "sha256=" prefix and surrounding whitespace are tolerated.
//   - hmac.Equal is constant-time, so timing does not reveal how many leading
//     bytes matched.
//   - Every secret is checked even after a match, so timing does not reveal
//     which secret (old or new, during rotation) was used.
func VerifySignature(secrets []string, pharmacyOrderID, header string) bool {
	header = strings.TrimSpace(header)
	if len(header) > 7 && strings.EqualFold(header[:7], "sha256=") {
		header = header[7:]
	}
	if len(header) != sha256.Size*2 {
		return false
	}
	got, err := hex.DecodeString(header)
	if err != nil {
		return false
	}
	ok := false
	for _, s := range secrets {
		if s == "" {
			continue
		}
		m := hmac.New(sha256.New, []byte(s))
		m.Write([]byte(pharmacyOrderID))
		if hmac.Equal(got, m.Sum(nil)) {
			ok = true
		}
	}
	return ok
}
