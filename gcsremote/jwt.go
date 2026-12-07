package gcsremote

import (
	"crypto"
	"crypto/rand"
	"crypto/rsa"
	"crypto/sha256"
	"crypto/x509"
	"encoding/base64"
	"encoding/json"
	"encoding/pem"
	"time"
)

func (c credentials) assertion(now time.Time) (string, error) {
	if c.Email == "" {
		return "", errCredentials
	}
	block, _ := pem.Decode([]byte(c.PrivateKey))
	if block == nil {
		return "", errCredentials
	}
	var key *rsa.PrivateKey
	switch block.Type {
	case "PRIVATE KEY":
		parsed, err := x509.ParsePKCS8PrivateKey(block.Bytes)
		if err != nil {
			return "", errCredentials
		}
		key, _ = parsed.(*rsa.PrivateKey)
	case "RSA PRIVATE KEY":
		key, _ = x509.ParsePKCS1PrivateKey(block.Bytes)
	}
	if key == nil {
		return "", errCredentials
	}
	header := map[string]string{"alg": "RS256", "typ": "JWT"}
	if c.KeyID != "" {
		header["kid"] = c.KeyID
	}
	h, _ := json.Marshal(header)
	claims, _ := json.Marshal(map[string]any{"iss": c.Email, "scope": "https://www.googleapis.com/auth/devstorage.read_write", "aud": c.TokenURI, "iat": now.Unix(), "exp": now.Unix() + 3600})
	enc := base64.RawURLEncoding
	unsigned := enc.EncodeToString(h) + "." + enc.EncodeToString(claims)
	digest := sha256.Sum256([]byte(unsigned))
	sig, err := rsa.SignPKCS1v15(rand.Reader, key, crypto.SHA256, digest[:])
	if err != nil {
		return "", errCredentials
	}
	return unsigned + "." + enc.EncodeToString(sig), nil
}
