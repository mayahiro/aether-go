package s3remote

import (
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"net/http"
	"slices"
	"strings"
	"time"
)

func digest(p []byte) string { sum := sha256.Sum256(p); return hex.EncodeToString(sum[:]) }
func mac(key []byte, text string) []byte {
	h := hmac.New(sha256.New, key)
	h.Write([]byte(text))
	return h.Sum(nil)
}
func escape(s string, slash bool) string {
	const digits = "0123456789ABCDEF"
	var b strings.Builder
	for i := range len(s) {
		c := s[i]
		if c >= 'a' && c <= 'z' || c >= 'A' && c <= 'Z' || c >= '0' && c <= '9' || strings.ContainsRune("-._~", rune(c)) || slash && c == '/' {
			b.WriteByte(c)
		} else {
			b.WriteByte('%')
			b.WriteByte(digits[c>>4])
			b.WriteByte(digits[c&15])
		}
	}
	return b.String()
}
func sign(r *http.Request, region string, credentials Credentials, now time.Time, body []byte) (string, string) {
	date := now.UTC().Format("20060102T150405Z")
	day := date[:8]
	scope := day + "/" + region + "/s3/aws4_request"
	payload := digest(body)
	r.Header.Set("X-Amz-Date", date)
	r.Header.Set("X-Amz-Content-Sha256", payload)
	if credentials.SessionToken != "" {
		r.Header.Set("X-Amz-Security-Token", credentials.SessionToken)
	}
	host := r.Host
	if host == "" {
		host = r.URL.Host
	}
	heads := map[string]string{"host": host}
	for k, vs := range r.Header {
		key := strings.ToLower(k)
		if key == "authorization" {
			continue
		}
		vals := make([]string, len(vs))
		for i, v := range vs {
			vals[i] = strings.Join(strings.Fields(v), " ")
		}
		heads[key] = strings.Join(vals, ",")
	}
	keys := make([]string, 0, len(heads))
	for k := range heads {
		keys = append(keys, k)
	}
	slices.Sort(keys)
	var fields strings.Builder
	for _, k := range keys {
		fields.WriteString(k + ":" + heads[k] + "\n")
	}
	signed := strings.Join(keys, ";")
	var params []string
	for k, values := range r.URL.Query() {
		for _, v := range values {
			params = append(params, escape(k, false)+"="+escape(v, false))
		}
	}
	slices.Sort(params)
	path := r.URL.EscapedPath()
	if path == "" {
		path = "/"
	}
	canonical := strings.Join([]string{r.Method, path, strings.Join(params, "&"), fields.String(), signed, payload}, "\n")
	toSign := "AWS4-HMAC-SHA256\n" + date + "\n" + scope + "\n" + digest([]byte(canonical))
	key := mac(mac(mac(mac([]byte("AWS4"+credentials.SecretAccessKey), day), region), "s3"), "aws4_request")
	r.Header.Set("Authorization", "AWS4-HMAC-SHA256 Credential="+credentials.AccessKeyID+"/"+scope+",SignedHeaders="+signed+",Signature="+hex.EncodeToString(mac(key, toSign)))
	return canonical, toSign
}
