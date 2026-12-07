package gcsremote

import (
	"context"
	"crypto"
	"crypto/rand"
	"crypto/rsa"
	"crypto/sha256"
	"crypto/x509"
	"encoding/base64"
	"encoding/json"
	"encoding/pem"
	"errors"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func adcEnv(t *testing.T) string {
	t.Helper()
	for _, name := range []string{"AETHER_GCS_TOKEN", "GOOGLE_APPLICATION_CREDENTIALS", "GCE_METADATA_HOST"} {
		t.Setenv(name, "")
	}
	dir := t.TempDir()
	t.Setenv("CLOUDSDK_CONFIG", dir)
	return filepath.Join(dir, "application_default_credentials.json")
}

func writeCredential(t *testing.T, path string, c credentials) {
	t.Helper()
	p, err := json.Marshal(c)
	if err != nil {
		t.Fatal(err)
	}
	if err = os.WriteFile(path, p, 0600); err != nil {
		t.Fatal(err)
	}
}

func TestServiceAccountJWT(t *testing.T) {
	path := adcEnv(t)
	key, err := rsa.GenerateKey(rand.Reader, 2048)
	if err != nil {
		t.Fatal(err)
	}
	pkcs8, err := x509.MarshalPKCS8PrivateKey(key)
	if err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		label string
		data  []byte
	}{{"PRIVATE KEY", pkcs8}, {"RSA PRIVATE KEY", x509.MarshalPKCS1PrivateKey(key)}} {
		t.Run(tc.label, func(t *testing.T) {
			c := credentials{Type: "service_account", Email: "writer@example.test", KeyID: "sample-id", PrivateKey: string(pem.EncodeToMemory(&pem.Block{Type: tc.label, Bytes: tc.data}))}
			writeCredential(t, path, c)
			t.Setenv("GOOGLE_APPLICATION_CREDENTIALS", path)
			src := DefaultTokenSource(WithTokenHTTPClient(&http.Client{Transport: transport(func(r *http.Request) (*http.Response, error) {
				if r.URL.String() != tokenURL || r.Method != "POST" || r.ParseForm() != nil || r.Form.Get("grant_type") != "urn:ietf:params:oauth:grant-type:jwt-bearer" {
					t.Error("exchange target or grant")
					return nil, io.EOF
				}
				parts := strings.Split(r.Form.Get("assertion"), ".")
				if len(parts) != 3 {
					t.Error("assertion segments")
					return nil, io.EOF
				}
				decode := base64.RawURLEncoding.DecodeString
				header, _ := decode(parts[0])
				payload, _ := decode(parts[1])
				sig, _ := decode(parts[2])
				var h struct{ Alg, Typ, Kid string }
				var claims struct {
					Iss, Aud, Scope string
					Iat, Exp        int64
				}
				digest := sha256.Sum256([]byte(parts[0] + "." + parts[1]))
				if json.Unmarshal(header, &h) != nil || h.Alg != "RS256" || h.Typ != "JWT" || h.Kid != c.KeyID || json.Unmarshal(payload, &claims) != nil || claims.Iss != c.Email || claims.Aud != tokenURL || claims.Exp-claims.Iat != 3600 || claims.Scope != "https://www.googleapis.com/auth/devstorage.read_write" || rsa.VerifyPKCS1v15(&key.PublicKey, crypto.SHA256, digest[:], sig) != nil {
					t.Error("JWT claims or signature")
				}
				return response(200, `{"token_type":"Bearer","expires_in":3600,"access_token":"ok"}`), nil
			})}))
			if got, err := src(t.Context()); got != "ok" || err != nil {
				t.Fatal(got, err)
			}
			c.TokenURI = "https://other.example/token"
			writeCredential(t, path, c)
			reject := DefaultTokenSource(WithTokenHTTPClient(&http.Client{Transport: transport(func(*http.Request) (*http.Response, error) {
				t.Error("signed assertion sent to an untrusted endpoint")
				return nil, io.EOF
			})}))
			if _, err := reject(t.Context()); err == nil {
				t.Fatal("accepted untrusted service-account token endpoint")
			}

		})
	}
}

func TestADCRoutesAndSecretErrors(t *testing.T) {
	path := adcEnv(t)
	calls := 0
	c := credentials{Type: "authorized_user", ClientID: "id", Refresh: "private-refresh", Secret: "private-secret", TokenURI: "https://accounts.google.com/o/oauth2/token"}
	writeCredential(t, path, c)
	src := func() TokenSource {
		return DefaultTokenSource(WithTokenHTTPClient(&http.Client{Transport: transport(func(r *http.Request) (*http.Response, error) {
			calls++
			if r.Method != "POST" || r.URL.String() != tokenURL || r.ParseForm() != nil || r.Form.Get("refresh_token") != c.Refresh || r.Form.Get("client_secret") != c.Secret || r.Form.Get("client_id") != c.ClientID || r.Form.Get("grant_type") != "refresh_token" {
				t.Error("refresh target or fields")
			}
			return response(400, c.Refresh+" "+c.Secret), nil
		})}))
	}
	t.Setenv("AETHER_GCS_TOKEN", " static ")
	if token, err := src()(t.Context()); token != "static" || err != nil {
		t.Fatal(token, err)
	}
	for _, bad := range []string{"token\n", "\rtoken", "to\x01ken", "a\tb"} {
		t.Setenv("AETHER_GCS_TOKEN", bad)
		if _, err := src()(t.Context()); !errors.Is(err, errToken) {
			t.Fatal(err)
		}
	}
	t.Setenv("AETHER_GCS_TOKEN", "")
	checkErr := func(wantCalls int) {
		t.Helper()
		_, err := src()(t.Context())
		if err == nil || strings.Contains(err.Error(), c.Refresh) || strings.Contains(err.Error(), c.Secret) || calls != wantCalls {
			t.Fatal("unexpected ADC result", err, calls)
		}
	}
	checkErr(1)
	for _, typ := range []string{"authorized_user", "service_account"} {
		for _, uri := range []string{"http://oauth2.googleapis.com/token", "https://other.example/token", tokenURL + "?extra=1", tokenURL + "#"} {
			bad := c
			bad.Type = typ
			bad.TokenURI = uri
			writeCredential(t, path, bad)
			checkErr(1)
		}
	}
	writeCredential(t, path, c)
	explicit := filepath.Join(t.TempDir(), "explicit")
	t.Setenv("GOOGLE_APPLICATION_CREDENTIALS", explicit)
	checkErr(1)
	if err := os.WriteFile(explicit, []byte("{private-secret"), 0600); err != nil {
		t.Fatal(err)
	}
	checkErr(1)
	writeCredential(t, explicit, credentials{Type: "external_account"})
	checkErr(1)
}

func TestADCWithoutHome(t *testing.T) {
	missing := adcEnv(t)
	t.Setenv("CLOUDSDK_CONFIG", "")
	t.Setenv("HOME", "")
	t.Setenv("USERPROFILE", "")
	t.Setenv("home", "")
	if _, err := os.UserHomeDir(); err == nil {
		t.Skip("this platform supplies a home directory without an environment variable")
	}
	var calls atomic.Int32
	client := &http.Client{Transport: transport(func(r *http.Request) (*http.Response, error) {
		if r.URL.Host != "169.254.169.254" || r.Header.Get("Metadata-Flavor") != "Google" {
			t.Error("unexpected metadata request")
		}
		calls.Add(1)
		return response(200, `{"access_token":"instance","expires_in":3600}`), nil
	})}
	token := func() (string, error) {
		return DefaultTokenSource(WithTokenHTTPClient(client))(t.Context())
	}
	if got, err := token(); got != "instance" || err != nil || calls.Load() != 1 {
		t.Fatal(got, err, calls.Load())
	}
	t.Setenv("GOOGLE_APPLICATION_CREDENTIALS", missing)
	if _, err := token(); err == nil || calls.Load() != 1 {
		t.Fatal("explicit credentials", err, calls.Load())
	}
}

type observedWaiter struct {
	context.Context
	once    sync.Once
	waiting chan<- struct{}
}

func (w *observedWaiter) Done() <-chan struct{} {
	w.once.Do(func() { w.waiting <- struct{}{} })
	return w.Context.Done()
}

func TestMetadataSingleflightAndCancellation(t *testing.T) {
	adcEnv(t)
	t.Setenv("GCE_METADATA_HOST", "metadata.test:80")
	var now atomic.Int64
	now.Store(1000)
	var calls atomic.Int32
	started := make(chan struct{}, 2)
	release := make(chan struct{})
	src := DefaultTokenSource(func(o *tokenOptions) { o.now = func() time.Time { return time.Unix(now.Load(), 0) } }, WithTokenHTTPClient(&http.Client{Transport: transport(func(r *http.Request) (*http.Response, error) {
		if r.URL.String() != "http://metadata.test:80/computeMetadata/v1/instance/service-accounts/default/token" || r.Method != "GET" || r.Header.Get("Metadata-Flavor") != "Google" || r.Header.Get("Authorization") != "" {
			t.Error("metadata destination or headers")
		}
		deadline, ok := r.Context().Deadline()
		if !ok || time.Until(deadline) > 5*time.Second {
			t.Error("unbounded metadata request")
		}
		calls.Add(1)
		started <- struct{}{}
		select {
		case <-release:
		case <-r.Context().Done():
			return nil, r.Context().Err()
		}
		return response(200, `{"access_token":"token","expires_in":100}`), nil
	})}))
	for round := range 2 {
		ctx, cancel := context.WithCancel(t.Context())
		canceled := round * 15
		waiting := make(chan struct{}, 16)
		var results [16]chan error
		for i := range results {
			callCtx := t.Context()
			if i == canceled {
				callCtx = ctx
			}
			w := &observedWaiter{Context: callCtx, waiting: waiting}
			results[i] = make(chan error, 1)
			go func() {
				tok, err := src(w)
				if err == nil && tok != "token" {
					err = errToken
				}
				results[i] <- err
			}()
			if i == 0 {
				select {
				case <-started:
				case <-time.After(3 * time.Second):
					cancel()
					t.Fatal("exchange did not start")
				}
			}
		}
		timeout := time.After(3 * time.Second)
		for range results {
			select {
			case <-waiting:
			case <-timeout:
				cancel()
				t.Fatal("callers did not join the shared exchange")
			}
		}
		cancel()
		select {
		case err := <-results[canceled]:
			if !errors.Is(err, context.Canceled) {
				t.Fatal(err)
			}
		case <-time.After(time.Second):
			t.Fatal("refresh blocked canceled caller")
		}
		release <- struct{}{}
		for i, result := range results {
			if i == canceled {
				continue
			}
			if err := <-result; err != nil {
				t.Fatal(err)
			}
		}
		now.Add(49)
		if tok, err := src(t.Context()); tok != "token" || err != nil || calls.Load() != int32(round+1) {
			t.Fatal(tok, err, calls.Load())
		}
		now.Add(1)
	}
}

func TestMetadataHostTimeoutAndTokenRedirect(t *testing.T) {
	path := adcEnv(t)
	for _, host := range []string{"test/path", "user@test", "test?x", "test#x", "test:99999", "http://test", "\\bad", "a..b", "[bad]"} {
		t.Setenv("GCE_METADATA_HOST", host)
		src := DefaultTokenSource(WithTokenHTTPClient(&http.Client{Transport: transport(func(*http.Request) (*http.Response, error) { t.Error("request for invalid host"); return nil, io.EOF })}))
		if _, err := src(t.Context()); err == nil {
			t.Fatal(host)
		}
	}
	t.Setenv("GCE_METADATA_HOST", "[::1]:8888")
	src := DefaultTokenSource(WithTokenHTTPClient(&http.Client{Timeout: 15 * time.Millisecond, Transport: transport(func(r *http.Request) (*http.Response, error) {
		<-r.Context().Done()
		return nil, r.Context().Err()
	})}))
	if _, err := src(t.Context()); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatal(err)
	}
	writeCredential(t, path, credentials{Type: "authorized_user", ClientID: "id", Secret: "example", Refresh: "refresh"})
	var calls atomic.Int32
	src = DefaultTokenSource(WithTokenHTTPClient(&http.Client{Transport: transport(func(r *http.Request) (*http.Response, error) {
		calls.Add(1)
		deadline, ok := r.Context().Deadline()
		if !ok || time.Until(deadline) > 15*time.Second || r.URL.String() != tokenURL {
			t.Error("token target or deadline")
		}
		resp := response(307, "")
		resp.Header.Set("Location", "https://other.example/token")
		return resp, nil
	})}))
	if _, err := src(t.Context()); err == nil || calls.Load() != 1 {
		t.Fatal(err, calls.Load())
	}
}
