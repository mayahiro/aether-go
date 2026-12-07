package gcsremote

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"net"
	"net/http"
	"net/netip"
	"net/url"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/mayahiro/aether-go/internal/protocol"
)

const tokenURL = "https://oauth2.googleapis.com/token"

var errCredentials = errors.New("gcsremote: invalid credentials")
var errToken = errors.New("gcsremote: invalid access token")

type tokenOptions struct {
	client   *http.Client
	metadata *http.Client
	now      func() time.Time
}

// TokenOption configures the built-in credential exchange.
type TokenOption func(*tokenOptions)

// WithTokenHTTPClient selects a trusted transport for OAuth and metadata requests.
// Redirects are disabled. The supplied transport must route metadata directly.
func WithTokenHTTPClient(c *http.Client) TokenOption {
	return func(o *tokenOptions) {
		if c != nil {
			o.client = noRedirect(c)
			o.metadata = o.client
		}
	}
}

type tokenCall struct {
	done  chan struct{}
	token string
	err   error
}

type tokenCache struct {
	opts    tokenOptions
	mu      sync.Mutex
	token   string
	refresh time.Time
	flight  *tokenCall
}

// DefaultTokenSource resolves AETHER_GCS_TOKEN, explicit ADC credentials, local
// gcloud ADC, then instance metadata. Concurrent callers share a bounded exchange.
func DefaultTokenSource(opts ...TokenOption) TokenSource {
	o := tokenOptions{now: time.Now, client: noRedirect(http.DefaultClient)}
	direct := &http.Transport{}
	if tr, ok := http.DefaultTransport.(*http.Transport); ok {
		direct = tr.Clone()
	}
	direct.Proxy = nil
	o.metadata = noRedirect(&http.Client{Transport: direct})
	for _, opt := range opts {
		if opt != nil {
			opt(&o)
		}
	}
	cache := &tokenCache{opts: o}
	return cache.get
}

func cleanToken(s string) (string, error) {
	if strings.IndexFunc(s, func(r rune) bool { return r < 32 || r > 126 }) >= 0 {
		return "", errToken
	}
	s = strings.Trim(s, " ")
	if s == "" || strings.Contains(s, " ") {
		return "", errToken
	}
	return s, nil
}

func (c *tokenCache) get(ctx context.Context) (string, error) {
	if err := ctx.Err(); err != nil {
		return "", err
	}
	if token := os.Getenv("AETHER_GCS_TOKEN"); token != "" {
		return cleanToken(token)
	}
	c.mu.Lock()
	if c.token != "" && c.opts.now().Before(c.refresh) {
		token := c.token
		c.mu.Unlock()
		return token, nil
	}
	call := c.flight
	if call == nil {
		call = &tokenCall{done: make(chan struct{})}
		c.flight = call
		go c.update(context.WithoutCancel(ctx), call)
	}
	c.mu.Unlock()
	select {
	case <-ctx.Done():
		return "", ctx.Err()
	case <-call.done:
		return call.token, call.err
	}
}

func (c *tokenCache) update(ctx context.Context, call *tokenCall) {
	start := c.opts.now()
	token, life, err := c.opts.resolve(ctx)
	c.mu.Lock()
	defer c.mu.Unlock()
	if err == nil {
		margin := max(time.Second, min(time.Minute, life/2))
		c.token = token
		c.refresh = start.Add(life - margin)
	}
	call.token, call.err = token, err
	c.flight = nil
	close(call.done)
}

type credentials struct {
	Type       string `json:"type"`
	TokenURI   string `json:"token_uri"`
	Email      string `json:"client_email"`
	PrivateKey string `json:"private_key"`
	KeyID      string `json:"private_key_id"`
	ClientID   string `json:"client_id"`
	Secret     string `json:"client_secret"`
	Refresh    string `json:"refresh_token"`
}

func (o tokenOptions) resolve(ctx context.Context) (string, time.Duration, error) {
	file := os.Getenv("GOOGLE_APPLICATION_CREDENTIALS")
	explicit := file != ""
	if !explicit {
		dir := os.Getenv("CLOUDSDK_CONFIG")
		if dir == "" {
			home, err := os.UserHomeDir()
			if err != nil || home == "" {
				return o.instanceToken(ctx)
			}
			dir = filepath.Join(home, ".config", "gcloud")
		}
		file = filepath.Join(dir, "application_default_credentials.json")
	}
	f, err := os.Open(file)
	if err != nil {
		if !explicit && errors.Is(err, os.ErrNotExist) {
			return o.instanceToken(ctx)
		}
		return "", 0, errors.New("gcsremote: cannot read ADC credentials")
	}
	defer f.Close()
	raw, err := protocol.Body(f, 1<<20)
	var c credentials
	if err != nil || json.Unmarshal(raw, &c) != nil {
		return "", 0, errCredentials
	}
	switch c.TokenURI {
	case "":
		c.TokenURI = tokenURL
	case tokenURL, "https://www.googleapis.com/oauth2/v4/token", "https://accounts.google.com/o/oauth2/token":
	default:
		return "", 0, errors.New("gcsremote: untrusted OAuth token endpoint")
	}
	var form url.Values
	switch c.Type {
	case "service_account":
		jwt, err := c.assertion(o.now())
		if err != nil {
			return "", 0, err
		}
		form = url.Values{"grant_type": {"urn:ietf:params:oauth:grant-type:jwt-bearer"}, "assertion": {jwt}}
	case "authorized_user":
		if c.ClientID == "" || c.Secret == "" || c.Refresh == "" {
			return "", 0, errCredentials
		}
		c.TokenURI = tokenURL
		form = url.Values{"grant_type": {"refresh_token"}, "client_id": {c.ClientID}, "client_secret": {c.Secret}, "refresh_token": {c.Refresh}}
	default:
		return "", 0, errors.New("gcsremote: unsupported ADC credential type; provide Config.TokenSource")
	}
	ctx, cancel := context.WithTimeout(ctx, 15*time.Second)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, c.TokenURI, strings.NewReader(form.Encode()))
	if err != nil {
		return "", 0, errCredentials
	}
	req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	return exchange(o.client, req)
}

func metadataHost(host string) bool {
	u, err := url.Parse("http://" + host)
	if err != nil || u.Host != host || u.Hostname() == "" || strings.ContainsAny(host, "/%?#@\\") || strings.HasSuffix(host, ":") {
		return false
	}
	if p := u.Port(); p != "" {
		n, err := strconv.ParseUint(p, 10, 16)
		if err != nil || n == 0 {
			return false
		}
	}
	name := u.Hostname()
	if ip, err := netip.ParseAddr(name); err == nil {
		if ip.Is6() {
			return strings.HasPrefix(host, "[")
		}
		return !strings.HasPrefix(host, "[")
	}
	if strings.ContainsAny(host, "[]") || len(name) > 253 {
		return false
	}
	for _, label := range strings.Split(name, ".") {
		if len(label) == 0 || len(label) > 63 || label[0] == '-' || label[len(label)-1] == '-' {
			return false
		}
		for _, ch := range label {
			if !(ch >= 'A' && ch <= 'Z' || ch >= 'a' && ch <= 'z' || ch >= '0' && ch <= '9' || ch == '-') {
				return false
			}
		}
	}
	return true
}

func (o tokenOptions) instanceToken(ctx context.Context) (string, time.Duration, error) {
	host := os.Getenv("GCE_METADATA_HOST")
	if host == "" {
		host = "169.254.169.254"
	}
	if !metadataHost(host) {
		return "", 0, errors.New("gcsremote: invalid metadata host")
	}
	ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, "http://"+host+"/computeMetadata/v1/instance/service-accounts/default/token", nil)
	if err != nil {
		return "", 0, errCredentials
	}
	req.Header.Set("Metadata-Flavor", "Google")
	return exchange(o.metadata, req)
}

func exchange(client *http.Client, req *http.Request) (string, time.Duration, error) {
	resp, err := client.Do(req)
	if err != nil {
		if err := req.Context().Err(); err != nil {
			return "", 0, err
		}
		var timeout net.Error
		if errors.As(err, &timeout) && timeout.Timeout() {
			return "", 0, context.DeadlineExceeded
		}
		return "", 0, errors.New("gcsremote: token exchange failed")
	}
	defer resp.Body.Close()
	if resp.StatusCode != 200 {
		return "", 0, fmt.Errorf("gcsremote: token exchange HTTP status %d", resp.StatusCode)
	}
	raw, err := protocol.Body(resp.Body, jsonLimit)
	var result struct {
		Token string `json:"access_token"`
		Life  int64  `json:"expires_in"`
		Type  string `json:"token_type"`
	}
	if err != nil || json.Unmarshal(raw, &result) != nil || result.Life < 1 || result.Life > math.MaxInt64/int64(time.Second) || result.Type != "" && !strings.EqualFold(result.Type, "Bearer") {
		return "", 0, errToken
	}
	token, err := cleanToken(result.Token)
	return token, time.Duration(result.Life) * time.Second, err
}
