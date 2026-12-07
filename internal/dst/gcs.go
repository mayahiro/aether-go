package dst

import (
	"encoding/json"
	"io"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"sync"
)

// GCSBucket models conditional object operations under one listable prefix.
type GCSBucket struct {
	bucket, prefix string
	mu             sync.Mutex
	objects        map[string]gcsObject
	serial         int64
}
type gcsObject struct {
	generation string
	data       []byte
}

// NewGCSBucket allows replacements only for refs and the release manifest.
func NewGCSBucket(bucket, prefix string) *GCSBucket {
	return &GCSBucket{bucket: bucket, prefix: strings.Trim(prefix, "/"), objects: make(map[string]gcsObject)}
}

func (b *GCSBucket) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	base := "/storage/v1/b/" + b.bucket + "/o"
	path := r.URL.EscapedPath()
	q := r.URL.Query()
	prefix := b.prefix
	if prefix != "" {
		prefix += "/"
	}
	if r.Method == "GET" && path == base {
		if q.Get("prefix") != prefix || q.Get("maxResults") != "1" || q.Get("fields") != "kind" {
			w.WriteHeader(403)
			return
		}
		io.WriteString(w, `{"kind":"storage#objects"}`)
		return
	}
	upload := r.Method == "POST" && path == "/upload"+base
	media := strings.HasPrefix(path, "/download"+base+"/")
	metadata := strings.HasPrefix(path, base+"/")
	name := q.Get("name")
	if !upload {
		if !media && !metadata {
			w.WriteHeader(403)
			return
		}
		if r.Method != "GET" {
			w.WriteHeader(403)
			return
		}
		if metadata && q.Get("alt") == "media" {
			w.WriteHeader(303)
			return
		}
		if media && q.Get("alt") != "media" || metadata && q.Get("fields") != "generation" {
			w.WriteHeader(400)
			return
		}
		raw := strings.TrimPrefix(strings.TrimPrefix(path, "/download"), base+"/")
		if strings.Contains(raw, "/") {
			w.WriteHeader(400)
			return
		}
		var err error
		name, err = url.PathUnescape(raw)
		if err != nil {
			w.WriteHeader(400)
			return
		}
	}
	if !strings.HasPrefix(name, prefix) {
		w.WriteHeader(403)
		return
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	obj, exists := b.objects[name]
	if !upload && !exists {
		w.WriteHeader(404)
		return
	}
	expected := q.Get("ifGenerationMatch")
	if expected != "" && (exists && expected != obj.generation || !exists && expected != "0") ||
		q.Has("generation") && q.Get("generation") != obj.generation {
		w.WriteHeader(412)
		io.WriteString(w, `{"error":{"errors":[{"reason":"conditionNotMet"}]}}`)
		return
	}
	if upload {
		key := strings.TrimPrefix(name, prefix)
		if exists && !strings.HasPrefix(key, "refs/") && key != "releases/manifest.json" {
			w.WriteHeader(403)
			return
		}
		if expected == "" || q.Get("uploadType") != "media" {
			w.WriteHeader(400)
			return
		}
		p, err := io.ReadAll(r.Body)
		if err != nil {
			w.WriteHeader(400)
			return
		}
		b.serial++
		obj = gcsObject{strconv.FormatInt(b.serial, 10), p}
		b.objects[name] = obj
	}
	if media {
		w.Header().Set("X-Goog-Generation", obj.generation)
		w.Write(obj.data)
	} else {
		json.NewEncoder(w).Encode(map[string]string{"generation": obj.generation})
	}
}
