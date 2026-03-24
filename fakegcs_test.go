package buf

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"testing"

	"cloud.google.com/go/storage"
	"google.golang.org/api/option"
)

type fakeObject struct {
	data           []byte
	generation     int64
	metadata       map[string]string
	componentCount int
}

type fakeGCS struct {
	mu      sync.Mutex
	objects map[string]*fakeObject // key: "bucket/object"
	nextGen int64
}

func newFakeGCS() *fakeGCS {
	return &fakeGCS{
		objects: make(map[string]*fakeObject),
		nextGen: 1,
	}
}

func (f *fakeGCS) allocGen() int64 {
	gen := f.nextGen
	f.nextGen++
	return gen
}

func (f *fakeGCS) client(t *testing.T) *storage.Client {
	t.Helper()
	client, err := storage.NewClient(context.Background(),
		option.WithHTTPClient(&http.Client{Transport: f}),
		option.WithoutAuthentication(),
	)
	if err != nil {
		t.Fatalf("creating storage client: %v", err)
	}
	t.Cleanup(func() { client.Close() })
	return client
}

func (f *fakeGCS) objectJSON(bucket string, obj *fakeObject, name string) map[string]any {
	m := map[string]any{
		"kind":            "storage#object",
		"name":            name,
		"bucket":          bucket,
		"generation":      strconv.FormatInt(obj.generation, 10),
		"metageneration":  "1",
		"size":            strconv.FormatInt(int64(len(obj.data)), 10),
		"contentType":     "application/octet-stream",
		"componentCount":  obj.componentCount,
		"storageClass":    "STANDARD",
		"timeCreated":     "2025-01-01T00:00:00.000Z",
		"updated":         "2025-01-01T00:00:00.000Z",
		"timeStorageClassUpdated": "2025-01-01T00:00:00.000Z",
	}
	if obj.metadata != nil {
		m["metadata"] = obj.metadata
	}
	return m
}

func jsonResponse(status int, body any) *http.Response {
	data, _ := json.Marshal(body)
	return &http.Response{
		StatusCode: status,
		Header:     http.Header{"Content-Type": []string{"application/json"}},
		Body:       io.NopCloser(bytes.NewReader(data)),
	}
}

func preconditionFailed() *http.Response {
	return jsonResponse(http.StatusPreconditionFailed, map[string]any{
		"error": map[string]any{
			"code":    412,
			"message": "Precondition Failed",
		},
	})
}

func notFound(name string) *http.Response {
	return jsonResponse(http.StatusNotFound, map[string]any{
		"error": map[string]any{
			"code":    404,
			"message": fmt.Sprintf("No such object: %s", name),
		},
	})
}

// checkPreconditions checks ifGenerationMatch/ifGenerationNotMatch query params.
// Returns a non-nil *http.Response if a precondition fails.
func (f *fakeGCS) checkPreconditions(key string, query url.Values) *http.Response {
	obj := f.objects[key]
	currentGen := int64(0)
	if obj != nil {
		currentGen = obj.generation
	}

	if v := query.Get("ifGenerationMatch"); v != "" {
		wantGen, _ := strconv.ParseInt(v, 10, 64)
		if wantGen == 0 {
			// DoesNotExist semantics: object must not exist.
			if obj != nil {
				return preconditionFailed()
			}
		} else if currentGen != wantGen {
			return preconditionFailed()
		}
	}

	if v := query.Get("ifGenerationNotMatch"); v != "" {
		wantGen, _ := strconv.ParseInt(v, 10, 64)
		if wantGen == 0 {
			// Object must exist.
			if obj == nil {
				return preconditionFailed()
			}
		} else if currentGen == wantGen {
			return preconditionFailed()
		}
	}

	return nil
}

// URL pattern regexes for the JSON API.
var (
	// POST /upload/storage/v1/b/{bucket}/o — multipart upload
	uploadRe = regexp.MustCompile(`^/upload/storage/v1/b/([^/]+)/o$`)
	// POST /storage/v1/b/{bucket}/o/{object}/compose
	composeRe = regexp.MustCompile(`^/storage/v1/b/([^/]+)/o/(.+)/compose$`)
	// POST /storage/v1/b/{srcBucket}/o/{srcObject}/rewriteTo/b/{dstBucket}/o/{dstObject}
	rewriteRe = regexp.MustCompile(`^/storage/v1/b/([^/]+)/o/(.+)/rewriteTo/b/([^/]+)/o/(.+)$`)
	// GET|PATCH|DELETE /storage/v1/b/{bucket}/o/{object}
	objectRe = regexp.MustCompile(`^/storage/v1/b/([^/]+)/o/(.+)$`)
)

func (f *fakeGCS) RoundTrip(req *http.Request) (*http.Response, error) {
	f.mu.Lock()
	defer f.mu.Unlock()

	path := req.URL.Path

	switch {
	case req.Method == http.MethodPost && uploadRe.MatchString(path):
		return f.handleUpload(req)
	case req.Method == http.MethodPost && composeRe.MatchString(path):
		return f.handleCompose(req)
	case req.Method == http.MethodPost && rewriteRe.MatchString(path):
		return f.handleRewrite(req)
	case objectRe.MatchString(path):
		switch req.Method {
		case http.MethodGet:
			if req.URL.Query().Get("alt") == "media" {
				return f.handleRead(req)
			}
			return f.handleGetAttrs(req)
		case http.MethodPatch:
			return f.handlePatch(req)
		case http.MethodDelete:
			return f.handleDelete(req)
		}
	}

	// Also handle XML-style reads: GET /{bucket}/{object}
	if req.Method == http.MethodGet && !strings.HasPrefix(path, "/storage/") && !strings.HasPrefix(path, "/upload/") {
		return f.handleXMLRead(req)
	}

	return jsonResponse(http.StatusNotFound, map[string]any{
		"error": map[string]any{
			"code":    404,
			"message": fmt.Sprintf("unhandled: %s %s", req.Method, path),
		},
	}), nil
}

func (f *fakeGCS) handleUpload(req *http.Request) (*http.Response, error) {
	matches := uploadRe.FindStringSubmatch(req.URL.Path)
	bucket := matches[1]

	// Parse the multipart body to get the object name and data.
	ct := req.Header.Get("Content-Type")
	var name string
	var data []byte

	if strings.HasPrefix(ct, "multipart/related") {
		// Multipart upload: first part is JSON metadata, second is data.
		boundary := extractBoundary(ct)
		body, _ := io.ReadAll(req.Body)
		parts := splitMultipart(body, boundary)
		if len(parts) >= 2 {
			var meta map[string]any
			json.Unmarshal(parts[0], &meta)
			if n, ok := meta["name"].(string); ok {
				name = n
			}
			data = parts[1]
		}
	}

	if name == "" {
		name = req.URL.Query().Get("name")
	}

	key := bucket + "/" + name

	if resp := f.checkPreconditions(key, req.URL.Query()); resp != nil {
		return resp, nil
	}

	gen := f.allocGen()
	f.objects[key] = &fakeObject{
		data:       data,
		generation: gen,
	}

	return jsonResponse(http.StatusOK, f.objectJSON(bucket, f.objects[key], name)), nil
}

func (f *fakeGCS) handleCompose(req *http.Request) (*http.Response, error) {
	matches := composeRe.FindStringSubmatch(req.URL.Path)
	bucket := matches[1]
	dstName, _ := url.PathUnescape(matches[2])
	dstKey := bucket + "/" + dstName

	if resp := f.checkPreconditions(dstKey, req.URL.Query()); resp != nil {
		return resp, nil
	}

	var body struct {
		SourceObjects []struct {
			Name string `json:"name"`
		} `json:"sourceObjects"`
	}
	json.NewDecoder(req.Body).Decode(&body)

	var combined []byte
	for _, src := range body.SourceObjects {
		srcKey := bucket + "/" + src.Name
		if obj, ok := f.objects[srcKey]; ok {
			combined = append(combined, obj.data...)
		}
	}

	gen := f.allocGen()
	f.objects[dstKey] = &fakeObject{
		data:           combined,
		generation:     gen,
		metadata:       f.objects[dstKey].metadata, // preserve metadata if it existed
		componentCount: len(body.SourceObjects),
	}

	return jsonResponse(http.StatusOK, f.objectJSON(bucket, f.objects[dstKey], dstName)), nil
}

func (f *fakeGCS) handleRewrite(req *http.Request) (*http.Response, error) {
	matches := rewriteRe.FindStringSubmatch(req.URL.Path)
	srcBucket := matches[1]
	srcName, _ := url.PathUnescape(matches[2])
	dstBucket := matches[3]
	dstName, _ := url.PathUnescape(matches[4])

	srcKey := srcBucket + "/" + srcName
	dstKey := dstBucket + "/" + dstName

	// Check source preconditions.
	srcQuery := make(url.Values)
	if v := req.URL.Query().Get("ifSourceGenerationMatch"); v != "" {
		srcQuery.Set("ifGenerationMatch", v)
	}
	if resp := f.checkPreconditions(srcKey, srcQuery); resp != nil {
		return resp, nil
	}

	// Check destination preconditions.
	if resp := f.checkPreconditions(dstKey, req.URL.Query()); resp != nil {
		return resp, nil
	}

	srcObj := f.objects[srcKey]
	if srcObj == nil {
		return notFound(srcKey), nil
	}

	gen := f.allocGen()
	dataCopy := make([]byte, len(srcObj.data))
	copy(dataCopy, srcObj.data)
	f.objects[dstKey] = &fakeObject{
		data:       dataCopy,
		generation: gen,
	}

	resource := f.objectJSON(dstBucket, f.objects[dstKey], dstName)
	return jsonResponse(http.StatusOK, map[string]any{
		"kind":                "storage#rewriteResponse",
		"done":                true,
		"totalBytesRewritten": strconv.FormatInt(int64(len(srcObj.data)), 10),
		"objectSize":          strconv.FormatInt(int64(len(srcObj.data)), 10),
		"resource":            resource,
	}), nil
}

func (f *fakeGCS) handleGetAttrs(req *http.Request) (*http.Response, error) {
	matches := objectRe.FindStringSubmatch(req.URL.Path)
	bucket := matches[1]
	name, _ := url.PathUnescape(matches[2])
	key := bucket + "/" + name

	obj := f.objects[key]
	if obj == nil {
		return notFound(key), nil
	}

	if resp := f.checkPreconditions(key, req.URL.Query()); resp != nil {
		return resp, nil
	}

	return jsonResponse(http.StatusOK, f.objectJSON(bucket, obj, name)), nil
}

func (f *fakeGCS) handlePatch(req *http.Request) (*http.Response, error) {
	matches := objectRe.FindStringSubmatch(req.URL.Path)
	bucket := matches[1]
	name, _ := url.PathUnescape(matches[2])
	key := bucket + "/" + name

	obj := f.objects[key]
	if obj == nil {
		return notFound(key), nil
	}

	if resp := f.checkPreconditions(key, req.URL.Query()); resp != nil {
		return resp, nil
	}

	var patch map[string]any
	json.NewDecoder(req.Body).Decode(&patch)

	if md, ok := patch["metadata"].(map[string]any); ok {
		if obj.metadata == nil {
			obj.metadata = make(map[string]string)
		}
		for k, v := range md {
			if s, ok := v.(string); ok {
				obj.metadata[k] = s
			}
		}
	}

	gen := f.allocGen()
	obj.generation = gen

	return jsonResponse(http.StatusOK, f.objectJSON(bucket, obj, name)), nil
}

func (f *fakeGCS) handleDelete(req *http.Request) (*http.Response, error) {
	matches := objectRe.FindStringSubmatch(req.URL.Path)
	bucket := matches[1]
	name, _ := url.PathUnescape(matches[2])
	key := bucket + "/" + name

	if f.objects[key] == nil {
		return notFound(key), nil
	}

	delete(f.objects, key)
	return &http.Response{
		StatusCode: http.StatusNoContent,
		Header:     http.Header{},
		Body:       io.NopCloser(bytes.NewReader(nil)),
	}, nil
}

func (f *fakeGCS) handleRead(req *http.Request) (*http.Response, error) {
	matches := objectRe.FindStringSubmatch(req.URL.Path)
	bucket := matches[1]
	name, _ := url.PathUnescape(matches[2])
	key := bucket + "/" + name

	obj := f.objects[key]
	if obj == nil {
		return notFound(key), nil
	}

	data := obj.data
	status := http.StatusOK

	if rangeHeader := req.Header.Get("Range"); rangeHeader != "" {
		start, end := parseRange(rangeHeader, int64(len(data)))
		data = data[start : end+1]
		status = http.StatusPartialContent
	}

	return &http.Response{
		StatusCode:    status,
		Header:        http.Header{"Content-Type": []string{"application/octet-stream"}},
		Body:          io.NopCloser(bytes.NewReader(data)),
		ContentLength: int64(len(data)),
	}, nil
}

func (f *fakeGCS) handleXMLRead(req *http.Request) (*http.Response, error) {
	// XML-style: /{bucket}/{object}
	path := strings.TrimPrefix(req.URL.Path, "/")
	idx := strings.Index(path, "/")
	if idx < 0 {
		return notFound(path), nil
	}
	bucket := path[:idx]
	name := path[idx+1:]
	key := bucket + "/" + name

	obj := f.objects[key]
	if obj == nil {
		return notFound(key), nil
	}

	data := obj.data
	status := http.StatusOK

	if rangeHeader := req.Header.Get("Range"); rangeHeader != "" {
		start, end := parseRange(rangeHeader, int64(len(data)))
		data = data[start : end+1]
		status = http.StatusPartialContent
	}

	return &http.Response{
		StatusCode:    status,
		Header:        http.Header{"Content-Type": []string{"application/octet-stream"}},
		Body:          io.NopCloser(bytes.NewReader(data)),
		ContentLength: int64(len(data)),
	}, nil
}

// parseRange parses "bytes=start-end" range headers.
func parseRange(header string, size int64) (int64, int64) {
	header = strings.TrimPrefix(header, "bytes=")
	parts := strings.SplitN(header, "-", 2)
	start, _ := strconv.ParseInt(parts[0], 10, 64)
	end := size - 1
	if len(parts) > 1 && parts[1] != "" {
		end, _ = strconv.ParseInt(parts[1], 10, 64)
	}
	if end >= size {
		end = size - 1
	}
	return start, end
}

// extractBoundary parses the boundary from a Content-Type header.
func extractBoundary(ct string) string {
	for _, param := range strings.Split(ct, ";") {
		param = strings.TrimSpace(param)
		if strings.HasPrefix(param, "boundary=") {
			return strings.Trim(strings.TrimPrefix(param, "boundary="), "\"")
		}
	}
	return ""
}

// splitMultipart splits a multipart body into parts by boundary.
func splitMultipart(body []byte, boundary string) [][]byte {
	delim := []byte("--" + boundary)
	parts := bytes.Split(body, delim)

	var result [][]byte
	for _, part := range parts {
		// Skip preamble and closing boundary.
		if len(part) == 0 || bytes.Equal(bytes.TrimSpace(part), []byte("--")) {
			continue
		}
		// Strip headers (separated from body by \r\n\r\n).
		if idx := bytes.Index(part, []byte("\r\n\r\n")); idx >= 0 {
			result = append(result, part[idx+4:])
		}
	}
	return result
}
