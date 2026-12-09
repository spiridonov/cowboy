// Command queryload tests the query path of a Cowboy gateway: what it answers, whether the answer is right, and what it costs. It has six
// commands, each with its own flags (-h):
//
//	matrix   which LogQL queries and Loki endpoints the gateway answers (a table of statuses; nothing is checked but the status)
//	seed     pushes a deterministic data set, with the timestamps it asks for, in waves
//	verify   runs the queries the gateway supports against that data set and compares every answer with the one computed from the generator
//	seam     pushes live, a line a second for each stream, and asks for windows of the last minutes while the lines move from the Ingesters to
//	         chunks, checking that every line acknowledged is there once (the merge of recent and stored data, DESIGN.md 2.3)
//	lag      how long a pushed line takes to show up in a query
//	load     runs a mix of queries at a concurrency for a time and reports latency, errors and bytes for each kind
//
// It uses the standard library only, so it builds without the k6 tree: GOOS=linux GOARCH=arm64 go build ./cmd/queryload, and runs in the compose
// network from any image (README.md of tools/dev/compose, "Query load test").
package main

import (
	"bytes"
	"compress/gzip"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"strconv"
	"strings"
	"time"
)

// target is a gateway and the tenant that is asked.
type target struct {
	url    string
	tenant string
	client *http.Client
}

func addTarget(fs *flag.FlagSet, tenant string) *target {
	t := &target{client: &http.Client{Timeout: 5 * time.Minute, Transport: &http.Transport{MaxIdleConnsPerHost: 512, MaxConnsPerHost: 0}}}
	fs.StringVar(&t.url, "url", "http://gateway:3100", "the gateway")
	fs.StringVar(&t.tenant, "tenant", tenant, "the tenant (X-Scope-OrgID)")
	return t
}

// reply is an answer of the gateway.
type reply struct {
	status int
	body   []byte
	took   time.Duration
}

// get sends a GET with the headers of Loki's own clients (the categorized answer says the structured metadata of a line apart from the labels).
func (t *target) get(path string, q url.Values) (reply, error) {
	req, err := http.NewRequest(http.MethodGet, t.url+path+"?"+q.Encode(), nil)
	if err != nil {
		return reply{}, err
	}
	req.Header.Set("X-Scope-OrgID", t.tenant)
	req.Header.Set("X-Loki-Response-Encoding-Flags", "categorize-labels")
	began := time.Now()
	resp, err := t.client.Do(req)
	if err != nil {
		return reply{}, err
	}
	defer resp.Body.Close()
	body, err := io.ReadAll(resp.Body)
	return reply{resp.StatusCode, body, time.Since(began)}, err
}

type pushStream struct {
	Stream map[string]string `json:"stream"`
	Values [][]any           `json:"values"`
}

// push sends streams as one JSON push, gzipped, and returns the status.
func (t *target) push(streams []pushStream) (int, string, error) {
	var buf bytes.Buffer
	gz := gzip.NewWriter(&buf)
	if err := json.NewEncoder(gz).Encode(map[string]any{"streams": streams}); err != nil {
		return 0, "", err
	}
	if err := gz.Close(); err != nil {
		return 0, "", err
	}
	req, err := http.NewRequest(http.MethodPost, t.url+"/loki/api/v1/push", &buf)
	if err != nil {
		return 0, "", err
	}
	req.Header.Set("X-Scope-OrgID", t.tenant)
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Content-Encoding", "gzip")
	resp, err := t.client.Do(req)
	if err != nil {
		return 0, "", err
	}
	defer resp.Body.Close()
	b, _ := io.ReadAll(io.LimitReader(resp.Body, 512))
	return resp.StatusCode, strings.TrimSpace(string(b)), nil
}

func main() {
	if len(os.Args) < 2 {
		fmt.Fprintln(os.Stderr, "usage: queryload matrix|seed|verify|seam|lag|load [flags]")
		os.Exit(2)
	}
	cmds := map[string]func([]string) int{"matrix": cmdMatrix, "seed": cmdSeed, "verify": cmdVerify, "seam": cmdSeam, "load": cmdLoad, "lag": cmdLag, "diff": cmdDiff}
	run, ok := cmds[os.Args[1]]
	if !ok {
		fmt.Fprintf(os.Stderr, "queryload: no command %q\n", os.Args[1])
		os.Exit(2)
	}
	os.Exit(run(os.Args[2:]))
}

// parseTime reads a time as nanoseconds, RFC 3339, "now" or "now-1h".
func parseTime(s string) (int64, error) {
	if s == "now" {
		return time.Now().UnixNano(), nil
	}
	if rest, ok := strings.CutPrefix(s, "now-"); ok {
		d, err := time.ParseDuration(rest)
		if err != nil {
			return 0, err
		}
		return time.Now().Add(-d).UnixNano(), nil
	}
	if n, err := strconv.ParseInt(s, 10, 64); err == nil {
		return n, nil
	}
	t, err := time.Parse(time.RFC3339Nano, s)
	if err != nil {
		return 0, fmt.Errorf("bad time %q", s)
	}
	return t.UnixNano(), nil
}
