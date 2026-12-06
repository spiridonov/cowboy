// Package loadgen is a k6 extension, k6/x/cowboyload, that makes the push requests of the realistic load test (load-realistic.js): log lines
// of the kinds real services write, from thousands of tenants of every size, over millions of streams, thick and thin, whose labels change
// as pods are replaced. It does not send anything: it returns the body of a request, and k6 sends it, so that k6's own metrics are the
// ones of the run.
package loadgen

import (
	"fmt"
	"sync"
	"time"

	"github.com/grafana/sobek"
	"go.k6.io/k6/js/common"
	"go.k6.io/k6/js/modules"
)

func init() {
	modules.Register("k6/x/cowboyload", new(Root))
}

// Root is the module.
type Root struct{}

// NewModuleInstance makes the module of one virtual user.
func (*Root) NewModuleInstance(vu modules.VU) modules.Instance { return &Module{vu: vu} }

var (
	sharedMu   sync.Mutex
	sharedPool *Pool
	sharedCfg  Config
	sharedN    int
)

// Module is what a script imports.
type Module struct {
	vu modules.VU
}

// Exports is the module's default export.
func (m *Module) Exports() modules.Exports { return modules.Exports{Default: m} }

func num(o map[string]interface{}, key string, fallback float64) float64 {
	switch v := o[key].(type) {
	case int64:
		return float64(v)
	case float64:
		return v
	case int:
		return float64(v)
	}
	return fallback
}

// Open returns the virtual user's handle onto the pod's pool, which the first call makes from the options (tenants, streams, pods, pod, seed,
// sigma, lifetimeSec, burst, totalMBps, seedStreams, seedPerSec) and the others share: a pod has one pool and a thousand virtual users.
func (m *Module) Open(opts map[string]interface{}) (*VUHandle, error) {
	cfg := Config{
		Seed:        uint64(num(opts, "seed", 1)),
		Tenants:     int(num(opts, "tenants", 0)),
		Streams:     int(num(opts, "streams", 0)),
		Pods:        int(num(opts, "pods", 1)),
		Pod:         int(num(opts, "pod", 0)),
		Sigma:       num(opts, "sigma", 0),
		LifetimeSec: num(opts, "lifetimeSec", 0),
		Burst:       num(opts, "burst", 0),
		TotalMBps:   num(opts, "totalMBps", 0),
		MetaShare:   num(opts, "metaShare", 0),
		SeedStreams: int(num(opts, "seedStreams", 0)),
		SeedPerSec:  num(opts, "seedPerSec", 0),
	}
	sharedMu.Lock()
	if sharedPool == nil {
		p, err := NewPool(cfg)
		if err != nil {
			sharedMu.Unlock()
			return nil, err
		}
		sharedPool, sharedCfg = p, cfg
		fmt.Println("cowboyload:", p.Describe())
	} else if sharedCfg != cfg {
		sharedMu.Unlock()
		return nil, fmt.Errorf("cowboyload: the options of Open differ between virtual users")
	}
	p := sharedPool
	sharedN++
	id := sharedN
	sharedMu.Unlock()
	return &VUHandle{m: m, h: p.NewHandle(uint64(id)), p: p}, nil
}

// VUHandle is the handle a script sees.
type VUHandle struct {
	m *Module
	h *Handle
	p *Pool
}

func (h *VUHandle) request(r Request) *sobek.Object {
	rt := h.m.vu.Runtime()
	o := rt.NewObject()
	for k, v := range map[string]interface{}{
		"body":      rt.NewArrayBuffer(r.Body),
		"tenant":    r.Tenant,
		"streams":   r.Streams,
		"lines":     r.Lines,
		"bytes":     r.Bytes,
		"metaBytes": r.MetaBytes,
	} {
		if err := o.Set(k, v); err != nil {
			common.Throw(rt, err)
		}
	}
	return o
}

// Next is the next push of the load: its body (an ArrayBuffer), the tenant, and how many streams, lines and bytes of lines it holds.
func (h *VUHandle) Next() *sobek.Object { return h.request(h.h.Next(time.Now())) }

// Seed is the next request of the seeding pass, or null when the pod has made every stream known.
func (h *VUHandle) Seed() *sobek.Object {
	r := h.h.Seed(time.Now())
	if r == nil {
		return nil
	}
	return h.request(*r)
}

// SeedRequests is how many requests the seeding pass of this pod has.
func (h *VUHandle) SeedRequests() int { return h.p.SeedRequests() }

// MeanRequestBytes is the mean size of a push, in bytes of lines: a rate of bytes divided by it is a rate of pushes.
func (h *VUHandle) MeanRequestBytes() float64 { return h.p.MeanRequestBytes }

// OwnedStreams is the streams of this pod.
func (h *VUHandle) OwnedStreams() int { return h.p.OwnedStreams() }
