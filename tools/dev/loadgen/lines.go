package loadgen

import (
	"math"
	"strconv"
	"strings"
	"time"
)

type kind byte

const (
	kLit kind = iota
	kInt3
	kInt6
	kInt9
	kH8
	kH16
	kH32
	kUUID
	kIP
	kPort
	kDur
	kPath
	kWord
	kUser
	kEmail
	kErr
	kStatus
	kMethod
	kBytes
	kSQL
	kB64
)

var kindNames = map[string]kind{
	"i": kInt3, "n": kInt6, "N": kInt9, "h8": kH8, "h16": kH16, "h32": kH32, "uuid": kUUID, "ip": kIP, "port": kPort, "dur": kDur,
	"path": kPath, "w": kWord, "user": kUser, "email": kEmail, "err": kErr, "status": kStatus, "method": kMethod, "bytes": kBytes,
	"sql": kSQL, "b64": kB64,
}

type part struct {
	k   kind
	n   int // the argument of {b64:40}
	lit string
}

type tmpl []part

// compile splits "a {w} b" into literals and placeholders. A placeholder is {name} or {name:n}.
func compile(s string) tmpl {
	var t tmpl
	for {
		i := strings.IndexByte(s, '{')
		if i < 0 {
			break
		}
		j := strings.IndexByte(s[i:], '}')
		if j < 0 {
			break
		}
		if i > 0 {
			t = append(t, part{lit: s[:i]})
		}
		name := s[i+1 : i+j]
		arg := 0
		if c := strings.IndexByte(name, ':'); c >= 0 {
			arg, _ = strconv.Atoi(name[c+1:])
			name = name[:c]
		}
		k, ok := kindNames[name]
		if !ok {
			panic("loadgen: unknown placeholder {" + name + "} in " + s)
		}
		t = append(t, part{k: k, n: arg})
		s = s[i+j+1:]
	}
	if s != "" {
		t = append(t, part{lit: s})
	}
	return t
}

func compileAll(ss []string) []tmpl {
	out := make([]tmpl, len(ss))
	for i, s := range ss {
		out[i] = compile(s)
	}
	return out
}

// A msg is what a program says: some text, then key=value pairs. Each family writes the pairs its own way (logfmt keeps them as they
// are, JSON makes fields of them, Java and Python leave them at the end of the text).
type msg struct {
	text tmpl
	kv   []kv
}

type kv struct {
	key     string
	val     tmpl
	quoted  bool // the template wrote the value in double quotes
	numeric bool // the value is one number placeholder, which JSON writes without quotes
}

func compileMsg(s string) msg {
	cut := -1
	for i := 0; i < len(s); i++ {
		if s[i] != '=' {
			continue
		}
		j := i
		for j > 0 && s[j-1] != ' ' {
			j--
		}
		if j > 0 && j < i {
			cut = j
			break
		}
	}
	if cut < 0 {
		return msg{text: compile(s)}
	}
	m := msg{text: compile(strings.TrimRight(s[:cut], " "))}
	rest := s[cut:]
	for rest != "" {
		eq := strings.IndexByte(rest, '=')
		if eq < 0 {
			break
		}
		key := rest[:eq]
		rest = rest[eq+1:]
		var val string
		quoted := false
		if strings.HasPrefix(rest, `"`) {
			end := strings.IndexByte(rest[1:], '"')
			val, rest, quoted = rest[1:1+end], strings.TrimPrefix(rest[2+end:], " "), true
		} else if sp := strings.IndexByte(rest, ' '); sp >= 0 {
			val, rest = rest[:sp], rest[sp+1:]
		} else {
			val, rest = rest, ""
		}
		t := compile(val)
		numeric := false
		if len(t) == 1 {
			switch t[0].k {
			case kInt3, kInt6, kInt9, kBytes, kStatus, kPort:
				numeric = true
			}
		}
		m.kv = append(m.kv, kv{key: key, val: t, quoted: quoted, numeric: numeric})
	}
	return m
}

func compileMsgs(ss []string) []msg {
	out := make([]msg, len(ss))
	for i, s := range ss {
		out[i] = compileMsg(s)
	}
	return out
}

var (
	tInfo   = compileMsgs(infoMsgs)
	tDebug  = compileMsgs(debugMsgs)
	tWarn   = compileMsgs(warnMsgs)
	tErr    = compileMsgs(errMsgs)
	tKlog   = compileAll(klogMsgs)
	tPG     = compileAll(pgMsgs)
	tPaths  = compileAll(pathTemplates)
	tSQL    = compileAll(sqlTemplates)
	statusT = []int{200, 200, 200, 200, 200, 200, 200, 200, 201, 204, 204, 301, 304, 304, 400, 401, 403, 404, 404, 429, 500, 502, 503}
	methodT = []string{"GET", "GET", "GET", "GET", "GET", "GET", "GET", "POST", "POST", "POST", "PUT", "PATCH", "DELETE", "OPTIONS"}
)

// extras are the fields a service puts on every line besides its message.
var extras = func() []kv {
	var out []kv
	for _, s := range []string{`request_id={h32}`, `user={user}`, `org_id={n}`, `remote_addr={ip}`, `component={w}`, `version=v{i}.{i}.{i}`, `shard={i}`, `bytes={bytes}`, `duration={dur}`} {
		m := compileMsg("x " + s)
		out = append(out, m.kv...)
	}
	return out
}()

// Family is the style of the lines of a stream.
type Family int

// The families, in the order of their weights in familyWeights.
const (
	LogfmtGo Family = iota // key=value lines of a Go service
	JSONApp                // one JSON object a line
	Nginx                  // the combined access log
	Envoy                  // the JSON access log of a sidecar proxy
	Klog                   // Kubernetes components
	Java                   // a log4j line, with stack traces
	Python                 // the logging module's line, with tracebacks
	Postgres               // the database's own log
	Payload                // a big JSON line: a request and its response
	numFamilies
)

// familyWeights are shares of the streams (not of the bytes).
var familyWeights = [numFamilies]int{LogfmtGo: 18, JSONApp: 25, Nginx: 3, Envoy: 0, Klog: 3, Java: 9, Python: 3, Postgres: 3, Payload: 36}

// gen makes lines. It belongs to one goroutine. The values a real service repeats (its users, its clients' addresses, its paths, the words
// of its own vocabulary, which messages it prints most) are a function of the stream's seed, ctx, drawn with a skew, so that the lines of
// one stream repeat them as the lines of one service do; ids that belong to a request (a trace) are the same for the lines of a moment.
type gen struct {
	r      *rng
	ctx    uint64
	bucket uint64
}

// zipf is an index in [0, n) that is mostly small.
func (g *gen) zipf(n int) int {
	u := g.r.float()
	return int(float64(n) * u * u * u)
}

// pop is a value of the stream's own set of n values of a kind.
func (g *gen) pop(kind uint64, n int) uint64 { return mix(g.ctx, kind<<32+uint64(g.zipf(n))) }

// hexOf writes n hex digits that are a function of h.
func hexOf(dst []byte, h uint64, n int) []byte {
	for k := uint64(1); n > 0; k++ {
		x := h
		if k > 1 {
			x = mix(h, k)
		}
		for i := 0; i < 16 && n > 0; i++ {
			dst = append(dst, hexDigits[x&15])
			x >>= 4
			n--
		}
	}
	return dst
}

// trace is an id of the request the line belongs to: the lines of one stream in the same moment share it, a few at a time.
func (g *gen) trace(dst []byte, n int) []byte {
	return hexOf(dst, mix(g.ctx, g.bucket*4+uint64(g.r.intn(3))), n)
}

func (g *gen) pick(ts []tmpl) tmpl { return ts[g.pop(12, len(ts))%uint64(len(ts))] }

func (g *gen) expand(dst []byte, t tmpl) []byte {
	for _, p := range t {
		if p.k == kLit {
			dst = append(dst, p.lit...)
			continue
		}
		dst = g.appendKind(dst, p)
	}
	return dst
}

func (g *gen) word(dst []byte) []byte {
	return append(dst, words[g.pop(7, 120)%uint64(len(words))]...)
}

func (g *gen) appendKind(dst []byte, p part) []byte {
	r := g.r
	switch p.k {
	case kInt3:
		return appendInt(dst, r.intn(1000))
	case kInt6:
		return appendInt(dst, int(g.pop(1, 4000)%1000000))
	case kInt9:
		return appendInt(dst, int(g.pop(2, 20000)%1000000000))
	case kH8:
		return hexOf(dst, g.pop(3, 60), 8)
	case kH16:
		return g.trace(dst, 16)
	case kH32:
		return g.trace(dst, 32)
	case kUUID:
		return hexOf(dst, g.pop(4, 800), 32)
	case kIP:
		h := g.pop(5, 500)
		if h%10 < 8 {
			dst = append(dst, "10."...)
			dst = appendInt(dst, int(h>>8)%256)
		} else {
			dst = appendInt(dst, 1+int(h>>8)%223)
			dst = append(dst, '.')
			dst = appendInt(dst, int(h>>16)%256)
		}
		dst = append(dst, '.')
		dst = appendInt(dst, int(h>>24)%256)
		dst = append(dst, '.')
		return appendInt(dst, 1+int(h>>32)%254)
	case kPort:
		return appendInt(dst, 1024+r.intn(64000))
	case kDur:
		return appendDuration(dst, math.Round(r.lognormal(1.1)*8)*1e6) // median 8 ms, in nanoseconds, in whole milliseconds above 1
	case kPath:
		return g.expand(dst, tPaths[g.pathIndex()])
	case kWord:
		return g.word(dst)
	case kUser:
		h := g.pop(6, 300)
		if h%4 == 0 {
			dst = append(dst, "svc-"...)
			return append(dst, words[(h>>8)%uint64(len(words))]...)
		}
		dst = append(dst, "u_"...)
		return appendInt(dst, int(h>>8)%400000)
	case kEmail:
		dst = g.word(dst)
		dst = append(dst, '.')
		dst = g.word(dst)
		return append(dst, "@example.com"...)
	case kErr:
		return append(dst, errPhrases[r.intn(len(errPhrases))]...)
	case kStatus:
		return appendInt(dst, statusT[r.intn(len(statusT))])
	case kMethod:
		return append(dst, methodT[r.intn(len(methodT))]...)
	case kBytes:
		v := int(r.lognormal(1.6) * 1200)
		if v > 50_000_000 {
			v = 50_000_000
		}
		return appendInt(dst, v)
	case kSQL:
		return g.expand(dst, tSQL[r.intn(len(tSQL))])
	case kB64:
		n := p.n
		if n == 0 {
			n = 32
		}
		return r.appendB64(dst, n)
	}
	return dst
}

// pathIndex prefers the few paths that real services get most of their requests on.
func (g *gen) pathIndex() int {
	if g.r.intn(100) < 35 {
		return g.r.intn(5)
	}
	return int(g.pop(13, len(tPaths)) % uint64(len(tPaths)))
}

func appendDuration(dst []byte, ns float64) []byte {
	// three significant digits, as the Go runtime's Duration.String and most tracers print
	if ns >= 1e3 {
		mag := math.Pow(10, math.Floor(math.Log10(ns))-2)
		ns = math.Round(ns/mag) * mag
	}
	switch {
	case ns < 1e3:
		dst = strconv.AppendFloat(dst, ns, 'f', 0, 64)
		return append(dst, "ns"...)
	case ns < 1e6:
		dst = strconv.AppendFloat(dst, ns/1e3, 'f', 3, 64)
		return append(dst, "µs"...)
	case ns < 1e9:
		dst = strconv.AppendFloat(dst, ns/1e6, 'f', 3, 64)
		return append(dst, "ms"...)
	default:
		dst = strconv.AppendFloat(dst, ns/1e9, 'f', 3, 64)
		return append(dst, 's')
	}
}

func (g *gen) level() (name string, level int) {
	switch n := g.r.intn(100); {
	case n < 84:
		return "info", 0
	case n < 89:
		return "debug", 1
	case n < 95:
		return "warn", 2
	default:
		return "error", 3
	}
}

// pickMsg is one of the messages of the level that this stream's program prints, a few of them most of the time.
func (g *gen) pickMsg(level int) *msg {
	h := g.pop(8+uint64(level), 40)
	switch level {
	case 1:
		return &tDebug[h%uint64(len(tDebug))]
	case 2:
		return &tWarn[h%uint64(len(tWarn))]
	case 3:
		return &tErr[h%uint64(len(tErr))]
	}
	return &tInfo[h%uint64(len(tInfo))]
}

// plain writes the message as text followed by key=value pairs, the way a Java or Python program prints it.
func (g *gen) plain(dst []byte, level int) []byte {
	m := g.pickMsg(level)
	dst = g.expand(dst, m.text)
	for _, p := range m.kv {
		dst = append(dst, ' ')
		dst = g.appendKV(dst, p)
	}
	return dst
}

func (g *gen) appendKV(dst []byte, p kv) []byte {
	dst = append(dst, p.key...)
	dst = append(dst, '=')
	if p.quoted {
		dst = append(dst, '"')
	}
	dst = g.expand(dst, p.val)
	if p.quoted {
		dst = append(dst, '"')
	}
	return dst
}

// Line appends one line of the family f, made at time ts, and returns it. The same generator state gives the same line.
func (g *gen) Line(dst []byte, f Family, ts time.Time) []byte {
	g.bucket = uint64(ts.UnixNano() / 1_500_000_000)
	switch f {
	case JSONApp:
		return g.jsonApp(dst, ts)
	case Nginx:
		return g.nginx(dst, ts)
	case Envoy:
		return g.envoy(dst, ts)
	case Klog:
		return g.klog(dst, ts)
	case Java:
		return g.java(dst, ts)
	case Python:
		return g.python(dst, ts)
	case Postgres:
		return g.postgres(dst, ts)
	case Payload:
		return g.payload(dst, ts)
	}
	return g.logfmt(dst, ts)
}

func (g *gen) logfmt(dst []byte, ts time.Time) []byte {
	name, lv := g.level()
	dst = append(dst, "ts="...)
	dst = ts.UTC().AppendFormat(dst, "2006-01-02T15:04:05.999999999Z")
	dst = append(dst, " caller="...)
	dst = g.word(dst)
	dst = append(dst, ".go:"...)
	dst = appendInt(dst, 20+g.r.intn(900))
	dst = append(dst, " level="...)
	dst = append(dst, name...)
	if g.r.intn(3) > 0 {
		dst = append(dst, " traceID="...)
		dst = g.r.appendHex(dst, 16+16*g.r.intn(2))
	}
	dst = append(dst, " service="...)
	dst = g.word(dst)
	dst = append(dst, "-api env=prod build="...)
	dst = hexOf(dst, mix(g.ctx, 99), 12)
	m := g.pickMsg(lv)
	dst = append(dst, " msg=\""...)
	dst = g.expand(dst, m.text)
	dst = append(dst, '"')
	for _, p := range m.kv {
		dst = append(dst, ' ')
		dst = g.appendKV(dst, p)
	}
	for i, n := 0, g.r.intn(len(extras)+1); i < n; i++ {
		e := &extras[(i+int(g.ctx%uint64(len(extras))))%len(extras)]
		dst = append(dst, ' ')
		dst = g.appendKV(dst, *e)
	}
	return dst
}

func (g *gen) jsonApp(dst []byte, ts time.Time) []byte {
	name, lv := g.level()
	dst = append(dst, `{"level":"`...)
	dst = append(dst, name...)
	dst = append(dst, `","ts":"`...)
	dst = ts.UTC().AppendFormat(dst, "2006-01-02T15:04:05.000Z")
	dst = append(dst, `","logger":"`...)
	dst = append(dst, loggers[g.pop(20, len(loggers))%uint64(len(loggers))]...)
	dst = append(dst, `","msg":"`...)
	m := g.pickMsg(lv)
	dst = g.expand(dst, m.text)
	dst = append(dst, '"')
	for _, p := range m.kv {
		dst = append(dst, ',', '"')
		dst = append(dst, p.key...)
		dst = append(dst, '"', ':')
		if !p.numeric {
			dst = append(dst, '"')
		}
		dst = g.expand(dst, p.val)
		if !p.numeric {
			dst = append(dst, '"')
		}
	}
	for i, n := 0, g.r.intn(len(extras)+1); i < n; i++ {
		e := &extras[(i+int(g.ctx%uint64(len(extras))))%len(extras)]
		dst = append(dst, ',', '"')
		dst = append(dst, e.key...)
		dst = append(dst, '"', ':')
		if !e.numeric {
			dst = append(dst, '"')
		}
		dst = g.expand(dst, e.val)
		if !e.numeric {
			dst = append(dst, '"')
		}
	}
	dst = append(dst, `,"trace_id":"`...)
	dst = g.trace(dst, 32)
	dst = append(dst, `","span_id":"`...)
	dst = g.trace(dst, 16)
	dst = append(dst, `","service":"`...)
	dst = g.word(dst)
	dst = append(dst, `-`...)
	dst = g.word(dst)
	dst = append(dst, `","env":"prod","build":"`...)
	dst = hexOf(dst, mix(g.ctx, 99), 12)
	dst = append(dst, `","caller":"`...)
	dst = g.word(dst)
	dst = append(dst, `/`...)
	dst = g.word(dst)
	dst = append(dst, `.go:`...)
	dst = appendInt(dst, 20+int(g.pop(18, 300)%900))
	dst = append(dst, `","region":"`...)
	dst = append(dst, regions[mix(g.ctx, 98)%uint64(len(regions))]...)
	dst = append(dst, `","host":"`...)
	dst = g.word(dst)
	dst = append(dst, '-')
	dst = hexOf(dst, g.pop(14, 6), 5)
	if lv == 3 && g.r.intn(100) < 40 {
		dst = append(dst, `","stacktrace":"`...)
		dst = g.goStack(dst)
	}
	return append(dst, `"}`...)
}

func (g *gen) nginx(dst []byte, ts time.Time) []byte {
	r := g.r
	dst = g.appendKind(dst, part{k: kIP})
	dst = append(dst, " - "...)
	if r.intn(5) == 0 {
		dst = g.appendKind(dst, part{k: kUser})
	} else {
		dst = append(dst, '-')
	}
	dst = append(dst, " ["...)
	dst = ts.UTC().AppendFormat(dst, "02/Jan/2006:15:04:05 -0700")
	dst = append(dst, "] \""...)
	dst = g.appendKind(dst, part{k: kMethod})
	dst = append(dst, ' ')
	dst = g.appendKind(dst, part{k: kPath})
	dst = append(dst, " HTTP/1.1\" "...)
	dst = g.appendKind(dst, part{k: kStatus})
	dst = append(dst, ' ')
	dst = g.appendKind(dst, part{k: kBytes})
	dst = append(dst, " \""...)
	dst = append(dst, referers[g.pop(21, len(referers))%uint64(len(referers))]...)
	dst = append(dst, "\" \""...)
	dst = append(dst, userAgents[g.pop(22, len(userAgents))%uint64(len(userAgents))]...)
	dst = append(dst, "\" "...)
	dst = appendInt(dst, 200+r.intn(3000))
	dst = append(dst, ' ')
	dst = strconv.AppendFloat(dst, r.lognormal(1.2)*0.012, 'f', 3, 64)
	dst = append(dst, " [upstream-"...)
	dst = g.word(dst)
	dst = append(dst, "-8080] "...)
	dst = g.appendKind(dst, part{k: kIP})
	dst = append(dst, ':')
	dst = appendInt(dst, 8080)
	return dst
}

func (g *gen) envoy(dst []byte, ts time.Time) []byte {
	r := g.r
	dst = append(dst, `{"start_time":"`...)
	dst = ts.UTC().AppendFormat(dst, "2006-01-02T15:04:05.000Z")
	dst = append(dst, `","method":"`...)
	dst = g.appendKind(dst, part{k: kMethod})
	dst = append(dst, `","path":"`...)
	dst = g.appendKind(dst, part{k: kPath})
	dst = append(dst, `","protocol":"HTTP/2","response_code":`...)
	dst = g.appendKind(dst, part{k: kStatus})
	dst = append(dst, `,"response_flags":"-","bytes_received":`...)
	dst = appendInt(dst, r.intn(4000))
	dst = append(dst, `,"bytes_sent":`...)
	dst = g.appendKind(dst, part{k: kBytes})
	dst = append(dst, `,"duration":`...)
	dst = appendInt(dst, int(r.lognormal(1.2)*9))
	dst = append(dst, `,"upstream_service_time":"`...)
	dst = appendInt(dst, int(r.lognormal(1.2)*8))
	dst = append(dst, `","x_forwarded_for":"`...)
	dst = g.appendKind(dst, part{k: kIP})
	dst = append(dst, `","user_agent":"`...)
	dst = append(dst, userAgents[g.pop(22, len(userAgents))%uint64(len(userAgents))]...)
	dst = append(dst, `","request_id":"`...)
	dst = g.trace(dst, 32)
	dst = append(dst, `","authority":"`...)
	dst = g.word(dst)
	dst = append(dst, `.svc.cluster.local","upstream_host":"`...)
	dst = g.appendKind(dst, part{k: kIP})
	dst = append(dst, ":8080\",\"upstream_cluster\":\"outbound|8080||"...)
	dst = g.word(dst)
	dst = append(dst, '.')
	dst = g.word(dst)
	dst = append(dst, `.svc.cluster.local","route_name":"default","downstream_remote_address":"`...)
	dst = g.appendKind(dst, part{k: kIP})
	dst = append(dst, ':')
	dst = g.appendKind(dst, part{k: kPort})
	return append(dst, `","requested_server_name":"api.example.com"}`...)
}

func (g *gen) klog(dst []byte, ts time.Time) []byte {
	c := "I"
	switch n := g.r.intn(100); {
	case n >= 97:
		c = "E"
	case n >= 92:
		c = "W"
	}
	dst = append(dst, c...)
	dst = ts.UTC().AppendFormat(dst, "0102 15:04:05.000000")
	dst = append(dst, ' ', ' ')
	dst = appendInt(dst, 1+g.r.intn(300))
	dst = append(dst, ' ')
	dst = g.word(dst)
	dst = append(dst, ".go:"...)
	dst = appendInt(dst, 40+g.r.intn(1500))
	dst = append(dst, "] "...)
	return g.expand(dst, g.pick(tKlog))
}

func (g *gen) java(dst []byte, ts time.Time) []byte {
	name, lv := g.level()
	dst = ts.UTC().AppendFormat(dst, "2006-01-02 15:04:05,000")
	dst = append(dst, ' ')
	dst = append(dst, strings.ToUpper(name)...)
	if lv == 0 || lv == 2 {
		dst = append(dst, ' ')
	}
	dst = append(dst, " [http-nio-8080-exec-"...)
	dst = appendInt(dst, 1+g.zipf(200))
	dst = append(dst, "] "...)
	dst = append(dst, javaPackages[g.pop(19, len(javaPackages))%uint64(len(javaPackages))]...)
	dst = append(dst, '.')
	dst = append(dst, javaClasses[g.pop(16, len(javaClasses))%uint64(len(javaClasses))]...)
	dst = append(dst, " - "...)
	dst = g.plain(dst, lv)
	// an error is often followed by the stack of its exception, in the same entry
	if lv == 3 && g.r.intn(100) < 35 {
		dst = g.javaStack(dst)
	}
	return dst
}

// goStack is the stack of a Go panic or of zap's stacktrace field, escaped as the JSON string it sits in.
func (g *gen) goStack(dst []byte) []byte {
	for i, n := 0, 6+g.r.intn(12); i < n; i++ {
		dst = append(dst, `github.com/acme/`...)
		dst = g.word(dst)
		dst = append(dst, '.')
		dst = append(dst, javaClasses[g.pop(16, len(javaClasses))%uint64(len(javaClasses))]...)
		dst = append(dst, `.`...)
		dst = append(dst, javaMethods[g.pop(17, len(javaMethods))%uint64(len(javaMethods))]...)
		dst = append(dst, `\n\t/src/acme/`...)
		dst = g.word(dst)
		dst = append(dst, '/')
		dst = g.word(dst)
		dst = append(dst, ".go:"...)
		dst = appendInt(dst, 20+int(g.pop(18, 300)%900))
		dst = append(dst, `\n`...)
	}
	return dst
}

func (g *gen) javaStack(dst []byte) []byte {
	dst = append(dst, "\njava.lang.IllegalStateException: "...)
	dst = append(dst, errPhrases[g.r.intn(len(errPhrases))]...)
	frames := 8 + g.r.intn(30)
	for i := 0; i < frames; i++ {
		dst = append(dst, "\n\tat "...)
		dst = append(dst, javaPackages[g.pop(19, len(javaPackages))%uint64(len(javaPackages))]...)
		dst = append(dst, '.')
		cls := javaClasses[g.pop(16, len(javaClasses))%uint64(len(javaClasses))]
		dst = append(dst, cls...)
		dst = append(dst, '.')
		dst = append(dst, javaMethods[g.pop(17, len(javaMethods))%uint64(len(javaMethods))]...)
		dst = append(dst, '(')
		dst = append(dst, cls...)
		dst = append(dst, ".java:"...)
		dst = appendInt(dst, 20+int(g.pop(18, 300)%900))
		dst = append(dst, ')')
	}
	if g.r.intn(2) == 0 {
		dst = append(dst, "\nCaused by: java.net.SocketTimeoutException: "...)
		dst = append(dst, errPhrases[g.r.intn(len(errPhrases))]...)
		dst = append(dst, "\n\t... "...)
		dst = appendInt(dst, 5+g.r.intn(40))
		dst = append(dst, " more"...)
	}
	return dst
}

func (g *gen) python(dst []byte, ts time.Time) []byte {
	name, lv := g.level()
	dst = ts.UTC().AppendFormat(dst, "2006-01-02 15:04:05,000")
	dst = append(dst, " - "...)
	dst = append(dst, loggers[g.pop(20, len(loggers))%uint64(len(loggers))]...)
	dst = append(dst, " - "...)
	dst = append(dst, strings.ToUpper(name)...)
	dst = append(dst, " - "...)
	dst = g.plain(dst, lv)
	if lv == 3 && g.r.intn(100) < 30 {
		dst = append(dst, "\nTraceback (most recent call last):"...)
		for i, n := 0, 3+g.r.intn(8); i < n; i++ {
			dst = append(dst, "\n  File \"/app/"...)
			dst = g.word(dst)
			dst = append(dst, '/')
			dst = g.word(dst)
			dst = append(dst, ".py\", line "...)
			dst = appendInt(dst, 10+g.r.intn(600))
			dst = append(dst, ", in "...)
			dst = g.word(dst)
			dst = append(dst, "\n    return self."...)
			dst = g.word(dst)
			dst = append(dst, "(request, *args, **kwargs)"...)
		}
		dst = append(dst, "\nRuntimeError: "...)
		dst = append(dst, errPhrases[g.r.intn(len(errPhrases))]...)
	}
	return dst
}

func (g *gen) postgres(dst []byte, ts time.Time) []byte {
	dst = ts.UTC().AppendFormat(dst, "2006-01-02 15:04:05.000 UTC")
	dst = append(dst, " ["...)
	dst = appendInt(dst, 100+g.r.intn(30000))
	dst = append(dst, "] "...)
	return g.expand(dst, g.pick(tPG))
}

// payload is the line of a service that logs a whole request and its response: a few KB of JSON. The shape of the object (its keys, nesting
// and the type of each value) is the stream's own and the same on every line, as a service's is; the values change, a few of them
// (ids, words) from the stream's own set.
func (g *gen) payload(dst []byte, ts time.Time) []byte {
	sr := newRNG(g.ctx)
	dst = append(dst, `{"ts":"`...)
	dst = ts.UTC().AppendFormat(dst, "2006-01-02T15:04:05.000Z")
	dst = append(dst, `","level":"info","msg":"request","request_id":"`...)
	dst = g.trace(dst, 32)
	dst = append(dst, `","request":`...)
	dst = g.schemaObject(dst, sr, 2, 6+sr.intn(8))
	dst = append(dst, `,"response":`...)
	dst = g.schemaObject(dst, sr, 2, 8+sr.intn(10))
	return append(dst, '}')
}

func (g *gen) schemaObject(dst []byte, sr *rng, depth, fields int) []byte {
	dst = append(dst, '{')
	start := sr.intn(len(jsonKeys))
	for i := 0; i < fields; i++ {
		if i > 0 {
			dst = append(dst, ',')
		}
		dst = append(dst, '"')
		dst = append(dst, jsonKeys[(start+i*3)%len(jsonKeys)]...)
		dst = append(dst, '"', ':')
		switch n := sr.intn(12); {
		case n < 2 && depth > 0:
			dst = g.schemaObject(dst, sr, depth-1, 3+sr.intn(8))
		case n < 3:
			dst = append(dst, '[')
			for j, m := 0, 1+sr.intn(6); j < m; j++ {
				if j > 0 {
					dst = append(dst, ',')
				}
				dst = append(dst, '"')
				dst = g.word(dst)
				dst = append(dst, '"')
			}
			dst = append(dst, ']')
		case n < 6:
			dst = appendInt(dst, int(g.pop(31+uint64(i), 300)%100000))
		case n < 7:
			dst = strconv.AppendFloat(dst, float64(g.r.intn(100000))/100, 'f', 2, 64)
		case n < 9:
			dst = append(dst, '"')
			dst = hexOf(dst, g.pop(4, 150), 32)
			dst = append(dst, '"')
		case n < 10:
			if g.r.intn(4) == 0 {
				dst = append(dst, "true"...)
			} else {
				dst = append(dst, "false"...)
			}
		case n < 11 && i == 0:
			dst = append(dst, '"')
			dst = g.r.appendB64(dst, 24)
			dst = append(dst, '"')
		default:
			dst = append(dst, '"')
			dst = g.word(dst)
			dst = append(dst, ' ')
			dst = g.word(dst)
			dst = append(dst, '"')
		}
	}
	return append(dst, '}')
}
