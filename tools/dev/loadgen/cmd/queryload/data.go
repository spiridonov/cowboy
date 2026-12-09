package main

import (
	"flag"
	"fmt"
	"regexp"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

// gen is a data set that is a function of four numbers, so that the right answer to a query is computed, not remembered. Stream k has the
// labels app (k mod 8), env (k mod 3), region (k/8 mod 2) and instance ("i<k>"); its line j has the time base + j*step + k*1000 ns (no two
// lines have the same time, as long as step is more than a thousand times the streams), a level, a message and some padding, and a line in ten
// has the structured metadata trace_id.
type gen struct {
	streams int
	lines   int // lines of each stream
	base    int64
	step    int64
	padding int // bytes of padding in a line
}

var (
	envs    = []string{"prod", "dev", "staging"}
	regions = []string{"us", "eu"}
	words   = []string{"request completed", "connection timeout", "cache miss", "user login", "disk usage high", "retrying upstream", "gc pause", "slow query"}
)

func (g gen) labels(k int) map[string]string {
	return map[string]string{"app": fmt.Sprintf("app%d", k%8), "env": envs[k%3], "region": regions[(k/8)%2], "instance": fmt.Sprintf("i%d", k)}
}

func (g gen) ts(k, j int) int64 { return g.base + int64(j)*g.step + int64(k)*1000 }

func (g gen) level(k, j int) string {
	switch n := (k*13 + j) % 10; {
	case n == 0:
		return "error"
	case n%5 == 1:
		return "warn"
	}
	return "info"
}

func (g gen) line(k, j int) string {
	var pad strings.Builder
	x := uint64(k)*2654435761 + uint64(j)*40503 + 1
	for pad.Len() < g.padding {
		x = x*6364136223846793005 + 1442695040888963407
		fmt.Fprintf(&pad, "%08x", uint32(x>>32))
	}
	return fmt.Sprintf("ts=%d level=%s stream=%d n=%d msg=%q bytes=%d pad=%s", g.ts(k, j), g.level(k, j), k, j, words[(j*7+k)%len(words)], (j*37+k)%5000, pad.String()[:g.padding])
}

// meta is the structured metadata of a line, if it has any.
func (g gen) meta(_, j int) map[string]string {
	if j%10 != 0 {
		return nil
	}
	return map[string]string{"trace_id": fmt.Sprintf("t%d", j%100)}
}

// matcher is one matcher of a stream selector, and also the `| name op "value"` filter of a line's structured metadata.
type matcher struct {
	name, op, value string
	re              *regexp.Regexp
}

func m(name, op, value string) matcher {
	x := matcher{name: name, op: op, value: value}
	if op == "=~" || op == "!~" {
		x.re = regexp.MustCompile("^(?:" + value + ")$")
	}
	return x
}

func (x matcher) matches(v string) bool {
	switch x.op {
	case "=":
		return v == x.value
	case "!=":
		return v != x.value
	case "=~":
		return x.re.MatchString(v)
	}
	return !x.re.MatchString(v)
}

func (x matcher) String() string { return fmt.Sprintf("%s%s%q", x.name, x.op, x.value) }

// lineFilter is |=, !=, |~ or !~ on the text of a line.
type lineFilter struct {
	op, value string
	re        *regexp.Regexp
}

func lf(op, value string) lineFilter {
	f := lineFilter{op: op, value: value}
	if op == "|~" || op == "!~" {
		f.re = regexp.MustCompile(value)
	}
	return f
}

func (f lineFilter) keep(line string) bool {
	switch f.op {
	case "|=":
		return strings.Contains(line, f.value)
	case "!=":
		return !strings.Contains(line, f.value)
	case "|~":
		return f.re.MatchString(line)
	}
	return !f.re.MatchString(line)
}

// qcase is a log query over a range of a data set.
type qcase struct {
	name     string
	sel      []matcher
	lines    []lineFilter
	meta     []matcher
	from, to int64 // [from, to)
	limit    int
	backward bool
}

// logql is the text of the query.
func (c qcase) logql() string {
	var b strings.Builder
	b.WriteString("{")
	for i, x := range c.sel {
		if i > 0 {
			b.WriteString(", ")
		}
		b.WriteString(x.String())
	}
	b.WriteString("}")
	for _, f := range c.lines {
		fmt.Fprintf(&b, " %s %q", f.op, f.value)
	}
	for _, x := range c.meta {
		fmt.Fprintf(&b, " | %s", x)
	}
	return b.String()
}

// row is one line of an answer.
type row struct {
	ts   int64
	k    int
	line string
}

// expect is the answer the query must get: the lines of the matching streams in the range that pass the filters, newest or oldest first, up to the limit.
func (g gen) expect(c qcase) []row {
	var rows []row
	for k := 0; k < g.streams; k++ {
		ls := g.labels(k)
		ok := true
		for _, x := range c.sel {
			if !x.matches(ls[x.name]) {
				ok = false
				break
			}
		}
		if !ok {
			continue
		}
		// the first j with ts(k, j) >= from, and the last with ts(k, j) < to
		off := c.from - g.base - int64(k)*1000
		j0 := 0
		if off > 0 {
			j0 = int((off + g.step - 1) / g.step)
		}
		for j := j0; j < g.lines && g.ts(k, j) < c.to; j++ {
			line := g.line(k, j)
			keep := true
			for _, f := range c.lines {
				if !f.keep(line) {
					keep = false
					break
				}
			}
			md := g.meta(k, j)
			for _, x := range c.meta {
				if !x.matches(md[x.name]) { // a label the line does not have is the empty string
					keep = false
					break
				}
			}
			if keep {
				rows = append(rows, row{g.ts(k, j), k, line})
			}
		}
	}
	sort.Slice(rows, func(a, b int) bool {
		if c.backward {
			return rows[a].ts > rows[b].ts
		}
		return rows[a].ts < rows[b].ts
	})
	if len(rows) > c.limit {
		rows = rows[:c.limit]
	}
	return rows
}

// genFlags are the flags of a data set; resolve turns them into a gen once the flags are parsed.
type genFlags struct {
	g     gen
	start *string
	step  *time.Duration
}

func addGen(fs *flag.FlagSet) *genFlags {
	f := &genFlags{}
	f.start = fs.String("start", "now-1h", "the time of the first line of every stream")
	fs.IntVar(&f.g.streams, "streams", 240, "streams")
	fs.IntVar(&f.g.lines, "lines", 2000, "lines of each stream")
	f.step = fs.Duration("step", time.Second, "time between the lines of a stream")
	fs.IntVar(&f.g.padding, "padding", 64, "bytes of padding in a line (the line is about 80 bytes more)")
	return f
}

func (f *genFlags) resolve() (gen, error) {
	g := f.g
	t, err := parseTime(*f.start)
	if err != nil {
		return g, err
	}
	g.base, g.step = t, int64(*f.step)
	if g.step < int64(g.streams)*1000+1 {
		return g, fmt.Errorf("the step must be more than %d ns, a microsecond for each stream, so that no two lines have the same time", g.streams*1000)
	}
	return g, nil
}

// cmdSeed pushes lines [from, from+lines) of every stream, in waves: the lines of one wave are pushed at once, and the next wave a wave-gap later
// (a run of a stream is closed a flush age after its first line, so a gap of the flush age makes each wave its own chunk).
func cmdSeed(args []string) int {
	fs := flag.NewFlagSet("seed", flag.ExitOnError)
	t := addTarget(fs, "q")
	gf := addGen(fs)
	waves := fs.Int("waves", 1, "the lines are pushed in this many waves")
	first := fs.Int("first-wave", 0, "the first wave to push (the waves before it are not: they are already there)")
	gap := fs.Duration("wave-gap", 20*time.Second, "time between the starts of two waves")
	workers := fs.Int("c", 16, "push requests in flight")
	perReq := fs.Int("lines-per-request", 500, "lines of one stream in one request")
	streamsPerReq := fs.Int("streams-per-request", 4, "streams in one request")
	_ = fs.Parse(args)
	g, err := gf.resolve()
	if err != nil {
		fmt.Println(err)
		return 2
	}
	per := g.lines / *waves
	fmt.Printf("seed: %d streams x %d lines, from %s, step %v, in %d waves of %d lines (%.0f MB)\n", g.streams, g.lines,
		time.Unix(0, g.base).UTC().Format(time.RFC3339), time.Duration(g.step), *waves, per, float64(g.streams*g.lines*(g.padding+80))/1e6)
	var failed atomic.Int64
	for w := *first; w < *waves; w++ {
		began := time.Now()
		type job struct{ k0, k1, j0, j1 int }
		var jobs []job
		for k0 := 0; k0 < g.streams; k0 += *streamsPerReq {
			for j0 := w * per; j0 < (w+1)*per; j0 += *perReq {
				jobs = append(jobs, job{k0, min(k0+*streamsPerReq, g.streams), j0, min(j0+*perReq, (w+1)*per)})
			}
		}
		ch := make(chan job)
		var wg sync.WaitGroup
		for i := 0; i < *workers; i++ {
			wg.Add(1)
			go func() {
				defer wg.Done()
				for jb := range ch {
					var ss []pushStream
					for k := jb.k0; k < jb.k1; k++ {
						s := pushStream{Stream: g.labels(k)}
						for j := jb.j0; j < jb.j1; j++ {
							v := []any{fmt.Sprint(g.ts(k, j)), g.line(k, j)}
							if md := g.meta(k, j); md != nil {
								v = append(v, md)
							}
							s.Values = append(s.Values, v)
						}
						ss = append(ss, s)
					}
					for try := 0; ; try++ {
						code, msg, err := t.push(ss)
						if err == nil && code == 204 {
							break
						}
						if try == 5 {
							failed.Add(1)
							fmt.Printf("push failed: %d %s %v\n", code, msg, err)
							break
						}
						time.Sleep(time.Duration(try+1) * 500 * time.Millisecond)
					}
				}
			}()
		}
		for _, jb := range jobs {
			ch <- jb
		}
		close(ch)
		wg.Wait()
		fmt.Printf("wave %d/%d pushed in %v\n", w+1, *waves, time.Since(began).Round(time.Millisecond))
		if w+1 < *waves {
			if rest := *gap - time.Since(began); rest > 0 {
				time.Sleep(rest)
			}
		}
	}
	if failed.Load() > 0 {
		fmt.Printf("%d pushes failed\n", failed.Load())
		return 1
	}
	return 0
}
