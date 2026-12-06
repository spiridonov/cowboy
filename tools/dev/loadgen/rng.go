package loadgen

import (
	"math"
	"strconv"
)

// rng is a small, fast, deterministic generator (xorshift64*). One belongs to one goroutine: a handle has its own.
type rng struct{ s uint64 }

func newRNG(seed uint64) *rng {
	r := &rng{s: seed*0x9e3779b97f4a7c15 + 0x2545f4914f6cdd1d}
	if r.s == 0 {
		r.s = 0x9e3779b97f4a7c15
	}
	for i := 0; i < 4; i++ {
		r.u64()
	}
	return r
}

func (r *rng) u64() uint64 {
	r.s ^= r.s >> 12
	r.s ^= r.s << 25
	r.s ^= r.s >> 27
	return r.s * 2685821657736338717
}

// intn is a number in [0, n); the bias of the modulo is far below anything a load test sees.
func (r *rng) intn(n int) int { return int(r.u64() % uint64(n)) }

// float is a number in [0, 1).
func (r *rng) float() float64 { return float64(r.u64()>>11) / (1 << 53) }

// norm is a standard normal number (Box-Muller).
func (r *rng) norm() float64 {
	u := r.float()
	if u < 1e-12 {
		u = 1e-12
	}
	return math.Sqrt(-2*math.Log(u)) * math.Cos(2*math.Pi*r.float())
}

// lognormal has median 1 and the shape sigma.
func (r *rng) lognormal(sigma float64) float64 { return math.Exp(sigma * r.norm()) }

// mix is a hash of two numbers (splitmix64), for the things that are a function of a stream and nothing else.
func mix(a, b uint64) uint64 {
	x := a*0x9e3779b97f4a7c15 + b + 0x7f4a7c15
	x ^= x >> 30
	x *= 0xbf58476d1ce4e5b9
	x ^= x >> 27
	x *= 0x94d049bb133111eb
	x ^= x >> 31
	return x
}

// unit is a number in [0, 1) that is a function of a and b.
func unit(a, b uint64) float64 { return float64(mix(a, b)>>11) / (1 << 53) }

const hexDigits = "0123456789abcdef"

func appendInt(dst []byte, v int) []byte { return strconv.AppendInt(dst, int64(v), 10) }

// appendPad appends v with at least width digits.
func appendPad(dst []byte, v, width int) []byte {
	s := strconv.Itoa(v)
	for i := len(s); i < width; i++ {
		dst = append(dst, '0')
	}
	return append(dst, s...)
}

func (r *rng) appendHex(dst []byte, n int) []byte {
	for n > 0 {
		x := r.u64()
		for i := 0; i < 16 && n > 0; i++ {
			dst = append(dst, hexDigits[x&15])
			x >>= 4
			n--
		}
	}
	return dst
}

const b64Digits = "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/"

func (r *rng) appendB64(dst []byte, n int) []byte {
	for n > 0 {
		x := r.u64()
		for i := 0; i < 10 && n > 0; i++ {
			dst = append(dst, b64Digits[x&63])
			x >>= 6
			n--
		}
	}
	return dst
}

func (r *rng) appendUUID(dst []byte) []byte {
	dst = r.appendHex(dst, 8)
	dst = append(dst, '-')
	dst = r.appendHex(dst, 4)
	dst = append(dst, "-4"...)
	dst = r.appendHex(dst, 3)
	dst = append(dst, '-', "89ab"[r.intn(4)])
	dst = r.appendHex(dst, 3)
	dst = append(dst, '-')
	return r.appendHex(dst, 12)
}
