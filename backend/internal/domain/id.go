package domain

import (
	"crypto/rand"
	"encoding/binary"
	"strings"
	"time"
)

// crockford is the Crockford base32 alphabet used by ULIDs.
const crockford = "0123456789ABCDEFGHJKMNPQRSTVWXYZ"

// NewID returns "<prefix>_<ulid>", e.g. job_01JFZ3K8Q2V7X9YB4N6M1C0D2E.
// The ULID part is 48 bits of millisecond time followed by 80 random bits,
// so IDs sort by creation time and are safe to generate concurrently.
func NewID(prefix string) string {
	return prefix + "_" + newULID(time.Now())
}

func newULID(t time.Time) string {
	var b [16]byte
	ms := uint64(t.UnixMilli())
	binary.BigEndian.PutUint16(b[0:2], uint16(ms>>32))
	binary.BigEndian.PutUint32(b[2:6], uint32(ms))
	if _, err := rand.Read(b[6:]); err != nil {
		panic("domain: crypto/rand failed: " + err.Error())
	}
	// Encode 128 bits as 26 base32 characters (first char carries 3 bits).
	var sb strings.Builder
	sb.Grow(26)
	var acc uint64
	var bits uint
	// Process as a big integer stream: prepend 2 zero bits so 130 = 26*5.
	bits = 2
	for _, by := range b {
		acc = acc<<8 | uint64(by)
		bits += 8
		for bits >= 5 {
			bits -= 5
			sb.WriteByte(crockford[(acc>>bits)&31])
		}
	}
	return sb.String()
}
