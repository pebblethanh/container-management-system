// Package domain holds users, API keys and the quota rules. It does no I/O.
package domain

import (
	"crypto/rand"
	"crypto/sha256"
	"math"
	"net/mail"
	"regexp"
	"strings"
	"time"

	"github.com/google/uuid"

	"github.com/frozenlake208/container-management-system/pkg/apperr"
	"github.com/frozenlake208/container-management-system/pkg/identity"
)

// Errors returned by this package and its callers.
var (
	ErrQuotaExceeded = apperr.New(apperr.KindUnprocessable, "QUOTA_EXCEEDED", "the quota does not allow this")
	ErrReleased      = apperr.New(apperr.KindUnprocessable, "RESERVATION_RELEASED", "this reservation was already released")
	ErrUserNotFound  = apperr.New(apperr.KindNotFound, "USER_NOT_FOUND", "no such user")
	ErrKeyNotFound   = apperr.New(apperr.KindNotFound, "API_KEY_NOT_FOUND", "no such API key")
	ErrEmailTaken    = apperr.New(apperr.KindConflict, "EMAIL_TAKEN", "a user with this email already exists")
	ErrBadKey        = apperr.New(apperr.KindUnauthenticated, "INVALID_API_KEY", "the API key is missing, unknown or revoked")
	ErrForbidden     = apperr.New(apperr.KindForbidden, "FORBIDDEN", "this needs the operator role")
)

// User is a person or program that owns containers.
type User struct {
	ID        uuid.UUID
	Email     string
	Role      identity.Role
	CreatedAt time.Time
}

// NewUser validates and builds a user.
func NewUser(id uuid.UUID, email string, role identity.Role) (User, error) {
	email = strings.ToLower(strings.TrimSpace(email))
	if a, err := mail.ParseAddress(email); err != nil || a.Address != email {
		return User{}, apperr.Invalid("email", "must be an email address")
	}
	if role == "" {
		role = identity.Developer
	}
	if role != identity.Developer && role != identity.Operator {
		return User{}, apperr.Invalid("role", "must be developer or operator")
	}
	return User{ID: id, Email: email, Role: role}, nil
}

// Quota limits what a user's containers may use in total.
type Quota struct {
	MaxContainers int
	MaxCPUMillis  int
	MaxMemoryMiB  int
}

// Validate rejects negative or absurd limits. Zero is allowed: it stops a user
// from creating anything.
func (q Quota) Validate() error {
	for _, f := range []struct {
		name  string
		value int
	}{{"max_containers", q.MaxContainers}, {"max_cpu_millis", q.MaxCPUMillis}, {"max_memory_mib", q.MaxMemoryMiB}} {
		if f.value < 0 || f.value > math.MaxInt32 {
			return apperr.Invalid(f.name, "must be between 0 and %d", math.MaxInt32)
		}
	}
	return nil
}

// Usage is the sum of a user's held reservations.
type Usage struct {
	Containers int
	CPUMillis  int
	MemoryMiB  int
}

// Allows returns ErrQuotaExceeded, naming the limit, when one more container
// of the given size does not fit.
func (q Quota) Allows(u Usage, cpuMillis, memoryMiB int) error {
	switch {
	case u.Containers+1 > q.MaxContainers:
		return ErrQuotaExceeded.WithDetail("container limit reached: %d of %d in use", u.Containers, q.MaxContainers)
	case u.CPUMillis+cpuMillis > q.MaxCPUMillis:
		return ErrQuotaExceeded.WithDetail("not enough CPU: %d millicores requested, %d of %d in use", cpuMillis, u.CPUMillis, q.MaxCPUMillis)
	case u.MemoryMiB+memoryMiB > q.MaxMemoryMiB:
		return ErrQuotaExceeded.WithDetail("not enough memory: %d MiB requested, %d of %d in use", memoryMiB, u.MemoryMiB, q.MaxMemoryMiB)
	}
	return nil
}

// APIKey is a credential. Only its hash is stored.
type APIKey struct {
	ID     uuid.UUID
	UserID uuid.UUID
	Prefix string
	Hash   []byte
}

const (
	keyAlphabet  = "0123456789ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz"
	prefixLength = 8
	secretLength = 32
)

var keyRE = regexp.MustCompile(`^cms_([0-9A-Za-z]{8})_[0-9A-Za-z]{32}$`)

// GenerateKey returns a new random key: cms_<prefix>_<secret>. The prefix
// identifies the key to people; the secret carries about 190 bits of entropy.
func GenerateKey() string {
	return "cms_" + randomString(prefixLength) + "_" + randomString(secretLength)
}

func randomString(n int) string {
	out := make([]byte, 0, n)
	buf := make([]byte, 2*n)
	for len(out) < n {
		_, _ = rand.Read(buf) // never fails: crypto/rand aborts the program instead
		for _, b := range buf {
			// Drop the values that would make some characters likelier than others.
			if int(b) < 256-256%len(keyAlphabet) && len(out) < n {
				out = append(out, keyAlphabet[int(b)%len(keyAlphabet)])
			}
		}
	}
	return string(out)
}

// NewAPIKey builds the stored form of a plaintext key.
func NewAPIKey(id, user uuid.UUID, plaintext string) (APIKey, error) {
	m := keyRE.FindStringSubmatch(plaintext)
	if m == nil {
		return APIKey{}, apperr.Invalid("api_key", "must look like cms_<8 characters>_<32 characters>")
	}
	return APIKey{ID: id, UserID: user, Prefix: m[1], Hash: HashKey(plaintext)}, nil
}

// HashKey is how keys are stored and looked up. A fast hash is enough because
// keys are random, not chosen by people.
func HashKey(plaintext string) []byte {
	h := sha256.Sum256([]byte(plaintext))
	return h[:]
}
