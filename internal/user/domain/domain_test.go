package domain

import (
	"math"
	"testing"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/frozenlake208/container-management-system/pkg/apperr"
	"github.com/frozenlake208/container-management-system/pkg/identity"
)

func TestQuotaAllows_FR_US_02_FR_US_04(t *testing.T) {
	q := Quota{MaxContainers: 3, MaxCPUMillis: 1000, MaxMemoryMiB: 512}
	tests := []struct {
		name     string
		used     Usage
		cpu, mem int
		detail   string // "" means it fits
	}{
		{"empty", Usage{}, 500, 256, ""},
		{"exactly the limit", Usage{2, 500, 256}, 500, 256, ""},
		{"one container too many", Usage{3, 0, 0}, 1, 1, "container limit"},
		{"one millicore too many", Usage{1, 500, 0}, 501, 1, "CPU"},
		{"one MiB too many", Usage{1, 0, 256}, 1, 257, "memory"},
		{"already over a lowered quota", Usage{9, 9000, 9000}, 1, 1, "container limit"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			err := q.Allows(tt.used, tt.cpu, tt.mem)
			if tt.detail == "" {
				require.NoError(t, err)
				return
			}
			require.ErrorIs(t, err, ErrQuotaExceeded)
			require.ErrorContains(t, err, tt.detail)
			require.Equal(t, "QUOTA_EXCEEDED", apperr.From(err).Reason)
		})
	}
	require.NoError(t, Quota{}.Validate())
	require.Error(t, Quota{MaxContainers: -1}.Validate())
	require.Error(t, Quota{MaxMemoryMiB: math.MaxInt32 + 1}.Validate())
}

func TestAPIKeys_FR_US_01(t *testing.T) {
	seen := map[string]bool{}
	for range 200 {
		k := GenerateKey()
		require.False(t, seen[k])
		seen[k] = true
		stored, err := NewAPIKey(uuid.New(), uuid.New(), k)
		require.NoError(t, err)
		require.Equal(t, HashKey(k), stored.Hash)
		require.Len(t, stored.Hash, 32)
		require.Equal(t, k[4:12], stored.Prefix)
	}
	for _, bad := range []string{"", "secret", "cms_short_x", "xms_" + GenerateKey()[4:], GenerateKey() + "x"} {
		_, err := NewAPIKey(uuid.New(), uuid.New(), bad)
		require.Error(t, err, bad)
	}
}

func TestNewUser(t *testing.T) {
	u, err := NewUser(uuid.New(), " Ada@Example.com ", "")
	require.NoError(t, err)
	require.Equal(t, "ada@example.com", u.Email)
	require.Equal(t, identity.Developer, u.Role)
	for _, tt := range [][2]string{{"", ""}, {"nope", ""}, {"Ada <ada@example.com>", ""}, {"a@b.c", "root"}, {"a@b.c", "system"}} {
		_, err := NewUser(uuid.New(), tt[0], identity.Role(tt[1]))
		require.Equal(t, apperr.KindInvalid, apperr.From(err).Kind, tt)
	}
}
