package domain

import (
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/frozenlake208/container-management-system/pkg/contracts"
)

func TestStateMachine_FR_CS_04_RejectsEveryIllegalTransition(t *testing.T) {
	legal := map[[2]State]bool{
		{Pending, Creating}: true, {Pending, Failed}: true,
		{Creating, Running}: true, {Creating, Failed}: true,
		{Running, Stopped}: true, {Running, Deleting}: true, {Running, Failed}: true,
		{Stopped, Running}: true, {Stopped, Deleting}: true, {Stopped, Failed}: true,
		{Deleting, Deleted}: true, {Deleting, Running}: true, {Deleting, Stopped}: true, {Deleting, Failed}: true,
		{Failed, Deleting}: true,
	}
	for _, from := range States {
		for _, to := range States {
			t.Run(string(from)+"→"+string(to), func(t *testing.T) {
				c := Container{State: from}
				err := c.To(to)
				if legal[[2]State{from, to}] {
					require.NoError(t, err)
					require.Equal(t, to, c.State)
				} else {
					require.ErrorIs(t, err, ErrInvalidTransition)
					require.Equal(t, from, c.State, "a rejected transition changes nothing")
				}
			})
		}
	}
}

func TestMarkAndRestore_FR_CS_04(t *testing.T) {
	saga, other := uuid.New(), uuid.New()
	for _, from := range []State{Running, Stopped, Failed} {
		c := Container{State: from}
		require.NoError(t, c.MarkDeleting(saga))
		require.Equal(t, Deleting, c.State)
		require.ErrorIs(t, c.MarkDeleting(other), ErrInvalidTransition, "one delete at a time")
		require.NoError(t, c.RestoreState(other))
		require.Equal(t, Deleting, c.State, "another saga cannot undo it")
		require.NoError(t, c.RestoreState(saga))
		require.Equal(t, from, c.State)
		require.NoError(t, c.RestoreState(saga), "restoring twice is harmless")
		require.Equal(t, from, c.State)
	}
	for _, from := range []State{Pending, Creating, Deleted} {
		c := Container{State: from}
		require.ErrorIs(t, c.MarkDeleting(saga), ErrInvalidTransition)
	}
}

func validSpec() contracts.ContainerSpec {
	return contracts.ContainerSpec{
		Name: "web-1", Image: "nginx:1.27", CPUMillis: 500, MemoryMiB: 256,
		Ports: []contracts.Port{{Container: 80}}, Env: map[string]string{"APP_ENV": "dev"}, HealthPath: "/",
	}
}

func TestEvent(t *testing.T) {
	spec, err := validSpec().Normalize()
	require.NoError(t, err)
	c := New(uuid.New(), uuid.New(), uuid.New(), spec)
	e := c.Event(contracts.EventCreated, time.Now())
	require.Equal(t, 80, e.HealthPort)
	require.Equal(t, "cms-"+c.ID.String(), e.Host)
	require.Equal(t, "PENDING", e.State)
	c.Spec.HealthPath = ""
	require.Zero(t, c.HealthPort())
	require.ErrorIs(t, c.Operable(), ErrInvalidTransition)
	c.State = Stopped
	require.NoError(t, c.Operable())
	require.True(t, Running.Valid())
	require.False(t, State("PAUSED").Valid())
}
