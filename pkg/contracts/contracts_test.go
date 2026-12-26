package contracts

import (
	"encoding/json"
	"flag"
	"os"
	"path/filepath"
	"reflect"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
)

var update = flag.Bool("update", false, "rewrite golden files")

func samples() []Payload {
	id := func(n byte) uuid.UUID { return uuid.UUID{0: 1, 6: 0x70, 8: 0x80, 15: n} }
	fail := Failure{Code: "SOME_CODE", Message: "why", Retryable: true}
	exit := 137
	return []Payload{
		ReserveQuota{UserID: id(1), ContainerID: id(2), CPUMillis: 500, MemoryMiB: 256},
		ReleaseQuota{UserID: id(1), ReservationSagaID: id(3)},
		QuotaReserved{}, QuotaRejected{fail}, QuotaReleased{},
		PullImage{ContainerID: id(2), OwnerID: id(1), Spec: ContainerSpec{
			Name: "web-1", Image: "nginx:1.27", CPUMillis: 500, MemoryMiB: 256,
			Ports: []Port{{Container: 80, Protocol: "tcp"}}, Env: map[string]string{"APP_ENV": "dev"},
			HealthPath: "/", RestartPolicy: "unless-stopped", SLATarget: 99.5,
		}},
		CreateContainer{ContainerID: id(2)}, StartContainer{ContainerID: id(2)},
		StopContainer{ContainerID: id(2), TimeoutSeconds: 10},
		RemoveContainer{ContainerID: id(2), Force: true, FinalState: "FAILED"},
		MarkDeleting{ContainerID: id(2)}, RestoreState{ContainerID: id(2)},
		ImagePulled{}, ImagePullFailed{fail}, ContainerCreated{DockerID: "abc"}, ContainerCreateFailed{fail},
		ContainerStarted{}, ContainerStartFailed{fail}, ContainerStopped{}, ContainerStopFailed{fail},
		ContainerRemoved{}, ContainerRemoveFailed{fail}, Marked{OwnerID: id(1), ReservationSagaID: id(3)},
		MarkDeletingFailed{fail}, StateRestored{}, RestoreStateFailed{fail},
		ContainerEvent{
			Kind: EventDied, ContainerID: id(2), OwnerID: id(1), Name: "web-1", State: "RUNNING",
			Host: "cms-x", HealthPath: "/", HealthPort: 80, SLATarget: 99.5, Health: "none", ExitCode: &exit,
			OccurredAt: time.Date(2026, 12, 9, 14, 0, 0, 0, time.UTC),
		},
	}
}

func TestGolden(t *testing.T) {
	for _, p := range samples() {
		t.Run(p.MessageType(), func(t *testing.T) {
			e, err := NewEnvelope(p, time.Date(2026, 12, 9, 14, 0, 0, 0, time.UTC))
			require.NoError(t, err)
			e.MessageID = uuid.UUID{15: 9}
			got, err := json.MarshalIndent(e, "", "  ")
			require.NoError(t, err)
			path := filepath.Join("testdata", p.MessageType()+".v1.json")
			if *update {
				require.NoError(t, os.WriteFile(path, append(got, '\n'), 0o600))
			}
			want, err := os.ReadFile(path)
			require.NoError(t, err)
			require.JSONEq(t, string(want), string(got))

			// A consumer reading the golden file gets the producer's value back.
			var back Envelope
			require.NoError(t, json.Unmarshal(want, &back))
			v := reflect.New(reflect.TypeOf(p))
			require.NoError(t, json.Unmarshal(back.Payload, v.Interface()))
			require.Equal(t, p, v.Elem().Interface())

			f, failed, err := FailureOf(back)
			require.NoError(t, err)
			want2, isFailed := p.(Failed)
			require.Equal(t, isFailed, failed, "FailureOf must know every failure type")
			if isFailed {
				require.Equal(t, want2.Reason(), f)
			}
		})
	}
}

func TestReplyAndDecode(t *testing.T) {
	cmd, err := NewEnvelope(MarkDeleting{}, time.Now())
	require.NoError(t, err)
	cmd.SagaID, cmd.Step, cmd.Direction = uuid.New(), 3, Compensate
	r, err := cmd.Reply(Marked{OwnerID: cmd.SagaID}, time.Now())
	require.NoError(t, err)
	require.Equal(t, cmd.MessageID, r.CausationID)
	require.NotEqual(t, cmd.MessageID, r.MessageID)
	require.Equal(t, []any{cmd.SagaID, 3, Compensate}, []any{r.SagaID, r.Step, r.Direction})

	got, err := Decode[Marked](r)
	require.NoError(t, err)
	require.Equal(t, cmd.SagaID, got.OwnerID)
	_, err = Decode[MarkDeleting](r)
	require.ErrorContains(t, err, "message is a Marked")
	r.Version = 2
	_, err = Decode[Marked](r)
	require.ErrorContains(t, err, "unsupported version")
}
