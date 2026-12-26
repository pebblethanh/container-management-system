package gateway

import (
	"context"
	"net/http"
	"time"

	"google.golang.org/protobuf/types/known/timestamppb"

	orchestratorv1 "github.com/frozenlake208/container-management-system/api/gen/cms/orchestrator/v1"
	userv1 "github.com/frozenlake208/container-management-system/api/gen/cms/user/v1"
	"github.com/frozenlake208/container-management-system/pkg/apperr"
	"github.com/frozenlake208/container-management-system/pkg/identity"
)

type stepJSON struct {
	Step       int32      `json:"step"`
	Name       string     `json:"name"`
	Direction  string     `json:"direction"`
	Status     string     `json:"status"`
	Attempt    int32      `json:"attempt"`
	Error      string     `json:"error"`
	StartedAt  time.Time  `json:"started_at"`
	FinishedAt *time.Time `json:"finished_at"`
}

func (s *server) getSaga(w http.ResponseWriter, r *http.Request) {
	s.withID(w, r, 0, func(ctx context.Context, id string) (any, error) {
		res, err := s.sagas.GetSaga(ctx, &orchestratorv1.GetSagaRequest{Id: id})
		if err != nil {
			return nil, err
		}
		g := res.Saga
		out := struct {
			ID          string     `json:"id"`
			Type        string     `json:"type"`
			Status      string     `json:"status"`
			CurrentStep int32      `json:"current_step"`
			ContainerID string     `json:"container_id"`
			UserID      string     `json:"user_id"`
			Error       string     `json:"error"`
			Steps       []stepJSON `json:"steps"`
			CreatedAt   time.Time  `json:"created_at"`
			UpdatedAt   time.Time  `json:"updated_at"`
		}{g.Id, g.Type, g.Status, g.CurrentStep, g.ContainerId, g.UserId, g.Error, []stepJSON{}, g.CreatedAt.AsTime(), g.UpdatedAt.AsTime()}
		for _, st := range g.Steps {
			out.Steps = append(out.Steps, stepJSON{st.Step, st.Name, st.Direction, st.Status, st.Attempt, st.Error, st.StartedAt.AsTime(), timePtr(st.FinishedAt)})
		}
		return out, nil
	})
}

func timePtr(t *timestamppb.Timestamp) *time.Time {
	if t == nil {
		return nil
	}
	v := t.AsTime()
	return &v
}

type quotaJSON struct {
	MaxContainers int32 `json:"max_containers"`
	MaxCPUMillis  int32 `json:"max_cpu_millis"`
	MaxMemoryMiB  int32 `json:"max_memory_mib"`
}

type usageJSON struct {
	Containers int32 `json:"containers"`
	CPUMillis  int32 `json:"cpu_millis"`
	MemoryMiB  int32 `json:"memory_mib"`
}

type quotaReport struct {
	Quota quotaJSON `json:"quota"`
	Usage usageJSON `json:"usage"`
}

func toQuota(q *userv1.Quota) quotaJSON {
	return quotaJSON{q.GetMaxContainers(), q.GetMaxCpuMillis(), q.GetMaxMemoryMib()}
}

func toUsage(u *userv1.Usage) usageJSON {
	return usageJSON{u.GetContainers(), u.GetCpuMillis(), u.GetMemoryMib()}
}

func (s *server) quotaOf(ctx context.Context, user string) (any, error) {
	res, err := s.users.GetQuota(ctx, &userv1.GetQuotaRequest{UserId: user})
	return quotaReport{toQuota(res.GetQuota()), toUsage(res.GetUsage())}, err
}

func (s *server) getMyQuota(w http.ResponseWriter, r *http.Request) {
	ctx, cancel := context.WithTimeout(r.Context(), rpcTimeout)
	defer cancel()
	out, err := s.quotaOf(ctx, identity.From(ctx).UserID.String())
	if err != nil {
		s.fail(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, out)
}

func (s *server) getUserQuota(w http.ResponseWriter, r *http.Request) { s.withID(w, r, 0, s.quotaOf) }

// quotaInput uses pointers so that a forgotten field is an error, not a zero.
type quotaInput struct {
	MaxContainers *int32 `json:"max_containers"`
	MaxCPUMillis  *int32 `json:"max_cpu_millis"`
	MaxMemoryMiB  *int32 `json:"max_memory_mib"`
}

func (q quotaInput) toProto() (*userv1.Quota, error) {
	if q.MaxContainers == nil || q.MaxCPUMillis == nil || q.MaxMemoryMiB == nil {
		return nil, apperr.Invalid("quota", "needs max_containers, max_cpu_millis and max_memory_mib")
	}
	return &userv1.Quota{MaxContainers: *q.MaxContainers, MaxCpuMillis: *q.MaxCPUMillis, MaxMemoryMib: *q.MaxMemoryMiB}, nil
}

func (s *server) setUserQuota(w http.ResponseWriter, r *http.Request) {
	var in quotaInput
	if !s.readJSON(w, r, &in) {
		return
	}
	quota, err := in.toProto()
	if err != nil {
		s.fail(w, r, err)
		return
	}
	s.withID(w, r, 0, func(ctx context.Context, id string) (any, error) {
		res, err := s.users.SetQuota(ctx, &userv1.SetQuotaRequest{UserId: id, Quota: quota})
		return quotaReport{toQuota(res.GetQuota()), toUsage(res.GetUsage())}, err
	})
}

// keyJSON holds the plaintext key, which is shown only once.
type keyJSON struct {
	ID     string `json:"id"`
	Prefix string `json:"prefix"`
	Key    string `json:"api_key"`
}

func (s *server) createUser(w http.ResponseWriter, r *http.Request) {
	var in struct {
		Email string      `json:"email"`
		Role  string      `json:"role"`
		Quota *quotaInput `json:"quota"`
	}
	if !s.readJSON(w, r, &in) {
		return
	}
	req := &userv1.CreateUserRequest{Email: in.Email, Role: in.Role}
	if in.Quota != nil {
		var err error
		if req.Quota, err = in.Quota.toProto(); err != nil {
			s.fail(w, r, err)
			return
		}
	}
	ctx, cancel := context.WithTimeout(r.Context(), rpcTimeout)
	defer cancel()
	res, err := s.users.CreateUser(ctx, req)
	if err != nil {
		s.fail(w, r, err)
		return
	}
	writeJSON(w, http.StatusCreated, struct {
		ID        string    `json:"id"`
		Email     string    `json:"email"`
		Role      string    `json:"role"`
		CreatedAt time.Time `json:"created_at"`
		Quota     quotaJSON `json:"quota"`
		Key       keyJSON   `json:"key"`
	}{res.User.Id, res.User.Email, res.User.Role, res.User.CreatedAt.AsTime(), toQuota(res.Quota), keyJSON{res.Key.Id, res.Key.Prefix, res.Key.Secret}})
}

func (s *server) createKey(w http.ResponseWriter, r *http.Request) {
	id, err := pathID(r, "id")
	if err != nil {
		s.fail(w, r, err)
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), rpcTimeout)
	defer cancel()
	res, err := s.users.CreateAPIKey(ctx, &userv1.CreateAPIKeyRequest{UserId: id})
	if err != nil {
		s.fail(w, r, err)
		return
	}
	writeJSON(w, http.StatusCreated, keyJSON{res.Key.Id, res.Key.Prefix, res.Key.Secret})
}

func (s *server) revokeKey(w http.ResponseWriter, r *http.Request) {
	id, err := pathID(r, "id")
	if err != nil {
		s.fail(w, r, err)
		return
	}
	key, err := pathID(r, "key_id")
	if err != nil {
		s.fail(w, r, err)
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), rpcTimeout)
	defer cancel()
	if _, err := s.users.RevokeAPIKey(ctx, &userv1.RevokeAPIKeyRequest{UserId: id, KeyId: key}); err != nil {
		s.fail(w, r, err)
		return
	}
	w.WriteHeader(http.StatusNoContent)
}
