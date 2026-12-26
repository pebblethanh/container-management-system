//go:build e2e

package e2e

import (
	"bufio"
	"fmt"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

// UC-1 to UC-6: the whole life of a container.
func TestHappyPath_FR_OR_01_FR_CS_07(t *testing.T) {
	t.Parallel()
	u := newUser(t, 2)
	s := u.create(spec("web"))
	done := u.finish(s.ID, "COMPLETED", 60*time.Second)
	require.Equal(t, "ReserveQuota PullImage CreateContainer StartContainer", done.names("forward"))
	id := "/v1/containers/" + s.ContainerID
	c := u.get(s.ContainerID)
	require.Equal(t, "RUNNING", c.State)
	require.Equal(t, 1, u.used())

	page := fmt.Sprintf("http://localhost:%d/", c.Ports[0].Host)
	require.Eventually(t, func() bool {
		res, err := http.Get(page) //nolint:gosec,noctx // our own container
		if err != nil {
			return false
		}
		_ = res.Body.Close()
		return res.StatusCode == 200
	}, 10*time.Second, 100*time.Millisecond, "the container serves traffic on the reported port")

	require.Eventually(t, func() bool { // nginx logs a request after answering it
		return strings.Contains(string(u.do(200, "GET", id+"/logs?tail=50", nil).body), "GET / HTTP")
	}, 10*time.Second, 100*time.Millisecond)
	require.Eventually(t, func() bool { return u.get(s.ContainerID).Stats != nil }, 15*time.Second, 200*time.Millisecond)
	require.NotContains(t, string(u.do(200, "GET", id, nil).body), "s3cr3t")

	u.do(409, "POST", "/v1/containers", spec("web"))
	u.do(200, "POST", id+"/stop?timeout=1", nil)
	require.Equal(t, "STOPPED", u.get(s.ContainerID).State)
	u.do(200, "POST", id+"/start", nil)
	u.do(200, "POST", id+"/restart?timeout=1", nil)
	require.Equal(t, "RUNNING", u.get(s.ContainerID).State)

	var d saga
	u.do(202, "DELETE", id, nil).into(t, &d)
	require.Equal(t, "MarkDeleting RemoveContainer ReleaseQuota", u.finish(d.ID, "COMPLETED", 60*time.Second).names("forward"))
	require.Equal(t, "DELETED", u.get(s.ContainerID).State)
	require.Empty(t, u.list(), "deleted containers are not listed")
	require.Zero(t, u.dockerContainers())
	require.Zero(t, u.used())
	u.do(409, "DELETE", id, nil)
}

func TestFollowLogs_FR_CS_07(t *testing.T) {
	t.Parallel()
	u := newUser(t, 1)
	s := u.create(spec("logs"))
	u.finish(s.ID, "COMPLETED", 60*time.Second)
	req, err := http.NewRequestWithContext(t.Context(), "GET", u.base+"/v1/containers/"+s.ContainerID+"/logs?follow=true&tail=0", nil)
	require.NoError(t, err)
	req.Header.Set("X-API-Key", u.key)
	res, err := http.DefaultClient.Do(req)
	require.NoError(t, err)
	defer func() { _ = res.Body.Close() }()
	lines := make(chan string, 1000)
	go func() {
		defer close(lines)
		for sc := bufio.NewScanner(res.Body); sc.Scan(); {
			lines <- sc.Text()
		}
	}()
	time.Sleep(500 * time.Millisecond)
	docker(t, "kill", "-s", "HUP", "cms-"+s.ContainerID)
	timeout := time.After(15 * time.Second)
	for {
		select {
		case l := <-lines:
			if strings.Contains(l, "SIGHUP") {
				return
			}
		case <-timeout:
			t.Fatal("the new log line never arrived")
		}
	}
}

// The four failure scenarios. Each must leave no container behind and the
// quota as it was.
func TestFailuresAreCompensated_FR_OR_01(t *testing.T) {
	t.Parallel()
	nothingLeft := func(t *testing.T, u user, before int) {
		t.Helper()
		require.Equal(t, before, u.used(), "quota is back to its starting value")
		require.Equal(t, before, u.dockerContainers(), "no orphans")
	}
	t.Run("quota rejected", func(t *testing.T) {
		t.Parallel()
		u := newUser(t, 0)
		s := u.create(spec("a"))
		got := u.finish(s.ID, "COMPENSATED", 30*time.Second)
		require.Contains(t, got.Error, "QUOTA_EXCEEDED")
		require.Empty(t, got.names("compensate"), "nothing was done, so nothing is undone")
		u.do(404, "GET", "/v1/containers/"+s.ContainerID, nil)
		nothingLeft(t, u, 0)
	})
	t.Run("bad image", func(t *testing.T) {
		t.Parallel()
		u := newUser(t, 1)
		body := spec("a")
		body["image"] = "nginx:no-such-tag-cms"
		s := u.create(body)
		got := u.finish(s.ID, "COMPENSATED", 60*time.Second)
		require.Contains(t, got.Error, "IMAGE_NOT_FOUND")
		require.Equal(t, "ReleaseQuota", got.names("compensate"))
		require.Equal(t, "FAILED", u.get(s.ContainerID).State)
		nothingLeft(t, u, 0)
		u.finish(u.create(spec("a")).ID, "COMPLETED", 60*time.Second) // the name is free again
		var d saga
		u.do(202, "DELETE", "/v1/containers/"+s.ContainerID, nil).into(t, &d)
		u.finish(d.ID, "COMPLETED", 20*time.Second) // and stays with its new owner
	})
	t.Run("create fails", func(t *testing.T) {
		t.Parallel()
		u := newUser(t, 1)
		body := spec("a")
		body["cpu_millis"] = 90000 // more CPUs than any test machine has
		s := u.create(body)
		got := u.finish(s.ID, "COMPENSATED", 60*time.Second)
		require.Equal(t, "CreateContainer", got.Steps[2].Name)
		require.Equal(t, "FAILED", got.Steps[2].Status)
		require.Equal(t, "ReleaseQuota", got.names("compensate"))
		nothingLeft(t, u, 0)
	})
	t.Run("start fails", func(t *testing.T) {
		t.Parallel()
		u := newUser(t, 2)
		first := u.create(spec("a"))
		u.finish(first.ID, "COMPLETED", 60*time.Second)
		body := spec("b")
		body["ports"] = []map[string]any{{"container": 80, "host": u.get(first.ContainerID).Ports[0].Host}}
		s := u.create(body)
		got := u.finish(s.ID, "COMPENSATED", 60*time.Second)
		require.Equal(t, "RemoveContainer ReleaseQuota", got.names("compensate"))
		nothingLeft(t, u, 1)
	})
}

func TestIdempotencyKey_FR_GW_06(t *testing.T) {
	t.Parallel()
	u := newUser(t, 5)
	first := u.create(spec("once"), "Idempotency-Key", "k-1")
	u.finish(first.ID, "COMPLETED", 60*time.Second)
	require.Equal(t, first, u.create(spec("once"), "Idempotency-Key", "k-1"), "even though the name is taken by now")
	u.do(422, "POST", "/v1/containers", spec("other"), "Idempotency-Key", "k-1")
	require.Equal(t, 1, u.dockerContainers())
}

func TestAccess_FR_GW_02_FR_US_05(t *testing.T) {
	t.Parallel()
	a, b := newUser(t, 1), newUser(t, 1)
	s := a.create(spec("mine"))
	a.finish(s.ID, "COMPLETED", 60*time.Second)
	for _, path := range []string{"/v1/containers/" + s.ContainerID, "/v1/sagas/" + s.ID, "/v1/containers/" + s.ContainerID + "/uptime"} {
		b.do(404, "GET", path, nil)
		operator(t).do(200, "GET", path, nil)
	}
	b.do(404, "DELETE", "/v1/containers/"+s.ContainerID, nil)
	b.do(403, "PUT", "/v1/admin/users/"+b.id+"/quota", quota{99, 1, 1})
	operator(t).do(200, "PUT", "/v1/admin/users/"+b.id+"/quota", quota{0, 1, 1})
	require.Contains(t, b.finish(b.create(spec("x")).ID, "COMPENSATED", 30*time.Second).Error, "QUOTA_EXCEEDED")
	b.key = "cms_00000000_00000000000000000000000000000000"
	b.do(401, "GET", "/v1/containers", nil)
}

type uptime struct {
	Percent  *float64 `json:"uptime_percent"`
	Downtime float64  `json:"downtime_minutes"`
	Status   string   `json:"status"`
	Samples  int      `json:"samples"`
	Excluded int      `json:"excluded_samples"`
}

func (u user) uptime(id string) (r uptime) {
	u.t.Helper()
	u.do(200, "GET", "/v1/containers/"+id+"/uptime", nil).into(u.t, &r)
	return r
}

// A container that is killed: uptime falls and the SLA gauge flips to 1.
func TestCrashBreachesSLA_FR_MS_03_FR_MS_04(t *testing.T) {
	t.Parallel()
	u := newUser(t, 1)
	body := spec("fragile")
	body["restart_policy"] = "no"
	s := u.create(body)
	u.finish(s.ID, "COMPLETED", 60*time.Second)
	require.Eventually(t, func() bool { return u.uptime(s.ContainerID).Samples > 0 }, 40*time.Second, 500*time.Millisecond)
	before := u.uptime(s.ContainerID)
	require.InDelta(t, 100, *before.Percent, 0)
	require.Equal(t, "met", before.Status)

	docker(t, "kill", "cms-"+s.ContainerID)
	killed := time.Now()
	require.Eventually(t, func() bool { return *u.uptime(s.ContainerID).Percent < 100 }, 10*time.Second, 100*time.Millisecond)
	require.Less(t, time.Since(killed), 5*time.Second, "FR-MS-04: before the next probe is due")
	require.Equal(t, "breached", u.uptime(s.ContainerID).Status)
	series := fmt.Sprintf("cms_container_sla_breached{container_id=%q}", s.ContainerID)
	require.Eventually(t, func() bool { v, _ := metric(t, 9104, series); return v == 1 }, 45*time.Second, time.Second)
	v, ok := metric(t, 9104, fmt.Sprintf("cms_container_uptime_ratio{container_id=%q,window=\"1h\"}", s.ContainerID))
	require.True(t, ok)
	require.Less(t, v, 1.0)
	require.Equal(t, "RUNNING", u.get(s.ContainerID).State, "a crash is not a stop")

	// Time while stopped on purpose is excluded.
	u.do(200, "POST", "/v1/containers/"+s.ContainerID+"/start", nil)
	u.do(200, "POST", "/v1/containers/"+s.ContainerID+"/stop?timeout=1", nil)
	require.Eventually(t, func() bool { return u.uptime(s.ContainerID).Excluded > 0 }, 40*time.Second, 500*time.Millisecond)
}
