// Package containers reads resource usage from container-service.
package containers

import (
	"context"
	"fmt"

	"github.com/google/uuid"
	"google.golang.org/grpc"

	containerv1 "github.com/frozenlake208/container-management-system/api/gen/cms/container/v1"
	"github.com/frozenlake208/container-management-system/internal/monitor/app"
)

// Client implements app.StatsSource.
type Client struct {
	api containerv1.ContainerServiceClient
}

// New returns a Client on conn.
func New(conn grpc.ClientConnInterface) *Client {
	return &Client{containerv1.NewContainerServiceClient(conn)}
}

// Stats implements app.StatsSource.
func (c *Client) Stats(ctx context.Context) ([]app.Stats, error) {
	res, err := c.api.BatchStats(ctx, &containerv1.BatchStatsRequest{})
	if err != nil {
		return nil, fmt.Errorf("fetch container stats: %w", err)
	}
	out := make([]app.Stats, 0, len(res.Stats))
	for _, s := range res.Stats {
		id, err := uuid.Parse(s.ContainerId)
		if err != nil {
			return nil, fmt.Errorf("container stats: bad ID %q", s.ContainerId)
		}
		owner, err := uuid.Parse(s.OwnerId)
		if err != nil {
			return nil, fmt.Errorf("container stats: bad owner %q", s.OwnerId)
		}
		out = append(out, app.Stats{ContainerID: id, OwnerID: owner, CPUPercent: s.CpuPercent, MemoryBytes: float64(s.MemoryBytes)})
	}
	return out, nil
}
